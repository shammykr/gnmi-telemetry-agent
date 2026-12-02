package gnmiserver

import (
	"context"
	"sync"
	"time"

	gpb "github.com/openconfig/gnmi/proto/gnmi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/shammykr/gnmi-telemetry-agent/internal/state"
)

const (
	defaultSample   = time.Second
	minSample       = time.Millisecond
	targetDefSample = 10 * time.Second
)

// Subscribe implements gNMI Subscribe in STREAM mode with SAMPLE, ON_CHANGE
// and TARGET_DEFINED subscriptions.
func (s *Server) Subscribe(stream gpb.GNMI_SubscribeServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	list := req.GetSubscribe()
	if list == nil {
		return status.Error(codes.InvalidArgument, "first SubscribeRequest must contain a SubscriptionList")
	}
	if list.GetMode() != gpb.SubscriptionList_STREAM {
		return status.Errorf(codes.Unimplemented, "subscription list mode %v not supported; use STREAM", list.GetMode())
	}
	if err := checkEncoding(list.GetEncoding()); err != nil {
		return err
	}
	if len(list.GetSubscription()) == 0 {
		return status.Error(codes.InvalidArgument, "no subscriptions")
	}

	ss := &session{stream: stream, enc: list.GetEncoding(), store: s.store}
	var workers []func(context.Context) error
	var all []*selector
	for _, sub := range list.GetSubscription() {
		sel, cerr := compile(s.schema, list.GetPrefix(), sub.GetPath())
		if cerr != nil {
			return status.Error(codes.InvalidArgument, cerr.Error())
		}
		all = append(all, sel)
		heartbeat := time.Duration(sub.GetHeartbeatInterval())
		switch sub.GetMode() {
		case gpb.SubscriptionMode_SAMPLE:
			iv := time.Duration(sub.GetSampleInterval())
			if iv == 0 {
				iv = defaultSample
			}
			if iv < minSample {
				return status.Errorf(codes.InvalidArgument, "sample_interval below minimum %v", minSample)
			}
			workers = append(workers, func(ctx context.Context) error { return ss.sample(ctx, sel, nil, iv) })
		case gpb.SubscriptionMode_ON_CHANGE:
			workers = append(workers, func(ctx context.Context) error { return ss.onChange(ctx, sel, nil, heartbeat) })
		case gpb.SubscriptionMode_TARGET_DEFINED:
			// Status leaves change rarely: stream them on change. Counters
			// change constantly: sample them.
			isStatus := func(l *leaf) bool { return l.onChange }
			isCounter := func(l *leaf) bool { return !l.onChange }
			workers = append(workers,
				func(ctx context.Context) error { return ss.onChange(ctx, sel, isStatus, heartbeat) },
				func(ctx context.Context) error { return ss.sample(ctx, sel, isCounter, targetDefSample) })
		default:
			return status.Errorf(codes.InvalidArgument, "unknown subscription mode %v", sub.GetMode())
		}
	}

	// Initial sync: the current value of every subscribed leaf, then sync_response.
	if !list.GetUpdatesOnly() {
		for _, n := range buildNotifications(s.store.Snapshot(), all, nil, ss.enc) {
			if err := ss.send(n); err != nil {
				return err
			}
		}
	}
	if err := ss.sendSync(); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	errc := make(chan error, len(workers)+1)
	for _, w := range workers {
		go func() { errc <- w(ctx) }()
	}
	go func() { // STREAM mode: the client sends nothing more; Recv returns when it goes away.
		for {
			if _, err := stream.Recv(); err != nil {
				errc <- nil
				return
			}
		}
	}()
	err = <-errc
	if ctx.Err() != nil && stream.Context().Err() != nil {
		return nil
	}
	return err
}

// session serialises Sends from several worker goroutines onto one stream.
type session struct {
	mu     sync.Mutex
	stream gpb.GNMI_SubscribeServer
	enc    gpb.Encoding
	store  *state.Store
}

func (ss *session) send(n *gpb.Notification) error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.stream.Send(&gpb.SubscribeResponse{Response: &gpb.SubscribeResponse_Update{Update: n}})
}

func (ss *session) sendSync() error {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.stream.Send(&gpb.SubscribeResponse{Response: &gpb.SubscribeResponse_SyncResponse{SyncResponse: true}})
}

// sample sends every selected leaf once per interval.
func (ss *session) sample(ctx context.Context, sel *selector, keep func(*leaf) bool, iv time.Duration) error {
	t := time.NewTicker(iv)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
		for _, n := range buildNotifications(ss.store.Snapshot(), []*selector{sel}, keep, ss.enc) {
			n.Timestamp = time.Now().UnixNano()
			if err := ss.send(n); err != nil {
				return err
			}
		}
	}
}

// onChange sends leaves whose value differs from what this subscription last
// sent, and a delete when an interface disappears. A non-zero heartbeat
// re-sends everything at that interval even if nothing changed.
func (ss *session) onChange(ctx context.Context, sel *selector, keep func(*leaf) bool, heartbeat time.Duration) error {
	watch, stop := ss.store.Watch()
	defer stop()
	var hb <-chan time.Time
	if heartbeat > 0 {
		t := time.NewTicker(heartbeat)
		defer t.Stop()
		hb = t.C
	}

	last := map[string]map[*leaf]*gpb.TypedValue{}
	remember := func(snap *state.Snapshot) {
		for _, n := range snap.Names {
			it := snap.Ifaces[n]
			m := map[*leaf]*gpb.TypedValue{}
			for _, l := range sel.match(n) {
				if keep == nil || keep(l) {
					m[l] = l.get(&it)
				}
			}
			last[n] = m
		}
	}
	remember(ss.store.Snapshot()) // the initial sync already sent these values

	for {
		force := false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-watch:
		case <-hb:
			force = true
		}
		snap := ss.store.Snapshot()
		ts := snap.Time.UnixNano()
		for _, name := range snap.Names {
			it := snap.Ifaces[name]
			prev := last[name]
			if prev == nil {
				prev = map[*leaf]*gpb.TypedValue{}
				last[name] = prev
			}
			n := &gpb.Notification{Timestamp: ts, Prefix: ifacePrefix(name)}
			for _, l := range sel.match(name) {
				if keep != nil && !keep(l) {
					continue
				}
				v := l.get(&it)
				if !force && prev[l] != nil && proto.Equal(prev[l], v) {
					continue
				}
				prev[l] = v
				n.Update = append(n.Update, &gpb.Update{Path: relPath(l), Val: encode(v, ss.enc)})
			}
			if len(n.Update) > 0 {
				if err := ss.send(n); err != nil {
					return err
				}
			}
		}
		for name := range last {
			if _, ok := snap.Ifaces[name]; !ok {
				delete(last, name)
				n := &gpb.Notification{Timestamp: ts, Delete: []*gpb.Path{ifacePrefix(name)}}
				if err := ss.send(n); err != nil {
					return err
				}
			}
		}
	}
}
