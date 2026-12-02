// Command gnmi-cli is a minimal gNMI client: capabilities, get and subscribe.
//
//	gnmi-cli -addr localhost:9339 capabilities
//	gnmi-cli -addr localhost:9339 get /interfaces/interface[name=veth0]/state/counters
//	gnmi-cli -addr localhost:9339 subscribe -mode on_change /interfaces/interface/state/oper-status
//	gnmi-cli -addr localhost:9339 subscribe -mode sample -interval 2s /interfaces/interface[name=*]/state/counters/in-octets
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	gpb "github.com/openconfig/gnmi/proto/gnmi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/prototext"

	"github.com/shammykr/gnmi-telemetry-agent/internal/gnmipath"
)

func usage() {
	fmt.Fprintf(os.Stderr, `usage: gnmi-cli [-addr host:port] <command> [flags] [path...]

commands:
  capabilities
  get        [-encoding proto|json|json_ietf] path...
  subscribe  [-mode sample|on_change|target_defined] [-interval 1s] [-heartbeat 0]
             [-updates-only] [-count N] path...
`)
	os.Exit(2)
}

func main() {
	addr := flag.String("addr", "localhost:9339", "gNMI target address")
	timeout := flag.Duration("timeout", 10*time.Second, "timeout for capabilities/get")
	flag.Usage = usage
	flag.Parse()
	if flag.NArg() < 1 {
		usage()
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	c := gpb.NewGNMIClient(conn)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	cmd, args := flag.Arg(0), flag.Args()[1:]
	switch cmd {
	case "capabilities", "cap":
		ctx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		resp, err := c.Capabilities(ctx, &gpb.CapabilityRequest{})
		check(err)
		fmt.Println(prototext.Format(resp))
	case "get":
		ctx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		get(ctx, c, args)
	case "subscribe", "sub":
		subscribe(ctx, c, args)
	default:
		usage()
	}
}

func get(ctx context.Context, c gpb.GNMIClient, args []string) {
	fs := flag.NewFlagSet("get", flag.ExitOnError)
	enc := fs.String("encoding", "proto", "proto | json | json_ietf")
	check(fs.Parse(args))
	req := &gpb.GetRequest{Encoding: parseEncoding(*enc), Path: parsePaths(fs.Args())}
	resp, err := c.Get(ctx, req)
	check(err)
	for _, n := range resp.GetNotification() {
		printNotification(n)
	}
}

func subscribe(ctx context.Context, c gpb.GNMIClient, args []string) {
	fs := flag.NewFlagSet("subscribe", flag.ExitOnError)
	mode := fs.String("mode", "sample", "sample | on_change | target_defined")
	interval := fs.Duration("interval", time.Second, "sample interval")
	heartbeat := fs.Duration("heartbeat", 0, "heartbeat interval for on_change (0 = off)")
	updatesOnly := fs.Bool("updates-only", false, "skip the initial sync")
	count := fs.Int("count", 0, "exit after N notifications (0 = run until Ctrl-C)")
	enc := fs.String("encoding", "proto", "proto | json | json_ietf")
	check(fs.Parse(args))

	m, ok := map[string]gpb.SubscriptionMode{
		"sample": gpb.SubscriptionMode_SAMPLE, "on_change": gpb.SubscriptionMode_ON_CHANGE,
		"target_defined": gpb.SubscriptionMode_TARGET_DEFINED,
	}[strings.ToLower(*mode)]
	if !ok {
		check(fmt.Errorf("unknown mode %q", *mode))
	}
	list := &gpb.SubscriptionList{Mode: gpb.SubscriptionList_STREAM, Encoding: parseEncoding(*enc), UpdatesOnly: *updatesOnly}
	for _, p := range parsePaths(fs.Args()) {
		list.Subscription = append(list.Subscription, &gpb.Subscription{
			Path: p, Mode: m, SampleInterval: uint64(*interval), HeartbeatInterval: uint64(*heartbeat),
		})
	}

	stream, err := c.Subscribe(ctx)
	check(err)
	check(stream.Send(&gpb.SubscribeRequest{Request: &gpb.SubscribeRequest_Subscribe{Subscribe: list}}))
	n := 0
	for {
		resp, err := stream.Recv()
		if err == io.EOF || ctx.Err() != nil {
			return
		}
		check(err)
		switch r := resp.Response.(type) {
		case *gpb.SubscribeResponse_SyncResponse:
			fmt.Println("--- sync_response ---")
		case *gpb.SubscribeResponse_Update:
			printNotification(r.Update)
			if n++; *count > 0 && n >= *count {
				return
			}
		}
	}
}

func printNotification(n *gpb.Notification) {
	ts := time.Unix(0, n.GetTimestamp()).Format("15:04:05.000")
	for _, u := range n.GetUpdate() {
		fmt.Printf("%s %s = %s\n", ts, gnmipath.String(n.GetPrefix(), u.GetPath()), value(u.GetVal()))
	}
	for _, d := range n.GetDelete() {
		fmt.Printf("%s %s DELETED\n", ts, gnmipath.String(n.GetPrefix(), d))
	}
}

func value(v *gpb.TypedValue) string {
	switch x := v.GetValue().(type) {
	case *gpb.TypedValue_UintVal:
		return fmt.Sprint(x.UintVal)
	case *gpb.TypedValue_StringVal:
		return x.StringVal
	case *gpb.TypedValue_JsonVal:
		return string(x.JsonVal)
	case *gpb.TypedValue_JsonIetfVal:
		return string(x.JsonIetfVal)
	}
	return prototext.Format(v)
}

func parsePaths(args []string) []*gpb.Path {
	if len(args) == 0 {
		args = []string{"/interfaces"}
	}
	out := make([]*gpb.Path, 0, len(args))
	for _, a := range args {
		p, err := gnmipath.Parse(a)
		check(err)
		out = append(out, p)
	}
	return out
}

func parseEncoding(s string) gpb.Encoding {
	switch strings.ToLower(s) {
	case "json":
		return gpb.Encoding_JSON
	case "json_ietf":
		return gpb.Encoding_JSON_IETF
	}
	return gpb.Encoding_PROTO
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
