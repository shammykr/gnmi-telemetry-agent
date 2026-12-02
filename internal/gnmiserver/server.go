// Package gnmiserver implements the gNMI Capabilities, Get and Subscribe RPCs
// on top of the state store.
package gnmiserver

import (
	"context"
	"time"

	gpb "github.com/openconfig/gnmi/proto/gnmi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/shammykr/gnmi-telemetry-agent/internal/schema"
	"github.com/shammykr/gnmi-telemetry-agent/internal/state"
	yangfiles "github.com/shammykr/gnmi-telemetry-agent/yang"
)

// GNMIVersion is the gNMI specification version implemented.
const GNMIVersion = "0.10.0"

var supportedEncodings = []gpb.Encoding{gpb.Encoding_PROTO, gpb.Encoding_JSON, gpb.Encoding_JSON_IETF}

// Server is a read-only gNMI target.
type Server struct {
	gpb.UnimplementedGNMIServer
	store  *state.Store
	schema *schema.Schema
}

// New returns a server. It fails if the path table disagrees with the Yang module.
func New(st *state.Store, sc *schema.Schema) (*Server, error) {
	if err := CheckSchema(sc); err != nil {
		return nil, err
	}
	return &Server{store: st, schema: sc}, nil
}

// Capabilities implements gNMI Capabilities.
func (s *Server) Capabilities(context.Context, *gpb.CapabilityRequest) (*gpb.CapabilityResponse, error) {
	return &gpb.CapabilityResponse{
		SupportedModels: []*gpb.ModelData{{
			Name:         yangfiles.ModuleName,
			Organization: yangfiles.ModuleOrg,
			Version:      yangfiles.ModuleRevision,
		}},
		SupportedEncodings: supportedEncodings,
		GNMIVersion:        GNMIVersion,
	}, nil
}

func checkEncoding(e gpb.Encoding) error {
	for _, s := range supportedEncodings {
		if s == e {
			return nil
		}
	}
	return status.Errorf(codes.Unimplemented, "encoding %v not supported", e)
}

// Get implements gNMI Get. Each requested path yields one notification per
// matching interface.
func (s *Server) Get(_ context.Context, req *gpb.GetRequest) (*gpb.GetResponse, error) {
	if err := checkEncoding(req.GetEncoding()); err != nil {
		return nil, err
	}
	if t := req.GetType(); t != gpb.GetRequest_ALL && t != gpb.GetRequest_STATE {
		return &gpb.GetResponse{}, nil // the model has no config or operational-only split beyond state
	}
	paths := req.GetPath()
	if len(paths) == 0 {
		paths = []*gpb.Path{{}}
	}
	snap := s.store.Snapshot()
	resp := &gpb.GetResponse{}
	for _, p := range paths {
		sel, err := compile(s.schema, req.GetPrefix(), p)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		if name, ok := sel.explicitName(); ok {
			if _, exists := snap.Ifaces[name]; !exists {
				return nil, status.Errorf(codes.NotFound, "interface %q not found", name)
			}
		}
		resp.Notification = append(resp.Notification, buildNotifications(snap, []*selector{sel}, nil, req.GetEncoding())...)
	}
	return resp, nil
}

// buildNotifications renders one notification per interface containing every
// leaf selected by sels (optionally filtered by keep).
func buildNotifications(snap *state.Snapshot, sels []*selector, keep func(*leaf) bool, enc gpb.Encoding) []*gpb.Notification {
	ts := snap.Time.UnixNano()
	if snap.Time.IsZero() {
		ts = time.Now().UnixNano()
	}
	var out []*gpb.Notification
	for _, name := range snap.Names {
		it := snap.Ifaces[name]
		n := &gpb.Notification{Timestamp: ts, Prefix: ifacePrefix(name)}
		seen := map[*leaf]bool{}
		for _, sel := range sels {
			for _, l := range sel.match(name) {
				if seen[l] || (keep != nil && !keep(l)) {
					continue
				}
				seen[l] = true
				n.Update = append(n.Update, &gpb.Update{Path: relPath(l), Val: encode(l.get(&it), enc)})
			}
		}
		if len(n.Update) > 0 {
			out = append(out, n)
		}
	}
	return out
}
