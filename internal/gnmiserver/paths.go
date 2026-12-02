package gnmiserver

import (
	"fmt"
	"strconv"
	"strings"

	gpb "github.com/openconfig/gnmi/proto/gnmi"

	"github.com/shammykr/gnmi-telemetry-agent/internal/schema"
	"github.com/shammykr/gnmi-telemetry-agent/internal/state"
)

// leaf is one served data node below /interfaces/interface[name=X].
type leaf struct {
	rel      []string // path below the list entry, e.g. {"state","counters","in-octets"}
	onChange bool     // TARGET_DEFINED subscriptions use ON_CHANGE for these, SAMPLE otherwise
	get      func(*state.Interface) *gpb.TypedValue
}

func u64(v uint64) *gpb.TypedValue {
	return &gpb.TypedValue{Value: &gpb.TypedValue_UintVal{UintVal: v}}
}
func str(v string) *gpb.TypedValue {
	return &gpb.TypedValue{Value: &gpb.TypedValue_StringVal{StringVal: v}}
}

// leaves is the agent's path table. CheckSchema verifies at startup that
// every entry exists in the Yang module, so the two cannot drift apart.
var leaves = []leaf{
	{rel: p("name"), onChange: true, get: func(i *state.Interface) *gpb.TypedValue { return str(i.Name) }},
	{rel: p("state/name"), onChange: true, get: func(i *state.Interface) *gpb.TypedValue { return str(i.Name) }},
	{rel: p("state/ifindex"), onChange: true, get: func(i *state.Interface) *gpb.TypedValue { return u64(uint64(i.Index)) }},
	{rel: p("state/mtu"), onChange: true, get: func(i *state.Interface) *gpb.TypedValue { return u64(uint64(i.MTU)) }},
	{rel: p("state/admin-status"), onChange: true, get: func(i *state.Interface) *gpb.TypedValue { return str(i.AdminStatus) }},
	{rel: p("state/oper-status"), onChange: true, get: func(i *state.Interface) *gpb.TypedValue { return str(i.OperStatus) }},
	{rel: p("state/counters/in-octets"), get: func(i *state.Interface) *gpb.TypedValue { return u64(i.Counters.InOctets) }},
	{rel: p("state/counters/in-pkts"), get: func(i *state.Interface) *gpb.TypedValue { return u64(i.Counters.InPkts) }},
	{rel: p("state/counters/in-errors"), get: func(i *state.Interface) *gpb.TypedValue { return u64(i.Counters.InErrors) }},
	{rel: p("state/counters/in-discards"), get: func(i *state.Interface) *gpb.TypedValue { return u64(i.Counters.InDiscards) }},
	{rel: p("state/counters/out-octets"), get: func(i *state.Interface) *gpb.TypedValue { return u64(i.Counters.OutOctets) }},
	{rel: p("state/counters/out-pkts"), get: func(i *state.Interface) *gpb.TypedValue { return u64(i.Counters.OutPkts) }},
	{rel: p("state/counters/out-errors"), get: func(i *state.Interface) *gpb.TypedValue { return u64(i.Counters.OutErrors) }},
	{rel: p("state/counters/out-discards"), get: func(i *state.Interface) *gpb.TypedValue { return u64(i.Counters.OutDiscards) }},
}

var listPrefix = []string{"interfaces", "interface"}

func p(s string) []string { return strings.Split(s, "/") }

// CheckSchema fails if any served path is missing from the Yang module.
func CheckSchema(s *schema.Schema) error {
	for _, l := range leaves {
		sp := "/" + strings.Join(append(append([]string{}, listPrefix...), l.rel...), "/")
		if !s.HasLeaf(sp) {
			return fmt.Errorf("served path %s is not in the Yang module", sp)
		}
	}
	return nil
}

// selector is a validated request path, compiled for fast matching.
type selector struct {
	names []string
	keys  []map[string]string
}

// compile joins prefix and path, validates it against the schema and returns a selector.
func compile(s *schema.Schema, prefix, path *gpb.Path) (*selector, error) {
	sel := &selector{}
	for _, pp := range []*gpb.Path{prefix, path} {
		if pp == nil {
			continue
		}
		if len(pp.GetElement()) > 0 {
			return nil, fmt.Errorf("deprecated string path elements are not supported; use elem")
		}
		for _, e := range pp.GetElem() {
			sel.names = append(sel.names, e.GetName())
			sel.keys = append(sel.keys, e.GetKey())
		}
	}
	if err := s.ValidatePrefix(sel.names, sel.keys); err != nil {
		return nil, err
	}
	return sel, nil
}

// match returns the leaves selected for interface ifName.
func (sel *selector) match(ifName string) []*leaf {
	// Check the /interfaces/interface[name=...] part first.
	for i := 0; i < len(sel.names) && i < len(listPrefix); i++ {
		if sel.names[i] != "*" && sel.names[i] != listPrefix[i] {
			return nil
		}
		if i == 1 {
			if v, ok := sel.keys[i]["name"]; ok && v != "*" && v != ifName {
				return nil
			}
		}
	}
	rest := []string{}
	if len(sel.names) > len(listPrefix) {
		rest = sel.names[len(listPrefix):]
	}
	var out []*leaf
	for i := range leaves {
		l := &leaves[i]
		if len(rest) > len(l.rel) {
			continue
		}
		ok := true
		for j, n := range rest {
			if n != "*" && n != l.rel[j] {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, l)
		}
	}
	return out
}

// explicitName returns the interface name if the selector pins one.
func (sel *selector) explicitName() (string, bool) {
	if len(sel.keys) < 2 {
		return "", false
	}
	v, ok := sel.keys[1]["name"]
	return v, ok && v != "*"
}

func ifacePrefix(name string) *gpb.Path {
	return &gpb.Path{Elem: []*gpb.PathElem{
		{Name: "interfaces"},
		{Name: "interface", Key: map[string]string{"name": name}},
	}}
}

func relPath(l *leaf) *gpb.Path {
	elems := make([]*gpb.PathElem, len(l.rel))
	for i, n := range l.rel {
		elems[i] = &gpb.PathElem{Name: n}
	}
	return &gpb.Path{Elem: elems}
}

// encode converts a scalar into the requested encoding. PROTO returns typed
// scalars; JSON/JSON_IETF return RFC 7951 values (uint64 as a quoted string).
func encode(v *gpb.TypedValue, enc gpb.Encoding) *gpb.TypedValue {
	if enc == gpb.Encoding_PROTO {
		return v
	}
	var b []byte
	switch x := v.Value.(type) {
	case *gpb.TypedValue_UintVal:
		if enc == gpb.Encoding_JSON_IETF {
			b = []byte(strconv.Quote(strconv.FormatUint(x.UintVal, 10)))
		} else {
			b = []byte(strconv.FormatUint(x.UintVal, 10))
		}
	case *gpb.TypedValue_StringVal:
		b = []byte(strconv.Quote(x.StringVal))
	}
	if enc == gpb.Encoding_JSON_IETF {
		return &gpb.TypedValue{Value: &gpb.TypedValue_JsonIetfVal{JsonIetfVal: b}}
	}
	return &gpb.TypedValue{Value: &gpb.TypedValue_JsonVal{JsonVal: b}}
}
