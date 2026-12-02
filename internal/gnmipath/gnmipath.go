// Package gnmipath converts between string paths such as
// /interfaces/interface[name=eth0]/state/oper-status and gNMI Path messages.
package gnmipath

import (
	"fmt"
	"sort"
	"strings"

	gpb "github.com/openconfig/gnmi/proto/gnmi"
)

// Parse parses a slash-separated path with optional [key=value] predicates.
func Parse(s string) (*gpb.Path, error) {
	s = strings.TrimPrefix(strings.TrimSpace(s), "/")
	p := &gpb.Path{}
	if s == "" {
		return p, nil
	}
	for _, part := range split(s) {
		name, rest, _ := strings.Cut(part, "[")
		e := &gpb.PathElem{Name: name}
		if rest != "" {
			e.Key = map[string]string{}
			for _, kv := range strings.Split(strings.TrimSuffix(rest, "]"), "][") {
				k, v, ok := strings.Cut(kv, "=")
				if !ok {
					return nil, fmt.Errorf("bad key predicate %q in %q", kv, part)
				}
				e.Key[k] = v
			}
		}
		p.Elem = append(p.Elem, e)
	}
	return p, nil
}

// split splits on '/' outside of [...] so key values may contain slashes.
func split(s string) []string {
	var out []string
	depth, start := 0, 0
	for i, c := range s {
		switch c {
		case '[':
			depth++
		case ']':
			depth--
		case '/':
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	return append(out, s[start:])
}

// String renders prefix+path back to text.
func String(prefix, path *gpb.Path) string {
	var b strings.Builder
	for _, pp := range []*gpb.Path{prefix, path} {
		for _, e := range pp.GetElem() {
			b.WriteString("/" + e.GetName())
			keys := make([]string, 0, len(e.GetKey()))
			for k := range e.GetKey() {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				fmt.Fprintf(&b, "[%s=%s]", k, e.GetKey()[k])
			}
		}
	}
	if b.Len() == 0 {
		return "/"
	}
	return b.String()
}
