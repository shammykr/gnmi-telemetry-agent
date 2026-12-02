// Package schema parses the embedded Yang module with goyang and answers
// "is this a valid path?" questions for the gNMI server.
package schema

import (
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"github.com/openconfig/goyang/pkg/yang"

	yangfiles "github.com/shammykr/gnmi-telemetry-agent/yang"
)

// Schema is the set of data-node paths defined by the Yang module.
type Schema struct {
	// leaves maps "/interfaces/interface/state/oper-status" style paths to true.
	leaves map[string]bool
	// lists maps a list path to its key leaf names.
	lists map[string][]string
}

// Load parses every embedded .yang file and walks the resulting schema tree.
func Load() (*Schema, error) {
	ms := yang.NewModules()
	names, err := fs.Glob(yangfiles.Files, "*.yang")
	if err != nil {
		return nil, err
	}
	for _, n := range names {
		b, err := fs.ReadFile(yangfiles.Files, n)
		if err != nil {
			return nil, err
		}
		if err := ms.Parse(string(b), n); err != nil {
			return nil, fmt.Errorf("parse %s: %w", n, err)
		}
	}
	if errs := ms.Process(); len(errs) > 0 {
		return nil, fmt.Errorf("process yang: %v", errs)
	}
	mod, ok := ms.Modules[yangfiles.ModuleName]
	if !ok {
		return nil, fmt.Errorf("module %q not found", yangfiles.ModuleName)
	}
	s := &Schema{leaves: map[string]bool{}, lists: map[string][]string{}}
	s.walk(yang.ToEntry(mod), "")
	return s, nil
}

func (s *Schema) walk(e *yang.Entry, prefix string) {
	for _, name := range sortedKeys(e.Dir) {
		c := e.Dir[name]
		p := prefix + "/" + name
		switch {
		case c.IsLeaf() || c.IsLeafList():
			s.leaves[p] = true
		default:
			if c.IsList() {
				s.lists[p] = strings.Fields(c.Key)
			}
			s.walk(c, p)
		}
	}
}

// Leaves returns every leaf path in the module, sorted.
func (s *Schema) Leaves() []string {
	return sortedKeys(s.leaves)
}

// HasLeaf reports whether p (keyless, e.g. "/interfaces/interface/state/mtu") is a leaf.
func (s *Schema) HasLeaf(p string) bool { return s.leaves[p] }

// ValidatePrefix checks that the element names (a "*" matches any name) form
// a prefix of at least one schema leaf, and that keys are only used on lists
// with the right key names. It returns a human-readable error otherwise.
func (s *Schema) ValidatePrefix(names []string, keys []map[string]string) error {
	for i := range names {
		if len(keys[i]) == 0 {
			continue
		}
		listPath := "/" + strings.Join(names[:i+1], "/")
		want, ok := s.lists[listPath]
		if !ok {
			return fmt.Errorf("element %q at %s is not a list and cannot have keys", names[i], listPath)
		}
		for k := range keys[i] {
			if !contains(want, k) {
				return fmt.Errorf("list %s has no key %q (keys: %v)", listPath, k, want)
			}
		}
	}
	for leaf := range s.leaves {
		if matchPrefix(strings.Split(leaf[1:], "/"), names) {
			return nil
		}
	}
	return fmt.Errorf("path /%s is not defined in module %s", strings.Join(names, "/"), yangfiles.ModuleName)
}

func matchPrefix(leaf, names []string) bool {
	if len(names) > len(leaf) {
		return false
	}
	for i, n := range names {
		if n != "*" && n != leaf[i] {
			return false
		}
	}
	return true
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
