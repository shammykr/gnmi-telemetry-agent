// Package state holds the latest interface snapshot shared by the gNMI
// server and the OTLP exporter.
package state

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Counters mirrors the kernel's 64-bit link statistics.
type Counters struct {
	InOctets, InPkts, InErrors, InDiscards     uint64
	OutOctets, OutPkts, OutErrors, OutDiscards uint64
}

// Interface is the operational state of one network interface.
type Interface struct {
	Name        string
	Index       uint32
	MTU         uint16
	AdminStatus string // UP | DOWN
	OperStatus  string // UP | DOWN | UNKNOWN | ...
	Counters    Counters
}

// Snapshot is an immutable view of all interfaces at one point in time.
type Snapshot struct {
	Time   time.Time
	Ifaces map[string]Interface
	Names  []string // sorted keys of Ifaces
}

// Store publishes snapshots. Readers never block writers: Update swaps an
// atomic pointer and wakes watchers through 1-slot channels, so a slow
// subscriber just coalesces several updates into one.
type Store struct {
	cur atomic.Pointer[Snapshot]

	mu       sync.Mutex
	watchers map[chan struct{}]struct{}
}

// New returns an empty store.
func New() *Store {
	s := &Store{watchers: map[chan struct{}]struct{}{}}
	s.cur.Store(&Snapshot{Ifaces: map[string]Interface{}})
	return s
}

// Snapshot returns the current snapshot. Callers must not modify it.
func (s *Store) Snapshot() *Snapshot { return s.cur.Load() }

// Update replaces the snapshot with ifaces and notifies watchers.
func (s *Store) Update(t time.Time, ifaces map[string]Interface) {
	names := make([]string, 0, len(ifaces))
	for n := range ifaces {
		names = append(names, n)
	}
	sort.Strings(names)
	s.cur.Store(&Snapshot{Time: t, Ifaces: ifaces, Names: names})

	s.mu.Lock()
	for ch := range s.watchers {
		select {
		case ch <- struct{}{}:
		default: // already signalled; the watcher will read the latest snapshot
		}
	}
	s.mu.Unlock()
}

// Watch returns a channel that receives a signal after every Update, and a
// function to stop watching.
func (s *Store) Watch() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	s.watchers[ch] = struct{}{}
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		delete(s.watchers, ch)
		s.mu.Unlock()
	}
}
