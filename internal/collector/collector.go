// Package collector polls interface state from the kernel and writes it to
// the state store.
package collector

import (
	"context"
	"log"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/shammykr/gnmi-telemetry-agent/internal/state"
)

// Source reads every interface from the system.
type Source interface {
	Read() (map[string]state.Interface, error)
}

// Collector polls a Source on a fixed interval.
type Collector struct {
	Source   Source
	Store    *state.Store
	Interval time.Duration
	Include  *regexp.Regexp // nil = all interfaces

	fault atomic.Pointer[string] // "hang" or "panic" (demo fault injection)
}

// InjectFault makes the next poll hang or panic, to exercise the watchdog.
func (c *Collector) InjectFault(kind string) { c.fault.Store(&kind) }

// Run polls until ctx is cancelled. beat is called after every successful
// poll; the watchdog treats a missing heartbeat as a hung collector.
func (c *Collector) Run(ctx context.Context, beat func()) error {
	t := time.NewTicker(c.Interval)
	defer t.Stop()
	for {
		if err := c.pollOnce(ctx); err != nil {
			log.Printf("collector: %v", err)
		} else {
			beat()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (c *Collector) pollOnce(ctx context.Context) error {
	var f string
	if p := c.fault.Swap(nil); p != nil {
		f = *p
	}
	switch f {
	case "hang":
		log.Printf("collector: injected hang")
		<-ctx.Done() // stop heartbeating until the watchdog gives up on us
		return ctx.Err()
	case "panic":
		panic("collector: injected panic")
	}

	ifaces, err := c.Source.Read()
	if err != nil {
		return err
	}
	if c.Include != nil {
		for n := range ifaces {
			if !c.Include.MatchString(n) {
				delete(ifaces, n)
			}
		}
	}
	// A collector instance the watchdog has already replaced must not
	// overwrite fresher data from its successor.
	if ctx.Err() != nil {
		return ctx.Err()
	}
	c.Store.Update(time.Now(), ifaces)
	return nil
}
