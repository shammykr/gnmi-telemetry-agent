//go:build !linux

package collector

import (
	"errors"

	"github.com/shammykr/gnmi-telemetry-agent/internal/state"
)

// Netlink is only available on Linux.
type Netlink struct{}

// NewNetlink always fails on non-Linux systems.
func NewNetlink() (*Netlink, error) {
	return nil, errors.New("netlink collector requires Linux (run the agent in Docker on macOS)")
}

// Read implements Source.
func (*Netlink) Read() (map[string]state.Interface, error) {
	return nil, errors.New("netlink unsupported on this OS")
}
