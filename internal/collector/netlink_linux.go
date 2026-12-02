//go:build linux

package collector

import (
	"net"

	"github.com/vishvananda/netlink"

	"github.com/shammykr/gnmi-telemetry-agent/internal/state"
)

// Netlink reads interfaces with an RTM_GETLINK dump.
type Netlink struct{ h *netlink.Handle }

// NewNetlink opens a netlink handle in the current network namespace.
func NewNetlink() (*Netlink, error) {
	h, err := netlink.NewHandle()
	if err != nil {
		return nil, err
	}
	return &Netlink{h: h}, nil
}

// Read implements Source.
func (n *Netlink) Read() (map[string]state.Interface, error) {
	links, err := n.h.LinkList()
	if err != nil {
		return nil, err
	}
	out := make(map[string]state.Interface, len(links))
	for _, l := range links {
		a := l.Attrs()
		it := state.Interface{
			Name:        a.Name,
			Index:       uint32(a.Index),
			MTU:         uint16(a.MTU),
			AdminStatus: "DOWN",
			OperStatus:  operStatus(a),
		}
		if a.Flags&net.FlagUp != 0 {
			it.AdminStatus = "UP"
		}
		if s := a.Statistics; s != nil {
			it.Counters = state.Counters{
				InOctets: s.RxBytes, InPkts: s.RxPackets, InErrors: s.RxErrors, InDiscards: s.RxDropped,
				OutOctets: s.TxBytes, OutPkts: s.TxPackets, OutErrors: s.TxErrors, OutDiscards: s.TxDropped,
			}
		}
		out[a.Name] = it
	}
	return out, nil
}

// operStatus maps IFLA_OPERSTATE to the Yang enum. Drivers without carrier
// reporting (lo, dummy) say "unknown"; like iproute2 and most NOSes we report
// those as UP when the interface is up and running (IFF_LOWER_UP).
func operStatus(a *netlink.LinkAttrs) string {
	switch a.OperState {
	case netlink.OperUp:
		return "UP"
	case netlink.OperDown:
		return "DOWN"
	case netlink.OperTesting:
		return "TESTING"
	case netlink.OperDormant:
		return "DORMANT"
	case netlink.OperNotPresent:
		return "NOT_PRESENT"
	case netlink.OperLowerLayerDown:
		return "LOWER_LAYER_DOWN"
	}
	if a.Flags&net.FlagUp != 0 && a.RawFlags&0x10000 != 0 { // IFF_LOWER_UP
		return "UP"
	}
	if a.Flags&net.FlagUp == 0 {
		return "DOWN"
	}
	return "UNKNOWN"
}
