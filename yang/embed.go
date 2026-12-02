// Package yang embeds the Yang modules that define the agent's gNMI paths.
package yang

import "embed"

// Files holds every .yang module in this directory.
//
//go:embed *.yang
var Files embed.FS

// ModuleName is the module the agent advertises in gNMI Capabilities.
const (
	ModuleName     = "gta-interfaces"
	ModuleOrg      = "gnmi-telemetry-agent"
	ModuleRevision = "2026-12-01"
)
