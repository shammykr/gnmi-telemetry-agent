// Package otlpexport exports the interface snapshot as OTLP metrics, the way
// a switch OS streams telemetry to an OpenTelemetry Collector.
package otlpexport

import (
	"context"
	"os"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/shammykr/gnmi-telemetry-agent/internal/state"
)

// Config configures the exporter.
type Config struct {
	Endpoint string        // host:port of the Collector's OTLP/gRPC receiver
	Interval time.Duration // export interval
	Store    *state.Store
	// Restarts, if set, is exported as agent.collector.restarts.
	Restarts func() int64
}

type counterDef struct {
	name, unit, desc string
	get              func(*state.Counters) uint64
}

// Names mirror the Yang leaves: interface.<leaf with '-' replaced by '_'>.
var counters = []counterDef{
	{"interface.in_octets", "By", "Bytes received (state/counters/in-octets)", func(c *state.Counters) uint64 { return c.InOctets }},
	{"interface.in_pkts", "{packet}", "Packets received (state/counters/in-pkts)", func(c *state.Counters) uint64 { return c.InPkts }},
	{"interface.in_errors", "{packet}", "Receive errors (state/counters/in-errors)", func(c *state.Counters) uint64 { return c.InErrors }},
	{"interface.in_discards", "{packet}", "Receive drops (state/counters/in-discards)", func(c *state.Counters) uint64 { return c.InDiscards }},
	{"interface.out_octets", "By", "Bytes sent (state/counters/out-octets)", func(c *state.Counters) uint64 { return c.OutOctets }},
	{"interface.out_pkts", "{packet}", "Packets sent (state/counters/out-pkts)", func(c *state.Counters) uint64 { return c.OutPkts }},
	{"interface.out_errors", "{packet}", "Transmit errors (state/counters/out-errors)", func(c *state.Counters) uint64 { return c.OutErrors }},
	{"interface.out_discards", "{packet}", "Transmit drops (state/counters/out-discards)", func(c *state.Counters) uint64 { return c.OutDiscards }},
}

// Start begins periodic export. The returned function flushes and shuts down.
func Start(ctx context.Context, cfg Config) (func(context.Context) error, error) {
	exp, err := otlpmetricgrpc.New(ctx,
		otlpmetricgrpc.WithEndpoint(cfg.Endpoint),
		otlpmetricgrpc.WithInsecure(),
	)
	if err != nil {
		return nil, err
	}
	host, _ := os.Hostname()
	res, err := resource.Merge(resource.Default(), resource.NewWithAttributes(semconv.SchemaURL,
		semconv.ServiceName("gnmi-telemetry-agent"),
		semconv.HostName(host),
	))
	if err != nil {
		return nil, err
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp, sdkmetric.WithInterval(cfg.Interval))),
	)
	if err := register(mp.Meter("github.com/shammykr/gnmi-telemetry-agent"), cfg); err != nil {
		return nil, err
	}
	return mp.Shutdown, nil
}

func register(m metric.Meter, cfg Config) error {
	var obs []metric.Observable
	ctrs := make([]metric.Int64ObservableCounter, len(counters))
	for i, d := range counters {
		c, err := m.Int64ObservableCounter(d.name, metric.WithUnit(d.unit), metric.WithDescription(d.desc))
		if err != nil {
			return err
		}
		ctrs[i] = c
		obs = append(obs, c)
	}
	oper, err := m.Int64ObservableGauge("interface.oper_status",
		metric.WithDescription("1 if state/oper-status is UP, else 0"))
	if err != nil {
		return err
	}
	admin, err := m.Int64ObservableGauge("interface.admin_status",
		metric.WithDescription("1 if state/admin-status is UP, else 0"))
	if err != nil {
		return err
	}
	obs = append(obs, oper, admin)
	var restarts metric.Int64ObservableCounter
	if cfg.Restarts != nil {
		if restarts, err = m.Int64ObservableCounter("agent.collector.restarts",
			metric.WithDescription("Collector restarts performed by the watchdog")); err != nil {
			return err
		}
		obs = append(obs, restarts)
	}

	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		snap := cfg.Store.Snapshot()
		for _, name := range snap.Names {
			it := snap.Ifaces[name]
			attrs := metric.WithAttributes(attribute.String("interface", name))
			for i, d := range counters {
				o.ObserveInt64(ctrs[i], int64(d.get(&it.Counters)), attrs)
			}
			o.ObserveInt64(oper, b2i(it.OperStatus == "UP"), attrs)
			o.ObserveInt64(admin, b2i(it.AdminStatus == "UP"), attrs)
		}
		if cfg.Restarts != nil {
			o.ObserveInt64(restarts, cfg.Restarts())
		}
		return nil
	}, obs...)
	return err
}

func b2i(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
