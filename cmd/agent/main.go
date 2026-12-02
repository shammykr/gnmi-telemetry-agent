// Command agent runs the gNMI telemetry agent.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os/signal"
	"regexp"
	"syscall"
	"time"

	gpb "github.com/openconfig/gnmi/proto/gnmi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/shammykr/gnmi-telemetry-agent/internal/collector"
	"github.com/shammykr/gnmi-telemetry-agent/internal/gnmiserver"
	"github.com/shammykr/gnmi-telemetry-agent/internal/otlpexport"
	"github.com/shammykr/gnmi-telemetry-agent/internal/schema"
	"github.com/shammykr/gnmi-telemetry-agent/internal/state"
)

func main() {
	var (
		gnmiAddr = flag.String("gnmi-addr", ":9339", "gNMI listen address")
		interval = flag.Duration("poll-interval", time.Second, "netlink poll interval")
		include  = flag.String("include", "", "regexp of interface names to export (default: all)")
		otlpAddr = flag.String("otlp-endpoint", "", "OTLP/gRPC collector endpoint, e.g. otel-collector:4317 (empty = disabled)")
		otlpIv   = flag.Duration("otlp-interval", 5*time.Second, "OTLP export interval")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sc, err := schema.Load()
	if err != nil {
		log.Fatalf("load yang: %v", err)
	}
	st := state.New()

	src, err := collector.NewNetlink()
	if err != nil {
		log.Fatalf("collector: %v", err)
	}
	col := &collector.Collector{Source: src, Store: st, Interval: *interval}
	if *include != "" {
		col.Include = regexp.MustCompile(*include)
	}
	go col.Run(ctx, func() {})

	if *otlpAddr != "" {
		shutdown, err := otlpexport.Start(ctx, otlpexport.Config{Endpoint: *otlpAddr, Interval: *otlpIv, Store: st})
		if err != nil {
			log.Fatalf("otlp: %v", err)
		}
		defer shutdown(context.Background())
		log.Printf("exporting OTLP metrics to %s every %v", *otlpAddr, *otlpIv)
	}

	srv, err := gnmiserver.New(st, sc)
	if err != nil {
		log.Fatalf("gnmi: %v", err)
	}
	lis, err := net.Listen("tcp", *gnmiAddr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	g := grpc.NewServer()
	gpb.RegisterGNMIServer(g, srv)
	reflection.Register(g)
	go func() {
		<-ctx.Done()
		g.GracefulStop()
	}()
	log.Printf("gNMI server listening on %s (%d Yang leaves)", *gnmiAddr, len(sc.Leaves()))
	if err := g.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
