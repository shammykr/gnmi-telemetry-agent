// Command bench opens one gNMI SAMPLE subscription and reports the sustained
// number of updates per second delivered to that single subscriber.
//
//	go run ./bench -addr localhost:9339 -interval 1ms -duration 30s
//
// An "update" is one gnmi.Update (one leaf value) inside a Notification.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sort"
	"time"

	gpb "github.com/openconfig/gnmi/proto/gnmi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/shammykr/gnmi-telemetry-agent/internal/gnmipath"
)

func main() {
	addr := flag.String("addr", "localhost:9339", "gNMI target")
	path := flag.String("path", "/interfaces/interface[name=*]/state", "subscription path")
	interval := flag.Duration("interval", time.Millisecond, "SAMPLE interval requested from the target")
	duration := flag.Duration("duration", 30*time.Second, "measurement window (after warmup)")
	warmup := flag.Duration("warmup", 3*time.Second, "time to discard after sync_response")
	flag.Parse()

	p, err := gnmipath.Parse(*path)
	if err != nil {
		log.Fatal(err)
	}
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := gpb.NewGNMIClient(conn).Subscribe(ctx)
	if err != nil {
		log.Fatal(err)
	}
	err = stream.Send(&gpb.SubscribeRequest{Request: &gpb.SubscribeRequest_Subscribe{Subscribe: &gpb.SubscriptionList{
		Mode:         gpb.SubscriptionList_STREAM,
		Encoding:     gpb.Encoding_PROTO,
		Subscription: []*gpb.Subscription{{Path: p, Mode: gpb.SubscriptionMode_SAMPLE, SampleInterval: uint64(*interval)}},
	}}})
	if err != nil {
		log.Fatal(err)
	}

	// Initial sync tells us how many leaves one sample contains.
	leaves := 0
	for {
		r, err := stream.Recv()
		if err != nil {
			log.Fatal(err)
		}
		if r.GetSyncResponse() {
			break
		}
		leaves += len(r.GetUpdate().GetUpdate())
	}

	recvUntil := func(deadline time.Time, perSec *[]int) (updates, notifs int) {
		sec, secStart := 0, time.Now()
		for time.Now().Before(deadline) {
			r, err := stream.Recv()
			if err != nil {
				log.Fatal(err)
			}
			u := len(r.GetUpdate().GetUpdate())
			updates += u
			notifs++
			sec += u
			if perSec != nil && time.Since(secStart) >= time.Second {
				*perSec = append(*perSec, sec)
				sec, secStart = 0, time.Now()
			}
		}
		return
	}
	recvUntil(time.Now().Add(*warmup), nil)

	var perSec []int
	start := time.Now()
	updates, notifs := recvUntil(start.Add(*duration), &perSec)
	elapsed := time.Since(start).Seconds()
	sort.Ints(perSec)

	offered := float64(leaves) / interval.Seconds()
	fmt.Printf("path              %s\n", *path)
	fmt.Printf("leaves per sample %d\n", leaves)
	fmt.Printf("sample interval   %v (offered %.0f updates/s)\n", *interval, offered)
	fmt.Printf("window            %.1fs after %v warmup\n", elapsed, *warmup)
	fmt.Printf("updates           %d (%d notifications)\n", updates, notifs)
	fmt.Printf("updates/s         %.0f\n", float64(updates)/elapsed)
	if len(perSec) > 0 {
		fmt.Printf("per-second        min %d  median %d  max %d\n", perSec[0], perSec[len(perSec)/2], perSec[len(perSec)-1])
	}
}
