# gNMI Telemetry Agent

A network telemetry agent in Go. It reads Linux interface counters and
oper-status over **netlink**, serves them through a **gNMI** server whose paths
are defined by a **Yang** module, and exports the same data over **OTLP** to an
OpenTelemetry Collector, the way a switch OS streams telemetry to collectors.

- **gNMI server**: `Capabilities`, `Get`, and `Subscribe` in `STREAM` mode with
  `SAMPLE`, `ON_CHANGE` and `TARGET_DEFINED` subscriptions (initial sync,
  `sync_response`, `updates_only`, ON_CHANGE heartbeats, deletes for removed
  interfaces). Encodings: `PROTO`, `JSON`, `JSON_IETF`.
- **Yang model**: [`yang/gta-interfaces.yang`](yang/gta-interfaces.yang), an
  OpenConfig-style interfaces module. The agent parses it with
  [goyang](https://github.com/openconfig/goyang) at startup. It refuses to start
  if any served path is missing from the model, and rejects request paths the
  model does not define (`InvalidArgument`).
- **Collector**: polls `RTM_GETLINK` (IFLA_STATS64, operstate, flags) via
  [vishvananda/netlink](https://github.com/vishvananda/netlink).
- **OTLP exporter**: OpenTelemetry metrics SDK → OTLP/gRPC → Collector →
  Prometheus → Grafana (provisioned dashboard).
- **Watchdog**: supervises the collector goroutine and restarts it when it
  panics, exits or stops heartbeating (hung). Exposes `/healthz`.
- **CLI**: `gnmi-cli` for `capabilities`, `get` and `subscribe`.

## Architecture

```
                         ┌──────────────────────── agent ─────────────────────────┐
                         │                                                        │
  Linux kernel  netlink  │  ┌───────────┐  heartbeat  ┌──────────┐                │
  (veth, dummy, ───────────▶│ collector │────────────▶│ watchdog │──▶ /healthz    │ :8080
   eth, ...)  RTM_GETLINK│  └─────┬─────┘  restart    └──────────┘                │
                         │        │ snapshot                                      │
                         │        ▼                                               │
                         │  ┌───────────┐   ┌────────────────────┐                │
                         │  │   state   │──▶│ gNMI server        │◀── gnmi-cli,   │ :9339
                         │  │   store   │   │ Capabilities/Get/  │    bench,      │
                         │  └─────┬─────┘   │ Subscribe          │    gnmic ...   │
                         │        │         └─────────▲──────────┘                │
                         │        │                   │ paths validated against   │
                         │        │         yang/gta-interfaces.yang (goyang)     │
                         │        ▼                                               │
                         │  ┌───────────┐                                         │
                         │  │ OTLP exp. │                                         │
                         │  └─────┬─────┘                                         │
                         └────────┼───────────────────────────────────────────────┘
                                  │ OTLP/gRPC :4317
                                  ▼
                       OpenTelemetry Collector ──▶ Prometheus ──▶ Grafana
                          (prometheus exp :8889)      :9090        :3000
```

The store holds an immutable snapshot behind an atomic pointer. SAMPLE
subscriptions read it on their own ticker. ON_CHANGE subscriptions get woken
on every collector update and diff against what they last sent.

### Layout

```
cmd/agent          agent entrypoint (flags, wiring)
cmd/gnmi-cli       gNMI client: capabilities / get / subscribe
bench/             SAMPLE subscription throughput benchmark
yang/              Yang module (embedded into the binary)
internal/schema    goyang loader + path validation
internal/collector netlink poller (Linux), fault injection hook
internal/state     snapshot store + change notification
internal/gnmiserver gNMI RPCs and the path table
internal/gnmipath  string <-> gnmi.Path
internal/otlpexport OTLP metrics
internal/watchdog  supervisor + /healthz
deploy/            Collector, Prometheus and Grafana config
scripts/           creates demo veth/dummy interfaces and traffic in the container
```

## Paths

All leaves live under `/interfaces/interface[name=<ifname>]`:

| Path | Type | TARGET_DEFINED behaviour |
|---|---|---|
| `name`, `state/name` | string | on change |
| `state/ifindex`, `state/mtu` | uint | on change |
| `state/admin-status` | `UP`/`DOWN` | on change |
| `state/oper-status` | `UP`/`DOWN`/`UNKNOWN`/... | on change |
| `state/counters/{in,out}-{octets,pkts,errors,discards}` | counter64 | sample every 10s |

Use `name=*` (or leave out the key) as a wildcard. A shorter path selects the
whole subtree, e.g. `/interfaces/interface[name=veth0]/state/counters`.

## Running

The collector needs Linux netlink, so on macOS run everything with Docker.

```sh
docker compose up -d --build
```

| Service | URL |
|---|---|
| gNMI | `localhost:9339` (insecure gRPC) |
| Health | http://localhost:8080/healthz |
| Grafana | http://localhost:3000 (dashboard "gNMI Telemetry Agent - Interfaces") |
| Prometheus | http://localhost:9090 |

If a port is already taken, override it, e.g.
`GRAFANA_PORT=13000 PROMETHEUS_PORT=19090 HEALTH_PORT=18080 docker compose up -d`.

The agent container creates `veth0/veth1` and `dummy0/dummy1`, sends background
pings over them, and flaps `dummy1` every 20s so ON_CHANGE has something to
report ([`scripts/demo-interfaces.sh`](scripts/demo-interfaces.sh)).

### CLI

```sh
alias gnmi='docker compose exec agent gnmi-cli'   # or: go run ./cmd/gnmi-cli -addr localhost:9339

gnmi capabilities
gnmi get '/interfaces/interface[name=veth0]/state'
gnmi get -encoding json_ietf '/interfaces/interface[name=*]/state/counters/out-pkts'
gnmi subscribe -mode sample -interval 2s '/interfaces/interface[name=dummy0]/state/counters'
gnmi subscribe -mode on_change '/interfaces/interface/state/oper-status'
gnmi subscribe -mode target_defined -updates-only '/interfaces/interface[name=dummy1]/state'
```

Sample ON_CHANGE output while `dummy1` flaps:

```
04:50:46.134 /interfaces/interface[name=dummy1]/state/oper-status = UP
--- sync_response ---
04:50:55.134 /interfaces/interface[name=dummy1]/state/oper-status = DOWN
04:51:16.132 /interfaces/interface[name=dummy1]/state/oper-status = UP
```

### Watchdog

The compose file starts the agent with `-debug-faults`, which enables a fault
injection endpoint so you can watch the watchdog work:

```sh
curl -XPOST 'localhost:8080/debug/fault?kind=hang'    # collector stops heartbeating
curl -XPOST 'localhost:8080/debug/fault?kind=panic'   # collector goroutine panics
curl localhost:8080/healthz
```

```json
{"generation":2,"heartbeat_timeout_ms":3000,"last_heartbeat_age_ms":122,
 "last_restart_reason":"hung: no heartbeat for 3.495s","restarts":1,"status":"ok", ...}
```

`/healthz` returns 503 when the collector's last heartbeat is older than
`-heartbeat-timeout` (default 3x `-poll-interval`). The restart count is also
exported over OTLP as `agent.collector.restarts`. Docker's healthcheck uses
`/healthz`.

### Agent flags

| Flag | Default | |
|---|---|---|
| `-gnmi-addr` | `:9339` | gNMI listen address |
| `-poll-interval` | `1s` | netlink poll interval |
| `-include` | all | regexp of interface names to export |
| `-otlp-endpoint` | off | OTLP/gRPC endpoint, e.g. `otel-collector:4317` |
| `-otlp-interval` | `5s` | OTLP export interval |
| `-http-addr` | `:8080` | `/healthz` listen address |
| `-heartbeat-timeout` | 3x poll | watchdog hang threshold |
| `-debug-faults` | off | enable `/debug/fault` |

## Results

`bench/subscribe.go` opens **one** STREAM/SAMPLE subscription to
`/interfaces/interface[name=*]/state` (4 interfaces × 13 leaves = 52 leaves per
sample) and counts `gnmi.Update` messages received over a 30s window, after a
3s warmup.

```sh
docker compose exec agent bench -interval 10ms -duration 30s
docker compose exec agent bench -interval 1ms  -duration 30s
```

| Sample interval | Offered load | Delivered to 1 subscriber | Per-second min / median / max |
|---|---|---|---|
| 10 ms | 5,200 updates/s | **5,200 updates/s** (100%) | 5,200 / 5,252 / 5,252 |
| 1 ms (minimum allowed) | 52,000 updates/s | **45,533 updates/s** (88%) | 43,472 / 45,656 / 47,216 |

Environment: agent and benchmark in the same container over loopback, Docker
Desktop Linux VM (10 vCPUs, 8 GB) on an Apple M5, Go 1.22.

At 10ms the agent keeps up with the ~5K updates/s target with no shortfall in
any second. At the 1ms floor, the ticker plus building and sending one
notification per interface per tick tops out at ~45.5K updates/s, about 88% of
the offered rate.
