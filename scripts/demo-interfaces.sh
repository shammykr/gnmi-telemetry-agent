#!/bin/sh
# Creates demo interfaces inside the container, generates some traffic on
# them, flaps one link so ON_CHANGE subscriptions have something to report,
# then execs the given command (the agent). Needs CAP_NET_ADMIN.
set -e

ip link add veth0 type veth peer name veth1 2>/dev/null || true
ip link add dummy0 type dummy 2>/dev/null || true
ip link add dummy1 type dummy 2>/dev/null || true
ip addr add 10.98.0.1/24 dev veth0 2>/dev/null || true
ip addr add 10.99.0.1/24 dev dummy0 2>/dev/null || true
for i in veth0 veth1 dummy0 dummy1; do ip link set "$i" up; done

# Traffic: ARP requests leave veth0 and arrive on veth1; pings to a host
# behind dummy0 are counted as tx and silently dropped.
(while true; do ping -q -c 50 -i 0.2 -W 1 10.98.0.2 >/dev/null 2>&1; done) &
(while true; do ping -q -c 50 -i 0.1 -s 1000 10.99.0.2 >/dev/null 2>&1; done) &
# Flap dummy1 every 20s.
(while true; do sleep 20; ip link set dummy1 down; sleep 20; ip link set dummy1 up; done) &

exec "$@"
