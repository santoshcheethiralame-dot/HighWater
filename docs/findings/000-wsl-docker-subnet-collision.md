# 000 — Docker bridge silently unroutable under WSL2 (subnet collision)

**Category:** environment, not a Couchbase defect
**Severity:** blocks all multi-node work until fixed
**Status:** fixed in `cluster.sh` by probing for a free subnet

> Numbered `000` because it is not a durability finding. It is here to establish
> the format the real findings use — symptom, evidence, mechanism, fix — and
> because anyone reproducing this harness on WSL2 will hit it.

## Symptom

The cluster comes up correctly. All three containers are healthy, both buckets
exist, `docker exec` into any node works, and the admin UI on `localhost:8091`
responds. But every check that reaches a node *from the host* fails:

```
✗ every node reachable   172.28.0.11 unreachable: dial tcp 172.28.0.11:8091:
                         connect: no route to host
✗ durable write          unambiguous timeout | {"operation_id":"WaitUntilReady",
                         "retry_reasons":["NOT_READY","CONNECTION_ERROR"],
                         "retry_attempts":28}
```

The misleading part: the bootstrap *appears* plausible because the SDK retries
and reports a generic timeout rather than a routing error. Only the direct
reachability probe named the real cause.

## Evidence

```console
$ ip route get 172.28.0.11
172.28.0.11 dev eth0 src 172.28.13.240 uid 1000

$ ip -br addr show eth0
eth0    UP    172.28.13.240/20

$ ip route
default via 172.28.0.1 dev eth0 proto kernel
172.28.0.0/20 dev eth0            proto kernel scope link src 172.28.13.240
172.28.0.0/16 dev br-1c5929acd94f proto kernel scope link src 172.28.0.1

$ ping -c1 -W2 172.28.0.11
1 packets transmitted, 0 received, 100% packet loss

$ docker exec hw1 curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8091/pools
401                      # the node itself is perfectly healthy
```

## Mechanism

WSL2 places its own virtual NIC on a `172.x` network — here `172.28.13.240/20`,
with the Windows host as the default gateway at `172.28.0.1`. The Docker bridge
was created on `172.28.0.0/16`, which **overlaps** it, and the bridge gateway
took the *same* address, `172.28.0.1`.

Two routes then matched traffic for `172.28.0.11`:

| Route | Prefix length |
|---|---|
| `172.28.0.0/20 dev eth0` | /20 — **more specific, wins** |
| `172.28.0.0/16 dev br-…` | /16 |

Longest-prefix match sends the packets out `eth0` to the Windows host, which has
no idea what `172.28.0.11` is and drops them. The containers were never
addressed at all. Nothing logs an error, because from the kernel's point of view
this is an ordinary routing decision.

The specific range is not stable: WSL2's subnet varies between machines and can
change across reboots, so hardcoding *any* subnet is fragile — a config that
works on one laptop silently breaks on another.

## Fix

`cluster.sh` now probes for a subnet the host has no on-link route to, instead of
assuming one:

```bash
# "ip route get" prints "via <gw>" when the address is reached through a gateway
# (nothing local claims it) and a bare "dev X src Y" when it is on-link.
on_link() {
  local out
  out=$(ip route get "$1" 2>/dev/null || true)
  [ -n "$out" ] && ! grep -q " via " <<<"$out"
}
```

Candidates are tried in order (`10.88.0`, `10.89.0`, …), skipping any that is
on-link or already claimed by another Docker network. The chosen addresses are
written to `.highwater.env`, which the Go harness reads — so the seed list and
the cluster map cannot drift apart.

## Why the diagnosis was quick

`doctor`'s reachability check probes **each node individually** rather than
relying on the SDK's bootstrap. Bootstrap succeeding tells you almost nothing
here: the SDK will happily connect to whichever node answers and then fail on
the streams for the other two. Checking every node separately turned an opaque
`WaitUntilReady` timeout into a one-line `no route to host` against a specific
address.

That is the general lesson for the harness: **a check that only exercises the
happy path will not tell you which of several things broke.** The same reasoning
applies to the durability invariants — an ambiguous write must be recorded as
indeterminate rather than collapsed into success or failure, or the checker
reports confident nonsense.
