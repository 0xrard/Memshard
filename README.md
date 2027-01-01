# MemShard

MemShard turns **one warm, multi-GiB in-RAM search index** into **many isolated per-tenant query endpoints**. Each tenant is a virtax machine started from the same Point, so the guests share the loaded index copy-on-write. A small control plane (`memshard`) builds the generation, starts and removes tenants, forwards queries, and runs a reproducible benchmark.

This repository is a CLI and daemon. It is not a hosted web app.

The earlier kill-test harness (`memshard-killtest`) is still here. It measured whether the virtax Point/fork path was viable. MemShard is the product built on that result.

## The problem

A useful search or analytics index often lives in RAM and is several GiB. Giving every tenant its own copy multiplies host memory. Putting every tenant in one process shares the index but not the isolation boundary: one tenant's bug, network, or noisy query sits next to every other tenant.

MemShard keeps one loaded generation and starts a separate machine per tenant from that Point. Queries stay inside the tenant VM. The host should pay for roughly one loaded VM plus the dirty pages each tenant writes, not for N full copies of the index.

## What is new

- `memshard index build` loads a dataset, builds a Tantivy RAM index, captures a Point, copies the Point boot disk for a later fair cold baseline, then deletes the loader.
- `memshard tenant add|rm|ls` starts each tenant from the current Point on its own network with `Egress::Nothing`, and health-checks the guest before the tenant is marked ready.
- `memshard query` and `memshard serve` send queries into the tenant VM. The guest server stays bound to `127.0.0.1`.
- `memshard status` prints tenants, the current Point, and worker memory from the virtax API.
- `memshard bench` reprints the headline numbers with a **fair** cold baseline: a fresh VM that loads a **prebuilt** index from disk into RAM. The old from-scratch number is still printed and labelled.
- `memshard down` lists, then deletes, only the resources this run created.
- `memshard refresh` builds a new generation Point, starts replacement tenants one at a time, switches that tenant's route, then removes the old fork. Old tenants keep answering until their own route moves. The previous Point stays until `memshard down`.

- `memshard serve --idle-secs 120` hibernates idle tenant VMs with the virtax SDK and wakes them on the next query. After wake, guest wall-clock time can jump forward by the sleep duration; monotonic timers used by health checks and query timeouts do not have to jump with it.

## How MemShard uses virtax

Each primitive below is load-bearing. Removing it either duplicates RAM, drops isolation, or makes tenant start pay the cold-load cost again.

| Primitive | Why it is required |
| --- | --- |
| OCI machine + fs write + exec | The loader is a normal Debian guest. The control plane copies `memshard-guest` in and runs generate / index / serve. Debian `CMD ["bash"]` is replaced with `/bin/sleep infinity` so the VM stays up. |
| Point capture | The Point is memory plus disks at one instant, after the index is already in RAM and the query server is healthy. |
| `create_from_point` | A tenant starts from that Point. The guest continues with the warm reader. Fork start on the live kill-test was under 1 s. |
| Point boot disk copy | `create_from_point` needs a boot disk. MemShard copies the Point disk with this run's labels instead of an unlabeled helper copy. |
| One network per tenant | virtax isolates networks. Same-network peers can still reach each other by design, so tenants do not share a network. |
| `Egress::Nothing` | The tenant cannot open the public internet. Isolation probes check that. |
| Point outliving its source | The loader is deleted after capture. Tenants keep starting from the Point. Refresh later relies on the same property. |
| Labels `memshard.run=<run-id>` and name prefix `ms-<run-id>-` | Every mutation is refused unless both match. Cleanup deletes only this run. |

### Why a Firecracker snapshot alone is not enough

A Firecracker snapshot can restore one VM's memory and disk. MemShard needs more than restore:

- N tenants must **share** the restored pages copy-on-write while they run at the same time. A snapshot file on disk does not give you that sharing by itself.
- Each tenant still needs its own machine identity, disk, and network. MemShard uses virtax Points and per-tenant networks for that.
- The control plane has to capture, fork, health-check, query, and clean up through one API, with ownership labels on every object.

### Why a shared process alone is not enough

One process can share an in-RAM index cheaply. It does not give each tenant a VM boundary, a private network, or `Egress::Nothing`. A tenant escape or a bind on `0.0.0.0` would sit on the same host process as every other tenant. MemShard keeps the shared pages **and** a machine per tenant.

## Architecture

```mermaid
flowchart LR
  subgraph host [virtax worker]
    Point["Point: warm RAM index"]
    T1["Tenant A VM\nown network\nEgress Nothing"]
    T2["Tenant B VM\nown network\nEgress Nothing"]
    Point -. copy-on-write .-> T1
    Point -. copy-on-write .-> T2
  end
  CLI["memshard CLI / HTTP router"] -->|exec query on localhost in guest| T1
  CLI -->|exec query on localhost in guest| T2
  Loader["Loader VM"] -->|capture Point, then delete loader| Point
```

The guest query server binds `127.0.0.1:18080`. The router and `memshard query` reach it with virtax exec, so the tenant network does not expose the search port.

## Measured kill-test results

These numbers are from the v6 kill-test, not from a later `memshard bench` run. They were collected on a real single-node virtax 0.1.30 cluster installed inside a boxd.sh machine.

| Item | Value |
| --- | --- |
| Run id | `6b375e6f-1a3caa62` |
| Cluster | virtax 0.1.30, single node, nested virt in boxd.sh |
| Dataset / VMs | 2.5 GiB dataset, 4 GiB VMs, 6 forks |
| Loaded index RSS | 2.09 GiB |
| Host RAM vs one VM | **1.035x** pre-run baseline (gating) / 0.901x settled, under 60 s concurrent load from all tenants |
| Dirty-page delta | max 828 KiB per fork (0.038%); first query 0 |
| Queries | 30,274 queries, 0 errors, p50 ~11.4 ms, p99 ~16.5 ms |
| Fork start | max 754 ms |
| First query | 105 ms |
| Cold first query | 406 s, **not a fair comparison**: that cold path included dataset generation and index build |
| Isolation | PASS. One network per tenant. Same-network peers stay reachable by virtax design. |

Caveats: one node, nested virtualization, six tenants. Host RAM ratios use worker `memory_in_use` after a 25 s settle window, and the gate uses the higher of the pre-run and settled ratios.

`memshard bench` adds the fair cold path: boot a fresh VM from a copy of the captured index disk and load that prebuilt index into RAM.

## Quickstart on a single-node virtax cluster

Prerequisites:

- Rust 1.100 or later (`rust-toolchain.toml` pins 1.101.0)
- A virtax cluster that can pull `docker.io/library/debian:bookworm-slim`
- `VIRTAX_API` and `VIRTAX_API_KEY`, or a `vx login` session
- Worker free memory for the loader (or later, the tenants) plus a 2 GiB host reserve

Never print `VIRTAX_API_KEY` or a session token. Dry-run creates nothing and does not open a virtax client.

```bash
cargo build --release -p memshard-guest -p memshard
./scripts/memshard.sh dry-run
```

Live run, after credentials are set:

```bash
export VIRTAX_API='https://YOUR-API'   # or a bare IP on the cluster network
export VIRTAX_API_KEY='...'            # never echo this
./target/release/memshard --dry-run index build --dataset-gib 2.5
./target/release/memshard index build --dataset-gib 2.5 --memory-gib 4
./target/release/memshard tenant add acme
./target/release/memshard query acme alpha
./target/release/memshard serve --listen 127.0.0.1:8080
# then: curl 'http://127.0.0.1:8080/t/acme/query?q=alpha'
./target/release/memshard status
./target/release/memshard bench --tenants 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60
./target/release/memshard refresh --dataset-gib 2.5
./target/release/memshard down
```

`scripts/memshard.sh` builds the binaries and runs dry-run unless you pass `live` and credentials are already present. It does not install virtax, Docker, or a cluster.

### virtax on boxd.sh (proven install notes)

These steps were used for the passing kill-test. They install a cluster; MemShard itself never runs them.

1. Install `linux-headers` for the running kernel and `dkms`, then install virtax so `virtax_host` can build.
2. Unmask `ssh.socket` and start `ssh.service`.
3. Allow the virtax guest range through Docker's forwarding chain:
   `iptables -I DOCKER-USER -s 10.64.0.0/10 -j ACCEPT` and the matching destination rule if your install needs it.
4. Point the client at the cluster with a bare IP: `VIRTAX_API=<bare-ip>` (the cluster API on that address, not an `https://` URL).
5. Run long jobs detached. `boxd machine exec` drops idle sessions, so a 2.5 GiB index build or a 60 s bench must not depend on that exec staying open. Use `nohup`, `tmux`, or the boxd equivalent, and write logs to a file.

## Safety

- Credentials go only to the configured virtax API and are never logged.
- Dry-run never constructs a live client.
- MemShard never edits cluster config, never runs the installer, and never touches machines it did not create.
- Every create, grow, stop, and delete carries the run id. Deletes require both the `memshard.run` label and the `ms-<run-id>-` name prefix.
- A cleanup guard runs on error and on SIGINT/SIGTERM. `memshard down` lists first, then deletes that run.
- `memshard down --list-only` prints owned resources and deletes nothing.

## Limitations

- Single-node measurements only, including the nested boxd.sh run above.
- The guest query port stays on localhost; remote clients go through `memshard serve` or `memshard query`.
- Tenant names are `[a-z0-9-]`, 1 to 24 characters.
- Same-network peers are reachable. Isolation depends on one network per tenant.
- `memshard bench` needs at least two tenants so the cross-tenant probe has a target.
- Fair cold still pays VM boot plus loading the prebuilt index into RAM. It does not include dataset generation.
- Refresh needs room for the old tenants plus one extra VM (loader, then one replacement). It does not start every new tenant before removing the old ones.
- Hibernate/wake is wired to the official SDK. This tree has not re-measured wake latency on a live cluster.
- After hibernate, do not trust guest wall-clock time. MemShard health and query paths wait on monotonic timeouts.
- This tree's unit tests do not replace a live cluster run of `memshard bench`.

## License

MIT. See [LICENSE](LICENSE).

## Kill-test harness

The measurement harness remains available:

```bash
cargo build --release -p memshard-guest -p memshard-killtest
./target/release/memshard-killtest dry-run --forks 6 --dataset-gib 2.5 --memory-gib 4
```

See [RUNBOOK.md](RUNBOOK.md) for the operator procedure and [AUDIT.md](AUDIT.md) for the safety checks.
