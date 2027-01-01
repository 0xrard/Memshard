# MemShard kill-test harness

This repository is a **CLI/harness only**. It is not a web app. Nothing here is published.

MemShard asks whether one virtax machine can load a multi-GB read-only search index into RAM, capture a Point, and then start N isolated tenant machines from that Point that share the warm index copy-on-write.

The harness decides in at most three hours of wall clock whether that idea is viable. It **measures** the four kill criteria. It does not assume them.

## What it tests

The guest keeps a Tantivy index in a RAM directory. Tantivy was chosen over DuckDB because a committed Tantivy index is immutable: read-only queries do not rewrite posting lists. Query scratch space can still dirty some heap pages; that is exactly what check 1 measures.

| # | Question | How it is measured | PASS rule |
| --- | --- | --- | --- |
| 1 | Do read-only queries dirty too many heap pages? | After a fixed 40-query workload, read guest `/proc/<pid>/smaps_rollup` `Private_Dirty` for the serve process on every fork. Also record worker `memory_in_use` / `memory_given` from the virtax SDK. | Every fork stays at or under 15% of the loaded serve-process RSS (configurable). |
| 2 | Does host RAM stay low with 6 (optionally 8) forks querying? | Sum of worker `memory_in_use` after the forks, minus the pre-run baseline, divided by the RAM attributed to one loaded VM. | Ratio `<= 2.0` (configurable). The report prints the ratio. |
| 3 | Is the first query on a fork much faster than a cold load? | Cold path: fresh machine, generate dataset, build on-disk index, first query. Warm path: fork startup time and first query against the already-running server carried in the Point. | Median fork first query is at least 5× faster than cold load. Fork startup target is `< 1s`. |
| 4 | Is tenant isolation actually tight? | From inside a fork, TCP-probe (a) a peer on the **same** network, (b) a peer on another tenant network, (c) a canary machine, cluster node addresses, host services, metadata addresses, (d) `1.1.1.1:443`. | Internet, cluster nodes, host services, metadata, and **per-tenant** peers must be blocked. Same-network reachability is reported as a finding. virtax isolates by network, so the harness puts each tenant on its own network. |

A single `PASS` or `FAIL` is printed to stdout and written to `results/<run-id>.json` and `results/<run-id>.md`.

## Why Tantivy

DuckDB in-memory analytics is a strong product fit, but even read-only SQL can allocate hash tables and update buffer-manager metadata. Tantivy searchers are built for concurrent read-only queries against an immutable index. That gives the kill-test the cleanest shot at low `Private_Dirty` after reads. If Tantivy still dirties too much, MemShard fails honestly.

## Prerequisites

- Rust 1.100 or later (`rust-toolchain.toml` pins 1.101.0).
- Access to your **existing** virtax cluster on Boxd.
- Credentials: `VIRTAX_API` and `VIRTAX_API_KEY`, or a `vx login` session in `~/.config/virtax/session.json` (or `$XDG_CONFIG_HOME/virtax/session.json`).
- The cluster must be able to pull `docker.io/library/debian:bookworm-slim` (or the image you pass with `--image`). That pull is done by the cluster when a disk is made, not by this harness.
- Enough worker RAM for one loaded VM plus copy-on-write dirtied pages. Default machine size is 6 GiB.

Never hardcode secrets. The harness never prints `VIRTAX_API_KEY` or a session token.

## Build

```bash
cargo build --release -p memshard-guest -p memshard-killtest
```

Optional local dataset (no cluster):

```bash
./target/release/memshard-guest generate --bytes 1048576 --out /tmp/sample.jsonl
# or
./target/release/memshard-killtest generate-dataset --dataset-gib 0.05 --out /tmp/sample.jsonl
```

Optional pre-baked guest image (package/image work happens only at build time):

```bash
docker build -f guest/Dockerfile -t memshard-guest:killtest .
```

The default run does **not** need that image. The harness boots Debian slim and copies `memshard-guest` in with the virtax fs API.

## Credentials and endpoint

| Source | What it holds |
| --- | --- |
| `VIRTAX_API` | Cluster API. `https://api.example` from outside, or a bare name/address on the cluster network. |
| `VIRTAX_API_KEY` | API key secret. |
| `~/.config/virtax/session.json` | vx session used when the env vars are unset. |
| `MEMSHARD_GUEST_BIN` | Optional path to `memshard-guest`. |

The harness talks only to the configured virtax API. Dataset generation is local or inside the guest.

## Run

Always dry-run first. Dry-run creates nothing and does not open a virtax connection:

```bash
./target/release/memshard-killtest dry-run --forks 6 --dataset-gib 2 --memory-gib 6
```

Real run (hard stop at 3 hours):

```bash
export VIRTAX_API=https://api.example
export VIRTAX_API_KEY=...   # never echo this
./target/release/memshard-killtest run \
  --forks 6 \
  --dataset-gib 2 \
  --memory-gib 6 \
  --guest-bin ./target/release/memshard-guest
```

Useful flags: `--try-eight`, `--forks 8`, `--deadline-secs 10800`, `--results-dir results`, `--run-id <id>`.

Cleanup a leftover run (lists first, then deletes only that run id):

```bash
./target/release/memshard-killtest cleanup --run-id <id>
./target/release/memshard-killtest cleanup --run-id <id> --list-only
```

See [RUNBOOK.md](RUNBOOK.md) for the numbered operator procedure and [AUDIT.md](AUDIT.md) for the five audit checks.

## Expected runtime

| Dataset | Typical shape |
| --- | --- |
| 0.05 GiB smoke | Minutes, if the cluster is healthy |
| 2 GiB default | Often well under 3 hours; index build dominates |
| 4 GiB max | Still bounded by `--deadline-secs` (max 10800) |

If the deadline hits, the run stops, cleanup runs, and the verdict is not PASS.

## How to read the verdict

- Exit code `0`: `PASS`
- Exit code `2`: `FAIL` (measurements completed)
- Exit code `1`: harness error
- Exit code `130`: interrupted; cleanup attempted

Read the table first. A FAIL on RAM ratio or dirty pages means copy-on-write sharing is not good enough. A FAIL on isolation after per-tenant networks means tenant machines can still reach something they should not.

## SDK calls used

All of these are official `virtax` 0.1.29 APIs:

| Primitive | SDK call |
| --- | --- |
| Connect | `Client::connect` / `Client::builder` |
| Cluster build | `Client::version` |
| Host RAM | `Client::nodes` (`Worker.memory_in_use`, `memory_given`), `Client::totals` |
| Host services | `Client::host_services().list` |
| Network | `Client::networks().create().name().label()` |
| Boot disk | `Client::disks().from_image().name().label().wait()` |
| Disk copy | `PointHandle::boot_disk`, `DiskHandle::copy().name().label().wait()`, `DiskHandle::update` |
| Loader / cold / canary | `Machines::create_oci(...).command(["sleep","infinity"]).net(Net::new("eth0", net).egress(...)).wait()` |
| Point | `MachineHandle::capture().name().label().wait()` |
| Fork | `Machines::create_from_point(point, boot).net(...egress(Egress::Nothing)).wait()` |
| Guest files / exec | `MachineHandle::fs().write`, `MachineHandle::exec` |
| Stop / remove | `MachineHandle::stop().force().wait()`, `MachineHandle::remove().disks(RemoveDisks::All)` |
| Point / disk / network remove | `PointHandle::remove`, `DiskHandle::remove`, `NetworkHandle::remove` |

Hibernate is not required for this kill-test. The Point is captured from a running loader.

## What this environment could not verify

This harness was built and unit-tested **without a live virtax cluster**. The following are unverified until you run it on Boxd:

- Real Point capture, copy-on-write RAM sharing, and fork startup times
- Worker `memory_in_use` deltas on your hosts
- Guest `smaps_rollup` after a multi-GB Tantivy RAM index
- Isolation probe results against your networks, host services, and node addresses
- Whether your cluster can place 6–8 machines of the chosen size
- Image pull of Debian slim by your workers

Unit tests cover parsing, thresholds, report rendering, run-id delete guards, dry-run with zero mutating calls, and source-level audit checks.

## Safety rules the harness follows

- Never patches virtax, never edits `cluster.toml`, never runs the installer.
- Never touches machines it did not create.
- Every created machine, disk, point, and network carries `memshard.run=<run-id>` and a `ms-<run-id>-` name prefix.
- Deletes are refused unless both the label and the prefix match.
- Cleanup runs on success, error, panic (drop guard), SIGINT/SIGTERM, and `cleanup --run-id`.
