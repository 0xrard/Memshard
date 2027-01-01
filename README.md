# MemShard kill-test harness

This repository is a **CLI/harness only**. It is not a web app. Nothing here is published.

MemShard asks whether one virtax machine can load a multi-GB read-only search index into RAM, capture a Point, and then start N isolated tenant machines from that Point that share the warm index copy-on-write.

The harness decides in at most three hours of wall clock whether that idea is viable. It **measures** the kill criteria. It does not assume them.

## What it tests

The guest copies the Tantivy index into a RAM directory, touches every copied byte, warms a long-lived reader, and serves queries from that in-process copy. Tantivy was chosen over DuckDB because a committed Tantivy index is immutable: read-only queries do not rewrite posting lists.

| # | Question | How it is measured | PASS rule |
| --- | --- | --- | --- |
| 1 | Did the loader actually hold a multi-GiB index in RAM? | After serve starts, read guest `smaps_rollup` Rss for the serve process and print it. | For a dataset of at least 2 GiB, loaded RSS is at least 1 GiB. |
| 2 | Do read-only queries dirty too many **new** heap pages? | After start-from-point, wait with `/health` (no index query), capture the smaps baseline, run the first query and record that dirtying, then run the concurrent load and capture again. Gate on the Private_Dirty delta from the pre-query baseline. Absolute Private_Dirty is reported as pre-fork heap info. | Every fork delta stays at or under 15% of the loaded serve-process RSS (configurable). The gate is INVALID if the workload error rate is over 1% or any tenant has zero successful queries. |
| 3 | Does host RAM stay low while every tenant queries at once? | Fire the workload from all forks together for `--load-secs` (default 60). Sample worker `memory_in_use` during the load. Gate on the peak delta versus one loaded VM. Report p50/p99 latency and success/error counts per tenant. | Peak ratio `<= 2.0` (configurable). INVALID if fewer than 10 valid samples or the host-memory delta is `<= 0`. |
| 4 | Is the first query on a fork much faster than a cold load? | Cold path on a fresh machine that is deleted before forks. Warm path: fork startup and first query against the server carried in the Point. | Median fork first query is at least 5× faster than cold load. Fork startup target is `< 1s`. |
| 5 | Is tenant isolation actually tight? | From inside a fork, TCP-probe same-network peers, per-tenant peers, a canary, cluster nodes, host services, metadata, and `1.1.1.1:443`. | Internet, cluster nodes, host services, metadata, and per-tenant peers must be blocked. Same-network reachability is a finding. |

A single `PASS` or `FAIL` is printed to stdout and written to `results/<run-id>.json` and `results/<run-id>.md`.

## Why Tantivy

DuckDB in-memory analytics is a strong product fit, but even read-only SQL can allocate hash tables and update buffer-manager metadata. Tantivy searchers are built for concurrent read-only queries against an immutable index. That gives the kill-test the cleanest shot at a small Private_Dirty **delta** after reads. If Tantivy still dirties too many new pages, MemShard fails honestly.

## Defaults for a 32 GiB single-node cluster

- `--dataset-gib 2.5`
- `--memory-gib 4` (refused unless ~0.85x dataset RSS + 1 GiB headroom fits)
- `--forks 6`
- `--load-secs 60`
- Sequential phases: cold VM deleted before forks; loader deleted after the point; isolation extras after the RAM measurement.
- After loader and cold removal, the harness polls worker `memory_in_use` every 2 s for up to 120 s until the value stays unchanged for 25 s (`--settle-window-secs`), then applies the forks capacity gate. Four identical readings over ~6 s are not enough: workers report memory about every 10 s. If the cap expires first, forks may start only when free memory is sufficient, and the RAM gate is INVALID.
- The report prints both RAM ratios: peak minus the settled post-removal baseline, and peak minus the pre-run baseline. The gate uses the higher (more conservative) ratio and labels which definition gated.
- Loader and cold boot disks are grown so the dataset and index fit. virtax image disks otherwise stay near the image size.
- Expected peak: 27 GiB allocated (6×4 + 3) plus 2 GiB host reserve = **29 GiB**.

## Prerequisites

- Rust 1.100 or later (`rust-toolchain.toml` pins 1.101.0).
- Access to a virtax cluster, including a single-node install inside a boxd.sh machine.
- Credentials: `VIRTAX_API` and `VIRTAX_API_KEY`, or a `vx login` session in `~/.config/virtax/session.json` (or `$XDG_CONFIG_HOME/virtax/session.json`).
- The cluster must be able to pull `docker.io/library/debian:bookworm-slim` (or the image you pass with `--image`). That pull is done by the cluster when a disk is made, not by this harness.
- Worker **free** memory of at least the printed expected peak.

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

The default run does **not** need that image. The harness boots Debian slim and copies `memshard-guest` in with the virtax fs API. OCI machines run `/bin/sleep infinity` so Debian `CMD ["bash"]` cannot stop the VM.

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
./target/release/memshard-killtest dry-run --forks 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60
```

Recommended real run on a 32 GiB single-node cluster (hard stop at 3 hours):

```bash
export VIRTAX_API=https://api.example
export VIRTAX_API_KEY=...   # never echo this
./target/release/memshard-killtest run \
  --forks 6 \
  --dataset-gib 2.5 \
  --memory-gib 4 \
  --load-secs 60 \
  --guest-bin ./target/release/memshard-guest
```

Useful flags: `--try-eight`, `--forks 8`, `--deadline-secs 10800`, `--results-dir results`, `--run-id <id>`, `--dirty-fraction-limit 0.15`, `--ram-ratio-limit 2.0`, `--settle-window-secs 25`, `--settle-timeout-secs 120`.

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
| 2.5 GiB default | Often well under 3 hours; index build dominates |
| 4 GiB max | Still bounded by `--deadline-secs` (max 10800) |

If the deadline hits, the run stops, cleanup runs, and the verdict is not PASS.

## How to read the verdict

- Exit code `0`: `PASS`
- Exit code `2`: `FAIL` (measurements completed)
- Exit code `1`: harness error
- Exit code `130`: interrupted; cleanup attempted

Read the table first. Confirm loaded index RSS is multi-GiB for the default dataset. A FAIL on RAM ratio or dirty-page **delta** means copy-on-write sharing is not good enough. Absolute Private_Dirty is labelled pre-fork heap info: those pages can stay dirty inside the guest even when the host still shares them. A FAIL on isolation after per-tenant networks means tenant machines can still reach something they should not.

## SDK calls used

All of these are official `virtax` 0.1.29 APIs:

| Primitive | SDK call |
| --- | --- |
| Connect | `Client::connect` / `Client::builder` |
| Cluster build | `Client::version` |
| Host RAM | `Client::nodes` (`Worker.memory_in_use`, `memory_given`), `Client::totals` |
| Host services | `Client::host_services().list` |
| Network | `Client::networks().create().name().label()` |
| Boot disk | `Client::disks().from_image().name().label().wait()`, then `DiskHandle::grow` for loader and cold disks |
| Disk copy | `DiskHandle::copy().name().label().wait()` |
| Loader / cold / canary | `Machines::create_oci(...).command(["/bin/sleep"]).args(["infinity"]).net(Net::new("eth0", net).egress(...)).wait()` |
| Point | `MachineHandle::capture().name().label().wait()` |
| Fork | `Machines::create_from_point(point, boot).net(...egress(Egress::Nothing)).wait()` |
| Guest files / exec | `MachineHandle::fs().write`, `MachineHandle::exec` |
| Stop / remove | `MachineHandle::stop().force().wait()`, `MachineHandle::remove()` |
| Point / disk / network remove | `PointHandle::remove`, `DiskHandle::remove`, `NetworkHandle::remove` |

Hibernate is not required for this kill-test. The Point is captured from a running loader.

## What this environment could not verify

This v6 harness was built and unit-tested **without a live cluster run of this commit**. The following stay unverified until you run it:

- Real Point capture, copy-on-write RAM sharing, and fork startup times at a 2.5 GiB dataset
- Peak worker `memory_in_use` during a 60 s concurrent load
- Guest `smaps_rollup` deltas after that load
- Isolation probe results against your networks, host services, and node addresses
- Whether a 32 GiB worker reports at least 29 GiB free for the printed peak

Unit tests cover parsing, thresholds, report rendering, run-id delete guards, dry-run with zero mutating calls, and source-level audit checks.

## Safety rules the harness follows

- Never patches virtax, never edits `cluster.toml`, never runs the installer.
- Never touches machines it did not create.
- Every created machine, disk, point, and network carries `memshard.run=<run-id>` and a `ms-<run-id>-` name prefix.
- Deletes and disk grows are refused unless both the label and the prefix match.
- Cleanup runs on success, error, panic (drop guard), SIGINT/SIGTERM, and `cleanup --run-id`.
- Dry-run constructs no live client and makes no cluster calls.
