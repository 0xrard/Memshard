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

## Headline result: 2.5 GiB MemShard bench

Re-validation of `fcb73c4` on 1 Jan 2027, virtax 0.1.30, single node, nested virtualization, boxd 8 vCPU / 32 GiB. Command: `memshard bench --tenants 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60`. Verdict: **PASS**. Cleanup left 0 resources.

| Item | Value |
| --- | --- |
| Loaded index RSS | 2,165,316 KiB |
| One loaded VM host delta | 4,619,104,256 B |
| Host RAM vs one VM | **1.162x** gated on pre-run baseline (5,368,741,888 B; 60/60 valid samples) / 1.000x settled |
| Fair cold (prebuilt index from disk into RAM) | 48,853 ms |
| From-scratch cold (generate + index + first query; not a fair comparison) | 392,029 ms |
| Fork start max | 686 ms (680, 527, 492, 488, 478, 483) |
| First query max | 154 ms (317x faster than fair cold; 58x including fork start) |
| Queries | 29,905 in 60 s, 0 errors |
| Latency | p50 11.33–11.41 ms, p99 17.89–18.65 ms |
| Dirty pages | first-query max 844 KiB; dirty delta max 1,672 KiB (0.08% of index) |
| Isolation | PASS. Other tenant and internet blocked. |

Host RAM ratios use worker `memory_in_use`. The gate uses the higher of the pre-run and settled ratios.

### Refresh under load

`refresh --dataset-gib 0.5 --drain-secs 3`, 2 tenants, 4 concurrent HTTP workers through `memshard serve`: **14,119 / 14,119 HTTP 200**, 0 errors, over 77.45 s covering the full 73,536 ms refresh. New gen-2 forks started in 360 ms and 415 ms. Router latency p50 20.87 ms, p99 45.40 ms. Logical tenant names were preserved. An earlier pre-fix run had 1 failed query out of 580; that race was found and fixed.

### Hibernate / wake (`serve --idle-secs 15`)

Worker `memory_in_use` fell from 6,402,830,336 B to 2,670,280,704 B, about 3.48 GiB reclaimed. Wake-on-query took 427 ms versus 26 ms for a warm query. Selective wake was verified.

Total validation cost on boxd was about **$0.35**.

## Supporting evidence

### 0.5 GiB product bench, 6 tenants, 2 GiB VMs, 30 s

Earlier live run on the same class of cluster, before the 2.5 GiB re-validation.

| Item | Value |
| --- | --- |
| Fair cold (fresh VM loads prebuilt index from disk into RAM) | 12,191 ms |
| From-scratch cold (generate + index + first query; not a fair comparison) | 58,316 ms |
| Fork start max | 463 ms |
| First query max | 74 ms |
| Queries | 45,952 queries, 0 errors, p50 ~3.6 ms, p99 ~6.7–7.1 ms |
| Dirty-page delta | first-query max 36 KiB; post-load max 888 KiB |
| Host RAM vs one VM | **1.569x** pre-run baseline (gating) / 1.454x settled |
| Isolation | PASS |

### 0.5 GiB product bench, 8 tenants, same dataset and VM size

| Item | Value |
| --- | --- |
| Fair cold | 11,949 ms |
| Fork start max | 500 ms |
| First query max | 49 ms |
| Queries | 48,268 queries, 0 errors, p50 ~3.1–3.9 ms, p99 ~15–19 ms |
| Dirty-page delta max | 940 KiB |
| Host RAM vs one VM | **1.400x** pre-run baseline / 1.305x settled |
| Isolation | PASS |

### v6 kill-test

These numbers are from the earlier kill-test harness, run id `6b375e6f-1a3caa62`, on a real single-node virtax 0.1.30 cluster inside a boxd.sh machine. Dataset 2.5 GiB, 4 GiB VMs, 6 forks.

| Item | Value |
| --- | --- |
| Loaded index RSS | 2.09 GiB |
| Host RAM vs one VM | **1.035x** pre-run baseline (gating) / 0.901x settled, under 60 s concurrent load |
| Dirty-page delta | max 828 KiB per fork (0.038%); first query 0 |
| Queries | 30,274 queries, 0 errors, p50 ~11.4 ms, p99 ~16.5 ms |
| Fork start | max 754 ms |
| First query | 105 ms |
| Cold first query | 406 s, **not a fair comparison**: that cold path included dataset generation and index build |
| Isolation | PASS. One network per tenant. Same-network peers stay reachable by virtax design. |

Caveats for all of the above: one node, nested virtualization. The 2.5 GiB product bench used six tenants.

## Quickstart on a single-node virtax cluster

Run every command from the repository root. The guest binary resolves to `target/release/memshard-guest` (then `target/debug/memshard-guest`). From another directory, pass `--guest-bin` or set `MEMSHARD_GUEST_BIN`.

Prerequisites:

- Rust 1.100 or later (`rust-toolchain.toml` pins 1.101.0)
- A virtax cluster that can pull `docker.io/library/debian:bookworm-slim`
- Credentials: `VIRTAX_API` plus `VIRTAX_API_KEY`, or a `vx login` session
- Worker free memory for the current phase plus a 2 GiB host reserve

`Api::from_str` in the virtax SDK accepts exactly two forms:

- The cluster's own API: a DNS name or an IP address, **without a port**. The control API on port **7400** is implied. Live runs used the bare host IP, for example `VIRTAX_API=203.0.113.10`.
- The outside TLS endpoint: `https://` and a DNS name, without a port or a path, for example `VIRTAX_API=https://api.example.com`. `https://` plus an IP is rejected.

`connect.rs` then uses `VIRTAX_API_KEY` if it is set. If the key is unset, it uses a `vx login` session from `~/.config/virtax/session.json` (or `$XDG_CONFIG_HOME/virtax/session.json`) when that session is for the same API. Never print `VIRTAX_API_KEY` or a session token. Dry-run creates nothing and does not open a virtax client.

The default 2.5 GiB bench takes more than 10 minutes: from-scratch index build was about 6.5 minutes, and fair cold was about 49 s. With 4 GiB VMs it needs about 29 GiB free worker memory (6 tenants + the Point + a cold VM). For a quick try, use `--dataset-gib 0.5 --memory-gib 2` (validated at 6 and 8 tenants). Cold starts wait up to `--cold-health-secs` (default 300). Warm forks and wakes wait up to `--warm-health-secs` (default 15). On boxd, run long commands in `tmux` or `nohup`: `boxd machine exec` drops idle sessions.

Query terms come from the synthetic vocabulary: `alpha`, `bravo`, `tenant`, `memory`, `search`, `invoice`, `region`, and the rest of the generator word list.

### Try it

1. Build:

```bash
cargo build --release -p memshard-guest -p memshard
```

2. Dry-run (creates nothing, needs no credentials):

```bash
./target/release/memshard --dry-run index build --dataset-gib 0.5 --memory-gib 2
```

3. Set the API. Use the cluster host IP that worked live. Read the key without echoing it:

```bash
export VIRTAX_API=203.0.113.10
export VIRTAX_API_KEY="$(cat .virtax-state/api-key)"
```

   Or skip the key and use a current `vx login` session.

4. Build a generation. Quick option:

```bash
./target/release/memshard index build --dataset-gib 0.5 --memory-gib 2
```

   Default size, if the worker has the memory:

```bash
./target/release/memshard index build --dataset-gib 2.5 --memory-gib 4
```

5. Add a tenant. The command prints an access token once; store it as `TOKEN`:

```bash
./target/release/memshard tenant add acme
```

6. Query it. `alpha` is in the synthetic vocabulary:

```bash
./target/release/memshard query acme alpha
```

7. Serve HTTP, then curl from another shell:

```bash
./target/release/memshard serve --listen 127.0.0.1:8080
curl -H "Authorization: Bearer $TOKEN" 'http://127.0.0.1:8080/t/acme/query?q=alpha'
```

8. Status:

```bash
./target/release/memshard status
```

9. Remove everything this run created:

```bash
./target/release/memshard down
```

`scripts/memshard.sh` builds the binaries and runs dry-run unless you pass `live` and credentials are already present. It does not install virtax, Docker, or a cluster.

### Reproduce the results

These are separate from the try-it path. Use the 2.5 GiB size for the headline bench.

```bash
./target/release/memshard bench --tenants 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60
./target/release/memshard refresh --dataset-gib 2.5
./target/release/memshard down
```

Quick bench, validated at 6 and 8 tenants:

```bash
./target/release/memshard bench --tenants 6 --dataset-gib 0.5 --memory-gib 2 --load-secs 30
```

### virtax on boxd.sh (copy-paste install that worked live)

This installs a throwaway single-node cluster. MemShard never runs the installer and never edits `cluster.toml`. virtax **0.1.30** was used. Official one-server guide: [https://docs.virtax.dev/setup/install/one-server](https://docs.virtax.dev/setup/install/one-server). Example IP `203.0.113.10` and user `boxd` are placeholders.

On your computer:

```bash
boxd new memshard-vx --vcpu 8 --memory 32G --delete-after 2h
```

Inside the machine, as `boxd`:

```bash
sudo apt-get update
sudo apt-get install -y dkms build-essential linux-headers-$(uname -r)
sudo systemctl unmask ssh.socket ssh.service
sudo systemctl enable --now ssh.service
ssh-keygen -t ed25519 -N '' -f ~/.ssh/id_ed25519
cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
sudo iptables -I DOCKER-USER -s 10.64.0.0/10 -j ACCEPT
sudo iptables -I DOCKER-USER -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT
curl -fsSL https://storage.googleapis.com/virtax-releases/install-virtax-install.sh | sh
./virtax-install init --example single-node
```

`virtax-install` must SSH to `boxd@<eth0 ip>` with passwordless sudo. Put the machine's eth0 address in `cluster.toml` (replace the example `ubuntu@192.0.2.10` / `192.0.2.10`, and set `outside = "eth0"`):

```bash
IP=$(ip -4 -br addr show eth0 | awk '{print $3}' | cut -d/ -f1)
sed -i "s/ubuntu@192.0.2.10/boxd@${IP}/g; s/192.0.2.10/${IP}/g; s/outside = \".*\"/outside = \"eth0\"/" cluster.toml
./virtax-install up cluster.toml --dry-run
./virtax-install up cluster.toml
export VIRTAX_API="$IP"
export VIRTAX_API_KEY="$(cat .virtax-state/api-key)"
```

The API key file is `.virtax-state/api-key`. The `export` above reads it without printing it. Do not `echo` `$VIRTAX_API_KEY`.

## Private tenant data (validation pending)

Live validation of the remaining lost-write and private-RAM fixes is pending. Default `bench`, `refresh`, and hibernate behaviour is unchanged unless you opt in.

Each tenant keeps the shared warm base index read-only and adds a small private overlay: a disk-backed Tantivy index plus an append-only JSONL file on that tenant VM's disk. Queries search base and private, merge by score, and tag each hit as `base` or `private`. `tenant add` mints a random access token and prints it once. State stores only a SHA-256 hash. The router requires `Authorization: Bearer <token>` on that tenant's query, ingest, and health routes, and on `GET /tenants`. Unknown tenants return 401 when auth is on. Tenant health does not wake a hibernated VM. `--no-auth` exists only for bench or a local demo.

```bash
./target/release/memshard tenant add acme
# prints the token once; store it now
./target/release/memshard tenant ingest acme docs.jsonl
./target/release/memshard query acme alpha
./target/release/memshard serve --listen 127.0.0.1:8080
curl -H "Authorization: Bearer $TOKEN" 'http://127.0.0.1:8080/t/acme/query?q=alpha'
curl -H "Authorization: Bearer $TOKEN" -X POST --data-binary @docs.jsonl 'http://127.0.0.1:8080/t/acme/docs'
./target/release/memshard tenant ls
./target/release/memshard status
```

`memshard refresh` sets the tenant hold under the hold-dir lock, waits for in-flight direct writes to finish, then exports each tenant's private docs from the old fork, ingests them into the new fork, and checks count plus checksum before the route switches. If verification fails, refresh aborts and keeps the old fork. During that tenant's switch window the router holds ingest requests for up to 30 s, queries keep going to the old fork, and held writes are replayed onto the new fork after the switch. The hold flag is cleared before a final replay pass. Each held write is its own file; the router removes that file after it sees completion. `refresh --under-load` fails unless acked writes equal the increase in private doc counts and the expected doc-id checksum matches the landed docs.

Private ingest is chunked into 4 MiB batches. Temp ingest files live under `/var/lib/memshard`, not `/tmp`. The guest private writer uses one thread, Tantivy's minimum budget, and no merges, then drops the writer after each commit. The serve process sets glibc to return free heap immediately and asks the kernel to drop cached file pages. `--private-docs-mib` reports host `memory_in_use` before ingest and after a short settle, plus host delta / private bytes, and prints guest serve RSS, helper RSS, page cache, and `/tmp` usage at each ingest step. A 64 MiB guest `touch-mem` probe runs before bulk ingest; the bench samples host memory for up to 15 s and keeps the maximum rise.

Optional measurement flags:

```bash
./target/release/memshard bench --tenants 6 --dataset-gib 0.5 --memory-gib 2 --private-docs-mib 1
./target/release/memshard refresh --dataset-gib 0.5 --under-load --load-secs 20
```

`--private-docs-mib` is off by default. `--under-load` starts a local router with `--no-auth` for the measurement window.

## Safety

- Credentials go only to the configured virtax API and are never logged.
- Dry-run never constructs a live client.
- MemShard never edits cluster config, never runs the installer, and never touches machines it did not create.
- Every create, grow, stop, and delete carries the run id. Deletes require both the `memshard.run` label and the `ms-<run-id>-` name prefix.
- A cleanup guard runs on error and on SIGINT/SIGTERM. `memshard down` lists first, then deletes that run.
- `memshard down --list-only` prints owned resources and deletes nothing.

## Limitations

- Single-node measurements only, including the nested boxd runs above.
- The guest query port stays on localhost; remote clients go through `memshard serve` or `memshard query`.
- Tenant names are `[a-z0-9-]`, 1 to 24 characters.
- Same-network peers are reachable. Isolation depends on one network per tenant.
- `memshard bench` needs at least two tenants so the cross-tenant probe has a target.
- Fair cold still pays VM boot plus loading the prebuilt index into RAM. It does not include dataset generation.
- Refresh needs room for the old tenants plus one extra VM (loader, then one replacement). It does not start every new tenant before removing the old ones.
- After hibernate, do not trust guest wall-clock time. MemShard health and query paths wait on monotonic timeouts.
- Eight tenants at 4 GiB each did not fit on this worker. virtax's default 1x nominal overcommit caps the 31.4 GiB worker at 6×4 GiB + 4 GiB point = 28 GiB committed, even though physical RAM still had more than 24 GiB free. That is a scheduler admission limit, not memory pressure. The cap is the `overcommit` setting in `cluster.toml`. MemShard did not change it. The 0.5 GiB run did reach 8 tenants, at 1.40x host RAM versus one VM.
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
