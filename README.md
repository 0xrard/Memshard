# MemShard

One warm multi-GiB search corpus in RAM, forked copy-on-write into an isolated VM per tenant with virtax; every tenant gets its own private docs and bearer token, and the shared corpus can be refreshed live under load without losing a write.

MemShard is a CLI and daemon. A small control plane (`memshard`) builds the generation, starts and removes tenants, forwards queries, and runs a reproducible benchmark. The earlier kill-test harness (`memshard-killtest`) is still here. It measured whether the virtax Point/fork path was viable. MemShard is the product built on that result.

## The problem

A useful search corpus often lives in RAM and is several GiB. Giving every tenant its own copy multiplies host memory. Putting every tenant in one process shares the corpus and also shares the isolation boundary: one tenant's bug, network, or noisy query sits next to every other tenant.

MemShard keeps one loaded generation of the shared corpus and starts a separate machine per tenant from that Point. Each tenant then adds its own private documents. Queries stay inside the tenant VM. The host pays for roughly one loaded VM plus each tenant's private overlay, which is still far below a dedicated 4 GiB VM per tenant.

## What MemShard does

- `memshard index build` loads a dataset, builds a Tantivy RAM index, captures a Point, copies the Point boot disk for a later fair cold baseline, then deletes the loader.
- `memshard tenant add|rm|ls` starts each tenant from the current Point on its own network with `Egress::Nothing`, mints a bearer token, and health-checks the guest before the tenant is marked ready.
- `memshard tenant ingest` appends private JSONL documents to that tenant only.
- `memshard tenant fork <src> <dst>` starts `dst` from the current Point, copies `src` private docs with count and checksum verification, mints a new token for `dst`, and leaves `src` untouched.
- `memshard query` and `memshard serve` send queries into the tenant VM. The guest server stays bound to `127.0.0.1`. `serve` requires `Authorization: Bearer <token>` unless `--no-auth` is set for a bench or local demo. On start, the router recovers a stale hold left by a crashed refresh.
- `memshard status` prints tenants, the current Point, and worker memory from the virtax API.
- `memshard bench` reprints the headline numbers with a **fair** cold baseline: a fresh VM that loads a **prebuilt** index from disk into RAM. The from-scratch number is still printed and labelled.
- `memshard bench --sweep 2,4,8,12,16` measures host RAM at each tenant count in one warm session and writes JSON plus CSV. Each point records worker `memory_in_use`, the baseline from before the loaded VM, net = host − baseline, ratio = net / one loaded VM, and nominal promised memory (`tenants × memory-gib`). Host `/proc/meminfo` is omitted because bench samples worker memory through the virtax API. If virtax refuses capacity, the sweep records the max tenants reached and the refusal reason, writes the rows collected so far, and exits 0.
- `memshard down` lists, then deletes, only the resources this run created, including a kept previous generation.
- `memshard refresh` builds a new generation Point, starts replacement tenants one at a time, copies each tenant's private docs, switches that tenant's route, then removes the old fork. Old tenants keep answering until their own route moves. `--keep-previous` (default on) retains at most one previous Point. `--canary <tenant>` moves that tenant first, probes it, and rolls the canary back if errors appear or p99 regresses past `--canary-max-p99-ratio`. `--canary` can be combined with `--under-load`.
- `memshard upgrade --guest-bin <path>` builds a new Point from the current corpus with that guest binary and rolls tenants the same way as refresh, including `--under-load`.
- `memshard rollback` re-forks every tenant from the previous Point, rebases private docs written after the refresh, and prints timings.
- `memshard diag mem <tenant>` records guest `/proc/meminfo`, serve RSS/Pss/Private_Dirty, slab, and page tables so a later host-side per-VM RSS sample can be correlated.
- `memshard serve --idle-secs 120` hibernates idle tenant VMs with the virtax SDK and wakes them on the next query. After wake, guest wall-clock time can jump forward by the sleep duration; monotonic timers used by health checks and query timeouts do not have to jump with it.

## How MemShard uses virtax

Each primitive below is load-bearing. Removing it either duplicates RAM, drops isolation, or makes tenant start pay the cold-load cost again.

| Primitive | Why it is required |
| --- | --- |
| OCI machine + fs write + exec | The loader is a normal Debian guest. The control plane copies `memshard-guest` in and runs generate / index / serve. Debian `CMD ["bash"]` is replaced with `/bin/sleep infinity` so the VM stays up. |
| Point capture | The Point is memory plus disks at one instant, after the index is already in RAM and the query server is healthy. |
| `create_from_point` | A tenant starts from that Point. The guest continues with the warm reader. Fork start on the live runs was under 1 s. |
| Point boot disk copy | `create_from_point` needs a boot disk. MemShard copies the Point disk with this run's labels instead of an unlabeled helper copy. |
| One network per tenant | virtax isolates networks. Same-network peers can still reach each other by design, so tenants do not share a network. |
| `Egress::Nothing` | The tenant cannot open the public internet. Isolation probes check that. |
| Point outliving its source | The loader is deleted after capture. Tenants keep starting from the Point. Refresh later relies on the same property. |
| Labels `memshard.run=<run-id>` and name prefix `ms-<run-id>-` | Every mutation is refused unless both match. Cleanup deletes only this run. |

### Why a Firecracker snapshot alone is not enough

A Firecracker snapshot can restore one VM's memory and disk. MemShard needs more than restore:

- N tenants must **share** the restored pages copy-on-write while they run at the same time. A snapshot file on disk does not give you that sharing by itself.
- Each tenant still needs its own machine identity, disk, and network. MemShard uses virtax Points and per-tenant networks for that.
- The control plane has to capture, fork, health-check, query, ingest, and clean up through one API, with ownership labels on every object.

### Why a shared process alone is not enough

One process can share an in-RAM corpus cheaply. It does not give each tenant a VM boundary, a private network, or `Egress::Nothing`. A tenant escape or a bind on `0.0.0.0` would sit on the same host process as every other tenant. MemShard keeps the shared pages **and** a machine per tenant.

## Architecture

```mermaid
flowchart LR
  subgraph host [virtax worker]
    Point["Point: warm RAM corpus"]
    T1["Tenant A VM\nown network\nEgress Nothing\nprivate docs + token"]
    T2["Tenant B VM\nown network\nEgress Nothing\nprivate docs + token"]
    Point -. copy-on-write .-> T1
    Point -. copy-on-write .-> T2
  end
  CLI["memshard CLI / HTTP router"] -->|exec query on localhost in guest| T1
  CLI -->|exec query on localhost in guest| T2
  Loader["Loader VM"] -->|capture Point, then delete loader| Point
```

The guest query server binds `127.0.0.1:18080`. The router and `memshard query` reach it with virtax exec, so the tenant network does not expose the search port. Each tenant keeps the shared corpus read-only and adds a disk-backed private Tantivy index plus an append-only JSONL file. Queries search the shared corpus and that tenant's private docs, merge by score, and tag each hit as `base` or `private`.

## Headline result: `ba215fc`, 2.5 GiB corpus, 16 MiB private docs per tenant

Live validation of `ba215fc` on 1 Jan 2027, virtax 0.1.30, single node, nested virtualization, 8 vCPU / 32 GiB. Audit: **SAFE**. Unit tests: **115**. Command: `memshard bench --tenants 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60` with 16 MiB private docs per tenant. Verdict: **PASS**.

| Item | Value |
| --- | --- |
| Host RAM vs one loaded VM | **1.099x** gated / 0.904x settled |
| Fair cold (prebuilt index from disk into RAM) | 49,815 ms |
| From-scratch cold (generate + index + first query; not a fair comparison) | 398,254 ms |
| Fork start max | 815 ms |
| First query max | 232 ms |
| Queries | 27,168 in 60 s, 0 errors |
| Latency | p50 12.21–12.30 ms, p99 18.67–19.33 ms |
| Dirty-page delta max | 1,524 KiB |
| Isolation | PASS. Other tenant and internet blocked. |
| Secret-term isolation | PASS |
| Token isolation | PASS |
| Private ingest | 4.47 MB/s |

Host RAM ratios use worker `memory_in_use`. The gate uses the higher of the pre-run and settled ratios.

### Private data cost

This is a known limitation. On the 2.5 GiB / 4 GiB run, host `memory_in_use` rose about **193.6 MiB per tenant** for **16 MiB** of private docs (**12.1x**). On a 0.5 GiB dataset with 2 GiB VMs, 32 MiB of private docs cost about **117.4 MiB per tenant** (**3.67x**). The guest serve process itself grew by about the private data size. The extra host memory sits outside that serve process and is not yet explained. It is still far below a dedicated 4 GiB VM per tenant.

### Refresh under load with private docs

`ba215fc` refresh under load with private docs: **3/3 runs PASS**. One run: **1,147** queries ok / **0** failed, **1,147** writes acked / **0** lost / **1,147** landed, doc-id checksums match, zero 503. Logical tenant names and tokens were preserved.

## Earlier validated results (`fcb73c4`)

These runs predate private docs. They remain the reference for the shared-corpus path.

### 2.5 GiB shared-corpus bench, 6 tenants, 4 GiB VMs, 60 s

Command: `memshard bench --tenants 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60`. Verdict: **PASS**.

| Item | Value |
| --- | --- |
| Loaded index RSS | 2,165,316 KiB |
| One loaded VM host delta | 4,619,104,256 B |
| Host RAM vs one VM | **1.162x** gated / 1.000x settled |
| Fair cold | 48,853 ms |
| From-scratch cold | 392,029 ms |
| Fork start max | 686 ms |
| First query max | 154 ms |
| Queries | 29,905 in 60 s, 0 errors |
| Latency | p50 11.33–11.41 ms, p99 17.89–18.65 ms |
| Dirty pages | first-query max 844 KiB; dirty delta max 1,672 KiB |
| Isolation | PASS |

### Refresh under load

`refresh --dataset-gib 0.5 --drain-secs 3`, 2 tenants, 4 concurrent HTTP workers through `memshard serve`: **14,119 / 14,119 HTTP 200**, 0 errors, over 77.45 s covering the full 73,536 ms refresh. New gen-2 forks started in 360 ms and 415 ms. Router latency p50 20.87 ms, p99 45.40 ms. Logical tenant names were preserved.

### Hibernate / wake (`serve --idle-secs 15`)

Worker `memory_in_use` fell from 6,402,830,336 B to 2,670,280,704 B, about 3.48 GiB reclaimed. Wake-on-query took 427 ms versus 26 ms for a warm query. Selective wake was verified.

### 0.5 GiB product bench, 6 tenants, 2 GiB VMs, 30 s

| Item | Value |
| --- | --- |
| Fair cold | 12,191 ms |
| From-scratch cold | 58,316 ms |
| Fork start max | 463 ms |
| First query max | 74 ms |
| Queries | 45,952 queries, 0 errors, p50 ~3.6 ms, p99 ~6.7–7.1 ms |
| Dirty-page delta | first-query max 36 KiB; post-load max 888 KiB |
| Host RAM vs one VM | **1.569x** pre-run baseline / 1.454x settled |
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

Earlier kill-test harness, run id `6b375e6f-1a3caa62`, single-node virtax 0.1.30. Dataset 2.5 GiB, 4 GiB VMs, 6 forks.

| Item | Value |
| --- | --- |
| Loaded index RSS | 2.09 GiB |
| Host RAM vs one VM | **1.035x** pre-run baseline / 0.901x settled, under 60 s concurrent load |
| Dirty-page delta | max 828 KiB per fork; first query 0 |
| Queries | 30,274 queries, 0 errors, p50 ~11.4 ms, p99 ~16.5 ms |
| Fork start | max 754 ms |
| First query | 105 ms |
| Cold first query | 406 s, **not a fair comparison**: that cold path included dataset generation and index build |
| Isolation | PASS. One network per tenant. |

Caveats for all of the above: one node, nested virtualization. The 2.5 GiB product benches used six tenants.

## Quickstart on a single-node virtax cluster

Run every command from the repository root. The guest binary resolves to `target/release/memshard-guest` (then `target/debug/memshard-guest`). From another directory, pass `--guest-bin` or set `MEMSHARD_GUEST_BIN`.

Prerequisites:

- Rust 1.100 or later (`rust-toolchain.toml` pins 1.101.0)
- A virtax cluster that can pull `docker.io/library/debian:bookworm-slim`
- Credentials: `VIRTAX_API` plus `VIRTAX_API_KEY`, or a `vx login` session
- Worker free memory for the current phase plus a 2 GiB host reserve

`Api::from_str` in the virtax SDK accepts exactly two forms:

- The cluster's own API: a DNS name or a host address, **without a port**. The control API on port **7400** is implied.
- The outside TLS endpoint: `https://` and a DNS name, without a port or a path, for example `VIRTAX_API=https://api.example.com`. `https://` plus a raw host address is rejected.

`connect.rs` then uses `VIRTAX_API_KEY` if it is set. If the key is unset, it uses a `vx login` session from `~/.config/virtax/session.json` (or `$XDG_CONFIG_HOME/virtax/session.json`) when that session is for the same API. Never print `VIRTAX_API_KEY` or a session token. Dry-run creates nothing and does not open a virtax client.

The default 2.5 GiB bench takes more than 10 minutes: from-scratch index build was about 6.5 minutes, and fair cold was about 50 s. With 4 GiB VMs it needs about 29 GiB free worker memory (6 tenants + the Point + a cold VM). For a quick try, use `--dataset-gib 0.5 --memory-gib 2`. Cold starts wait up to `--cold-health-secs` (default 300). Warm forks and wakes wait up to `--warm-health-secs` (default 15). On boxd, run long commands in `tmux` or `nohup`: idle exec sessions drop.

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

3. Set the API. Read the key without echoing it:

```bash
export VIRTAX_API=cluster.example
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

5. Add a tenant. The command prints an access token once; store it as `TENANT_TOKEN`:

```bash
./target/release/memshard tenant add acme
# prints the token once; store it now
```

6. Ingest private docs for that tenant:

```bash
./target/release/memshard tenant ingest acme docs.jsonl
```

7. Query it. `alpha` is in the synthetic vocabulary:

```bash
./target/release/memshard query acme alpha
```

8. Serve HTTP, then curl from another shell with the tenant token:

```bash
./target/release/memshard serve --listen 127.0.0.1:8080
curl -H "Authorization: Bearer TENANT_TOKEN" 'http://127.0.0.1:8080/t/acme/query?q=alpha'
curl -H "Authorization: Bearer TENANT_TOKEN" -X POST --data-binary @docs.jsonl 'http://127.0.0.1:8080/t/acme/docs'
```

9. Status:

```bash
./target/release/memshard status
```

10. Remove everything this run created:

```bash
./target/release/memshard down
```

`scripts/memshard.sh` builds the binaries and runs dry-run unless you pass `live` and credentials are already present. It does not install virtax, Docker, or a cluster.

The router requires `Authorization: Bearer <token>` on that tenant's query, ingest, and health routes, and on `GET /tenants`. Unknown tenants return 401 when auth is on. Tenant health does not wake a hibernated VM. State stores only a SHA-256 hash of the token. `--no-auth` exists only for bench or a local demo.

### Reproduce the results

These are separate from the try-it path. Use the 2.5 GiB size for the headline bench.

```bash
./target/release/memshard bench --tenants 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60 --private-docs-mib 16
./target/release/memshard refresh --dataset-gib 2.5 --under-load --load-secs 20
./target/release/memshard down
```

`--private-docs-mib` is off by default. `--under-load` starts a local router with `--no-auth` for the measurement window. `--ingest-trim` is on by default: after each private ingest commit the guest syncs, drops private-file cache, and fstrims the private data mount when that is supported. Pass `--ingest-trim false` or `--no-ingest-trim` to compare without the extra trim.

Quick shared-corpus bench:

```bash
./target/release/memshard bench --tenants 6 --dataset-gib 0.5 --memory-gib 2 --load-secs 30
```

Scale sweep, including larger tenant counts with a short load per point:

```bash
./target/release/memshard bench --sweep 2,4,8,12,16 --dataset-gib 0.5 --memory-gib 1 --load-secs 10
```

Upgrade, rollback, canary, fork, and guest memory diagnosis:

```bash
./target/release/memshard upgrade --guest-bin target/release/memshard-guest --under-load --load-secs 20
./target/release/memshard rollback
./target/release/memshard refresh --dataset-gib 0.5 --canary t0 --canary-secs 20
./target/release/memshard refresh --dataset-gib 0.5 --under-load --canary t0 --load-secs 20
./target/release/memshard tenant fork acme acme2
./target/release/memshard diag mem acme --step after-ingest
```

### virtax on boxd.sh (copy-paste install that worked live)

This installs a throwaway single-node cluster. MemShard never runs the installer and never edits `cluster.toml`. virtax **0.1.30** was used. Official one-server guide: [https://docs.virtax.dev/setup/install/one-server](https://docs.virtax.dev/setup/install/one-server). The machine user below is the default login on that image.

On your computer:

```bash
boxd new memshard-vx --vcpu 8 --memory 32G --delete-after 2h
```

Inside the machine:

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

`virtax-install` must SSH to the machine user at the eth0 address with passwordless sudo. Put that address in `cluster.toml` in place of the example host, and set `outside = "eth0"`:

```bash
IP=$(ip -4 -br addr show eth0 | awk '{print $3}' | cut -d/ -f1)
USER=$(whoami)
sed -i "s/ubuntu@192.0.2.10/${USER}@${IP}/g; s/192.0.2.10/${IP}/g; s/outside = \".*\"/outside = \"eth0\"/" cluster.toml
./virtax-install up cluster.toml --dry-run
./virtax-install up cluster.toml
export VIRTAX_API="$IP"
export VIRTAX_API_KEY="$(cat .virtax-state/api-key)"
```

The API key file is `.virtax-state/api-key`. The `export` above reads it without printing it. Do not `echo` `$VIRTAX_API_KEY`.

## Refresh and private ingest

`memshard refresh`, `upgrade`, and `rollback` set the tenant hold under the hold-dir lock, wait for in-flight direct writes to finish, then export each tenant's private docs from the old fork, ingest them into the new fork, and check count plus checksum before the route switches. If verification fails, the switch aborts and keeps the old fork. During that tenant's switch window the router holds ingest requests for up to 30 s, queries keep going to the old fork, and held writes are replayed onto the new fork after the switch. The hold flag is cleared before a final replay pass. Each held write is its own file; the router removes that file after it sees completion. If refresh crashes, the hold can stay set; router start and the next refresh, upgrade, or rollback replay those held writes onto the current tenant machine and clear the hold. `refresh --under-load` and `upgrade --under-load` fail unless acked writes equal the increase in private doc counts, the expected doc-id checksum matches the landed docs, and no request returns 503.

`--canary-fail-inject` makes the new-generation canary guest return query errors so the auto-abort path can be demonstrated. `--keep-previous false` drops the previous Point after a successful refresh or upgrade. `down` still removes every kept Point and disk.

Private ingest is chunked into 4 MiB batches. Temp ingest files live under `/var/lib/memshard`. The guest private writer uses one thread, Tantivy's minimum budget, and no merges, then drops the writer after each commit. After each commit the guest also runs the ingest-trim steps when `--ingest-trim` is on: `sync`, `posix_fadvise` DONTNEED on the private files, `drop_caches` only if the guest serve process is root, and `fstrim` on the private data mount if the guest supports it. The serve process sets glibc to return free heap after an ingest batch commit, not after every query. `--private-docs-mib` reports host `memory_in_use` before ingest and after a short settle, plus host delta / private bytes, and prints guest serve RSS, helper RSS, page cache, and `/tmp` usage at each ingest step.

## Safety

- Credentials go only to the configured virtax API and are never logged.
- Dry-run never constructs a live client.
- MemShard never edits cluster config, never runs the installer, and never touches machines it did not create.
- Every create, grow, stop, and delete carries the run id. Deletes require both the `memshard.run` label and the `ms-<run-id>-` name prefix.
- A cleanup guard runs on error and on SIGINT/SIGTERM. `memshard down` lists first, then deletes that run.
- `memshard down --list-only` prints owned resources and deletes nothing.

## Limitations

- Single-node measurements only, including the nested boxd runs above.
- Private-doc host memory is a known limitation: about 193.6 MiB host rise per tenant for 16 MiB private docs on the 2.5 GiB / 4 GiB run, and about 117.4 MiB per tenant for 32 MiB private docs on the 0.5 GiB / 2 GiB run. The guest serve process grew by about the data size. The extra host memory is outside that process and is not yet explained. It remains far below a dedicated 4 GiB VM per tenant.
- The guest query port stays on localhost; remote clients go through `memshard serve` or `memshard query`.
- Tenant names are `[a-z0-9-]`, 1 to 24 characters.
- Same-network peers are reachable. Isolation depends on one network per tenant.
- `memshard bench` needs at least two tenants so the cross-tenant probe has a target.
- Fair cold still pays VM boot plus loading the prebuilt index into RAM. It does not include dataset generation.
- Refresh, upgrade, rollback, and canary need room for the old tenants plus one extra VM (loader, then one replacement). They do not start every new tenant before removing the old ones.
- Rollback needs a previous generation kept by `--keep-previous`. At most one previous Point is retained.
- After hibernate, do not trust guest wall-clock time. MemShard health and query paths wait on monotonic timeouts.
- Eight tenants at 4 GiB each did not fit on this worker. virtax's default 1x nominal overcommit caps the 31.4 GiB worker at 6×4 GiB + 4 GiB point = 28 GiB committed, even though physical RAM still had more than 24 GiB free. That is a scheduler admission limit, not memory pressure. The cap is the `overcommit` setting in `cluster.toml`. MemShard did not change it. The 0.5 GiB `fcb73c4` run did reach 8 tenants, at 1.40x host RAM versus one VM.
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
