# MemShard

One warm search corpus in RAM, forked copy-on-write into an isolated VM per tenant.

![MemShard scale on one 32 GiB virtax node](docs/results/scale-chart.png)

**69 tenants on one 32 GiB node; 64 tenants promised 64 GiB but used ~6 GiB of host RAM** (`45af65f`). That 69-tenant run raised virtax overcommit and added a 40 GiB put-away file in the test cluster config only. With virtax defaults, the same 0.5 GiB / 1 GiB shape reached **30 tenants at ~4.8 GiB host used**, then virtax refused the 31st tenant because of the 1x memory promise (`45af65f`).

MemShard is a CLI and daemon. The control plane builds one Tantivy generation, captures a virtax Point, and starts each tenant from that Point on its own network with `Egress::Nothing`. Each tenant keeps private docs and a bearer token. The shared corpus can be refreshed, upgraded, or rolled back under load.

## Headline bench (`45af65f`)

Live validation of `45af65f` on virtax 0.1.30, single node, nested in a cloud VM, 8 vCPU / 32 GiB. Audit: **SAFE**. Command: `memshard bench --tenants 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60 --private-docs-mib 16`. Verdict: **PASS**.

| Item | Value (`45af65f`) |
| --- | --- |
| Host RAM vs one loaded VM | **1.119x** gated / 1.029x settled |
| Fair cold (prebuilt index from disk into RAM) | 44,660 ms |
| From-scratch cold (generate + index + first query; not a fair comparison) | 341,955 ms |
| Fork start max | 743 ms |
| First query max | 117 ms |
| Queries | 31,225 in 60 s, 0 errors |
| Latency | p50 11.0–11.1 ms, p99 16.4–16.7 ms |
| Dirty-page delta max | 892 KiB |
| Isolation, secret-term, token isolation | PASS |

Host RAM ratios use worker `memory_in_use`. The gate uses the higher of the pre-run and settled ratios. This headline run used ingest-trim, which was then the default; trim is now off. See Limitations.

## Scale on one 32 GiB node (`45af65f`)

0.5 GiB dataset, 1 GiB VMs, 8 vCPU / 32 GiB, virtax 0.1.30, 0 errors at every recorded point. Host used is `MemTotal - MemAvailable`. Data: [`docs/results/`](docs/results/). Latency chart: [`docs/results/latency-chart.png`](docs/results/latency-chart.png).

Default config, 1x memory promise:

| Tenants | Host used | p50 | p99 |
| --- | --- | --- | --- |
| 2 | 4,255,911,936 B | 3.201 ms | 7.791 ms |
| 4 | 4,295,841,792 B | 3.223 ms | 4.542 ms |
| 8 | 4,413,257,728 B | 3.866 ms | 15.581 ms |
| 12 | 4,542,660,608 B | 5.023 ms | 48.240 ms |
| 16 | 4,678,510,592 B | 7.417 ms | 68.771 ms |
| 20 | 4,808,226,816 B | 9.607 ms | 70.611 ms |
| 24 | 4,944,310,272 B | 11.634 ms | 87.603 ms |
| 28 | 5,078,886,400 B | 14.345 ms | 99.456 ms |
| 30 | 5,163,816,960 B | 14.911 ms | 109.723 ms |

Capacity stop: virtax refused the 31st tenant.

Overcommit 8.0 plus a 40 GiB put-away file, test machine only:

| Tenants | Host used | p50 | p99 |
| --- | --- | --- | --- |
| 16 | 4,603,047,936 B | 7.324 ms | 61.569 ms |
| 32 | 5,180,878,848 B | 17.526 ms | 105.386 ms |
| 48 | 5,786,132,480 B | 28.781 ms | 158.480 ms |
| 64 | 6,384,908,288 B | 39.305 ms | 224.006 ms |

Reached 69 tenants; the 70th was refused (69 GiB promised = 29.4 GiB + 40 GiB put-away). At 64 tenants: 64 GiB promised vs ~5.95 GiB host RAM used. Host used grows ~30 MiB per added tenant. Latency rises with tenant count because all tenants are loaded concurrently on 8 vCPUs.

## Safe live updates

All of these keep a built-in PASS check and finished with zero lost writes.

| Path | Result |
| --- | --- |
| Refresh under load | `ba215fc`: 3/3 runs PASS, e.g. 1,147/1,147 writes acked and landed |
| Canary refresh under load | `45af65f`: 1,266 writes acked/landed, 0 lost, 0 HTTP 503 |
| Canary auto-abort with injected failure | `1bc80ca`: canary moved back, other tenants untouched, no lost writes |
| Guest-binary upgrade under load | `1bc80ca`: 1,865 queries and writes, 0 lost, 0 HTTP 503 |
| Rollback under load | `1bc80ca`: 2,722 ms |
| Tenant fork | `1bc80ca`: ready in 589 ms, private docs verified, new token |
| Stale-hold recovery | `1bc80ca`: after a killed refresh, held writes replayed and the hold cleared |

`refresh --under-load` and `upgrade --under-load` fail unless acked writes equal the private-doc count increase, the doc-id checksum matches, and no request returns 503. `--canary <tenant>` can be combined with `--under-load`.

## Private data and tokens

Each tenant appends private JSONL into a disk-backed overlay. Queries merge the shared corpus with that tenant's private docs. `tenant add` prints a bearer token once. State stores only a SHA-256 hash. The router requires `Authorization: Bearer <token>` on that tenant's query, ingest, and health routes, and on `GET /tenants`. A missing token returns 401. A token for the wrong tenant returns 403. `--no-auth` exists only for bench or a local demo.

## What MemShard does

- `memshard index build` loads a dataset, builds a Tantivy RAM index, captures a Point, copies the Point boot disk for a later fair cold baseline, then deletes the loader.
- `memshard tenant add|rm|ls|ingest|fork` manages tenant VMs. Fork copies private docs with count and checksum verification and mints a new token.
- `memshard query` and `memshard serve` send queries into the tenant VM. The guest server stays bound to `127.0.0.1`. On start, the router recovers a stale hold left by a crashed refresh.
- `memshard bench` reports the fair cold baseline. `bench --sweep` writes JSON plus CSV and stops cleanly if virtax refuses capacity.
- `memshard refresh`, `upgrade --guest-bin`, and `rollback` move tenants onto a new or previous Point. `--keep-previous` (default on) retains at most one previous Point.
- `memshard diag mem <tenant>` records guest memory maps.
- `memshard serve --idle-secs 120` hibernates idle tenant VMs and wakes them on the next query.
- `memshard down` lists, then deletes, only the resources this run created.

## How MemShard uses virtax

| Primitive | Why it is required |
| --- | --- |
| OCI machine + fs write + exec | The loader is a Debian guest. The control plane copies `memshard-guest` in and runs generate / index / serve. |
| Point capture | The Point is memory plus disks after the index is already in RAM. |
| `create_from_point` | A tenant starts from that Point with the warm reader. |
| One network per tenant | virtax isolates networks. Tenants do not share a network. |
| `Egress::Nothing` | The tenant cannot open the public internet. |
| Labels `memshard.run=<run-id>` and name prefix `ms-<run-id>-` | Every mutation is refused unless both match. |

```mermaid
flowchart LR
  subgraph host [virtax worker]
    Point["Point: warm RAM corpus"]
    T1["Tenant A VM"]
    T2["Tenant B VM"]
    Point -. copy-on-write .-> T1
    Point -. copy-on-write .-> T2
  end
  CLI["memshard CLI / HTTP router"] -->|exec on localhost in guest| T1
  CLI -->|exec on localhost in guest| T2
```

## Build

The control plane (`memshard`) can be built on the host. The guest binary is copied into `docker.io/library/debian:bookworm-slim` (glibc 2.36). A normal `cargo build --release -p memshard-guest` on Ubuntu 24.04 / glibc 2.39 needs `GLIBC_2.39` (`pidfd_spawnp`, `pidfd_getpid`). That binary prints `weak version GLIBC_2.39 not found` in the guest image. Build the guest against glibc <= 2.34, or as a musl static binary. Both of these were verified: the resulting `memshard-guest` ran `--help`, `generate`, and `smaps` inside `debian:bookworm-slim`.

Host control plane, any recent Linux:

```bash
cargo build --release -p memshard
```

Guest, musl static (verified on this tree):

```bash
sudo apt-get install -y musl-tools
rustup target add x86_64-unknown-linux-musl
cargo build --release -p memshard-guest --target x86_64-unknown-linux-musl
cp target/x86_64-unknown-linux-musl/release/memshard-guest target/release/memshard-guest
```

Guest, Ubuntu 20.04 container, glibc 2.31 (verified; max symbol `GLIBC_2.30`):

```bash
docker run --rm -v "$PWD:/src" -w /src ubuntu:20.04 bash -lc '
  apt-get update && apt-get install -y curl ca-certificates build-essential pkg-config
  curl --proto "=https" --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain 1.101.0
  . "$HOME/.cargo/env"
  cargo build --release -p memshard-guest
'
```

`memshard` looks for `target/release/memshard-guest`. After a musl build, copy that binary into place or pass `--guest-bin`.

## Quickstart on a single-node virtax cluster

Run every command from the repository root.

Prerequisites:

- Rust 1.100 or later (`rust-toolchain.toml` pins 1.101.0)
- A guest binary built as in **Build**
- A virtax cluster that can pull `docker.io/library/debian:bookworm-slim`
- Credentials: `VIRTAX_API` plus `VIRTAX_API_KEY`, or a `vx login` session
- Worker free memory for the current phase plus a 2 GiB host reserve

`Api::from_str` in the virtax SDK accepts exactly two forms:

- The cluster's own API: a DNS name or a host address, **without a port**. The control API on port **7400** is implied.
- The outside TLS endpoint: `https://` and a DNS name, without a port or a path, for example `VIRTAX_API=https://api.example.com`. `https://` plus a raw host address is rejected.

`connect.rs` then uses `VIRTAX_API_KEY` if it is set. If the key is unset, it uses a `vx login` session from `~/.config/virtax/session.json` (or `$XDG_CONFIG_HOME/virtax/session.json`) when that session is for the same API. Never print `VIRTAX_API_KEY` or a session token. Dry-run creates nothing and does not open a virtax client.

The default 2.5 GiB bench takes more than 10 minutes. With 4 GiB VMs it needs about 29 GiB free worker memory. For a quick try, use `--dataset-gib 0.5 --memory-gib 2`. Cold starts wait up to `--cold-health-secs` (default 300). Warm forks and wakes wait up to `--warm-health-secs` (default 15). On a nested cloud VM, run long commands in `tmux` or `nohup`.

Query terms come from the synthetic vocabulary: `alpha`, `bravo`, `tenant`, `memory`, `search`, `invoice`, `region`, and the rest of the generator word list.

### Try it

1. Build the control plane and a guest binary that the bookworm image can load (see **Build**).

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

4. Build a generation:

```bash
./target/release/memshard index build --dataset-gib 0.5 --memory-gib 2
```

5. Add a tenant. The command prints an access token once; store it as `TENANT_TOKEN`:

```bash
./target/release/memshard tenant add acme
```

6. Ingest private docs:

```bash
./target/release/memshard tenant ingest acme docs.jsonl
```

7. Query:

```bash
./target/release/memshard query acme alpha
```

8. Serve HTTP, then curl with the tenant token:

```bash
./target/release/memshard serve --listen 127.0.0.1:8080
curl -H "Authorization: Bearer TENANT_TOKEN" 'http://127.0.0.1:8080/t/acme/query?q=alpha'
curl -H "Authorization: Bearer TENANT_TOKEN" -X POST --data-binary @docs.jsonl 'http://127.0.0.1:8080/t/acme/docs'
```

9. Status, then remove everything this run created:

```bash
./target/release/memshard status
./target/release/memshard down
```

`scripts/memshard.sh` builds the binaries on the host and runs dry-run unless you pass `live` and credentials are already present. On a glibc 2.39 host, replace the guest binary with a musl or glibc <= 2.34 build before a live run.

### Reproduce the results

```bash
./target/release/memshard bench --tenants 6 --dataset-gib 2.5 --memory-gib 4 --load-secs 60 --private-docs-mib 16
./target/release/memshard refresh --dataset-gib 2.5 --under-load --load-secs 20
./target/release/memshard bench --sweep 2,4,8,12,16,20,24,28,30 --dataset-gib 0.5 --memory-gib 1 --load-secs 20
./target/release/memshard refresh --dataset-gib 0.5 --under-load --canary t0 --load-secs 20
./target/release/memshard down
```

`--private-docs-mib` is off by default. `--under-load` starts a local router with `--no-auth` for the measurement window. `--ingest-trim` is off by default; pass `--ingest-trim` to opt in.

### virtax on a nested cloud VM

This installs a throwaway single-node cluster. MemShard never runs the installer and never edits `cluster.toml`. virtax **0.1.30** was used. Official one-server guide: [https://docs.virtax.dev/setup/install/one-server](https://docs.virtax.dev/setup/install/one-server).

Create an 8 vCPU / 32 GiB machine, then inside it:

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

`memshard refresh`, `upgrade`, and `rollback` set the tenant hold, wait for in-flight direct writes, export each tenant's private docs, ingest them into the new fork, and check count plus checksum before the route switches. If verification fails, the switch aborts and keeps the old fork. During that tenant's switch window the router holds ingest requests for up to 30 s. Held writes are replayed onto the new fork after the switch. If refresh crashes, router start and the next refresh, upgrade, or rollback replay those held writes and clear the hold.

`--canary-fail-inject` makes the new-generation canary guest return query errors so auto-abort can be demonstrated. `--keep-previous false` drops the previous Point after a successful refresh or upgrade.

Private ingest is chunked into 4 MiB batches. The guest private writer uses one thread, Tantivy's minimum budget, and no merges, then drops the writer after each commit. The serve process returns free heap after an ingest batch commit, not after every query. `--ingest-trim` additionally syncs, drops private-file cache, and fstrims the private data mount; it is off unless requested.

## Safety

- Credentials go only to the configured virtax API and are never logged.
- Dry-run never constructs a live client.
- MemShard never edits cluster config, never runs the installer, and never touches machines it did not create.
- Every create, grow, stop, and delete carries the run id. Deletes require both the `memshard.run` label and the `ms-<run-id>-` name prefix.
- A cleanup guard runs on error and on SIGINT/SIGTERM. `memshard down` lists first, then deletes that run.

## Limitations

- Single-node measurements only, nested in a cloud VM.
- Private ingest host cost is about **145–170 MB per tenant for 16 MiB** (`1bc80ca`, trim off) and **149.5 MB per tenant** at 0.5 GiB (`45af65f`, trim off). Inside the guest the extra memory is about the data size. On the host the growth is virtax-vmm copy-on-write pages the VMM keeps, because virtax has no balloon or free-page reporting, plus about 50 MB of storage layer cache. That is still far below a dedicated VM. Ingest-trim shrinks guest page cache and, on the live comparison, raised host memory: **197.6 MB vs 149.5 MB per tenant** at 0.5 GiB, and **404 MB per tenant** on the 2.5 GiB headline (`45af65f`, trim on). Trim is therefore off by default.
- Latency grows with concurrent tenants on 8 vCPUs.
- Hibernate / wake (`fcb73c4`, `serve --idle-secs 15`): worker `memory_in_use` fell from 6,402,830,336 B to 2,670,280,704 B. Wake-on-query took 427 ms versus 26 ms for a warm query.
- The guest query port stays on localhost; remote clients go through `memshard serve` or `memshard query`.
- Tenant names are `[a-z0-9-]`, 1 to 24 characters.
- Same-network peers are reachable. Isolation depends on one network per tenant.
- virtax default 1x overcommit caps tenant count by promised memory, even when physical RAM still has room. The 69-tenant result used a raised overcommit and a put-away file on the test machine only.
- After hibernate, do not trust guest wall-clock time. Health and query paths wait on monotonic timeouts.
- This tree's unit tests do not replace a live cluster run of `memshard bench`.

## License

MIT. See [LICENSE](LICENSE).

## Kill-test harness

```bash
cargo build --release -p memshard-guest -p memshard-killtest
./target/release/memshard-killtest dry-run --forks 6 --dataset-gib 2.5 --memory-gib 4
```

See [RUNBOOK.md](RUNBOOK.md) and [AUDIT.md](AUDIT.md). Charts and sweep files from `45af65f` are in [`docs/results/`](docs/results/).
