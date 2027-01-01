# Runbook: MemShard kill-test on a single-node virtax cluster

This is the operator procedure. Do not edit `cluster.toml`. Do not run `virtax-install` from this harness. Do not stop or delete machines this harness did not create.

Hard stop: **3 hours**. If the run is still going at 3 hours, interrupt it and clean up.

The recommended target is one 32 GiB single-node virtax cluster, including a virtax install inside a boxd.sh machine with nested KVM.

## 1. Prerequisites

1. You can reach the virtax API.
2. You have either:
   - `VIRTAX_API` and `VIRTAX_API_KEY`, or
   - a current `vx login` session.
3. Rust 1.100+ is installed (`rustc --version`).
4. The cluster can pull `docker.io/library/debian:bookworm-slim`.
5. The worker has enough **free** memory for the largest sequential phase plus a 2 GiB host reserve. The harness refuses to start if free worker memory is below that number. Defaults for a 32 GiB node:
   - `--dataset-gib 2.5 --memory-gib 4 --forks 6 --load-secs 60`
   - Phase peaks: loader 4 GiB; loader+cold 8 GiB; 6 forks 24 GiB; forks plus isolation extras 27 GiB.
   - Expected peak printed by the harness: **27 GiB allocated + 2 GiB reserve = 29 GiB**.
   - Cold load is deleted before forks. The loader is deleted after the point is captured. Isolation extras start only after the concurrent load measurement.
   - After those deletes, worker `memory_in_use` can stay stale-high across several polls because workers report memory about every 10 s. The harness polls `cluster.nodes()` every 2 s for up to 120 s, logs every sample, and waits until `memory_in_use` stays unchanged for 25 s (`--settle-window-secs`). The nodes API exposes no heartbeat timestamp; a change in other worker-reported fields is logged as a fresh report. Only then does it apply the forks capacity gate. If the cap expires first, the capacity gate still runs on the last sample, and the RAM gate is INVALID.
   - Loader and cold boot disks are grown to `boot_disk_bytes` (12 GiB at the 2.5 GiB default) so the JSONL and Tantivy segments fit. Image disks otherwise stay near the image size.
6. Build `memshard-guest` on a machine whose CPU architecture matches the cluster workers. The guest binary is dynamically linked against the build host's libc.
7. You will not reuse a run id that still has leftover resources.

Check identity without printing secrets:

```bash
vx whoami
```

## 2. Build

From the repository root, on a host with the same architecture as the cluster:

```bash
cargo build --release -p memshard-guest -p memshard-killtest
ls -l target/release/memshard-guest target/release/memshard-killtest
file target/release/memshard-guest
```

Confirm `file` reports the cluster architecture and that the binary is dynamically linked.

## 3. Set credentials

```bash
export VIRTAX_API='https://YOUR-API'
export VIRTAX_API_KEY='...'              # do not echo this value
```

If you use a session instead, skip the key and confirm `vx whoami` works.

## 4. Dry-run first

This must succeed even if you unset credentials. It creates nothing.

```bash
./target/release/memshard-killtest dry-run \
  --forks 6 \
  --dataset-gib 2.5 \
  --memory-gib 4 \
  --load-secs 60 \
  --guest-bin ./target/release/memshard-guest
```

Read the plan. Confirm fork count, dataset size, sequential phase peaks, expected peak, and the 3-hour deadline.

## 5. Real run

Recommended command for a 32 GiB single-node cluster:

```bash
./target/release/memshard-killtest run \
  --forks 6 \
  --dataset-gib 2.5 \
  --memory-gib 4 \
  --load-secs 60 \
  --guest-bin ./target/release/memshard-guest \
  --deadline-secs 10800 \
  --results-dir results
```

The process prints `run id: <id>` before it connects. Write that id down.

Before creating anything, the harness prints sequential phase peaks, worker free memory, and the expected peak. If free memory is below that peak, the run exits without creating resources.

A dataset of 2 GiB or more must show loaded serve RSS of at least 1 GiB. The report prints that RSS so the multi-GiB claim is verifiable.

## 6. Read the verdict

- Stdout ends with `VERDICT: PASS` or `VERDICT: FAIL` and a table.
- Files: `results/<run-id>.json` and `results/<run-id>.md`.
- Exit `0` = PASS, `2` = FAIL, `1` = error, `130` = interrupted.

Interpret:

1. **Loaded index RSS.** For a 2–3 GiB dataset the serve process must hold at least 1 GiB RSS after the index is copied into a RAM directory and warmed.
2. **Dirty pages.** The baseline is taken after `/health` succeeds and before any query. The gate is the Private_Dirty **delta** (post-query minus that baseline) as a fraction of loaded index RSS. Default limit 15%. First-query dirtying is reported separately. Absolute Private_Dirty is printed as info: heap pages dirtied before the point stay Private_Dirty inside the guest even when the host shares them copy-on-write. The dirty and RAM gates are INVALID if any tenant has zero successful queries or the error rate is over 1%.
3. **RAM ratio.** The report prints two ratios, both peak worker `memory_in_use` during concurrent load divided by one loaded VM: (a) peak minus the settled post-removal baseline (extra memory used by forks) and (b) peak minus the pre-run baseline (includes point retention). The gate uses the higher ratio and labels which definition gated. Limit 2.0x. INVALID if fewer than 10 valid samples, the gated host-memory delta is `<= 0`, or the post-removal baseline did not stay unchanged for the settle window. Other tenants on the same worker can skew the delta.
4. **Timings.** Fork first query should be much faster than cold load. Fork startup should be under 1s. The report also prints p50/p99 query latency under the concurrent load.
5. **Isolation.** Same-network peers may be reachable; that is a virtax fact. After per-tenant networks, peers, internet, cluster nodes, host services, and metadata must be blocked. A probe that fails to run is `Unknown` and fails the isolation check.

If the verdict is FAIL, stop. Do not keep iterating on the cluster in this kill-test window.

## 7. Cleanup verification (mandatory)

The harness tries to clean up on success, failure, Ctrl-C, and the 3-hour deadline. That is not enough by itself. **After every run, including a clean PASS, you must list leftovers.**

```bash
./target/release/memshard-killtest cleanup --run-id <run-id> --list-only
```

Then confirm with `vx` that nothing from this run remains:

```bash
vx machine list --label memshard.run=<run-id>
vx point list --label memshard.run=<run-id>
vx disk list --label memshard.run=<run-id>
vx network list --label memshard.run=<run-id>
```

If anything remains:

```bash
./target/release/memshard-killtest cleanup --run-id <run-id>
```

## 8. Hard 3-hour stop

If wall clock reaches 3 hours:

1. The harness itself times out `run_live`, drops the cleanup guard, and exits. If it does not, press Ctrl-C once, or send SIGTERM.
2. Do not press Ctrl-C a second time; that can skip cleanup.
3. Run the mandatory step 7 checks.
4. Record FAIL / incomplete.

## 9. What you should not do

- Do not edit cluster config or rerun the installer to make the test pass.
- Do not raise machine size past what the 32 GiB node can hold in the fork and isolation phases.
- Do not point the harness at a cluster you do not own.
- Do not paste API keys into tickets or the results files.
- Do not treat a finished process as proof that the cluster is clean. Step 7 is mandatory.
