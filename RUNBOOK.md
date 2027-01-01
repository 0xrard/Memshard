# Runbook: MemShard kill-test on an existing Boxd virtax cluster

This is the operator procedure. Do not edit `cluster.toml`. Do not run `virtax-install`. Do not stop or delete machines this harness did not create.

Hard stop: **3 hours**. If the run is still going at 3 hours, interrupt it and clean up.

## 1. Prerequisites

1. You can reach your existing virtax API.
2. You have either:
   - `VIRTAX_API` and `VIRTAX_API_KEY`, or
   - a current `vx login` session.
3. Rust 1.100+ is installed (`rustc --version`).
4. The cluster can pull `docker.io/library/debian:bookworm-slim`.
5. Workers have enough **free** memory for the allocated peak plus a 20% margin. The harness refuses to start if free worker memory is below that number. Safe defaults:
   - `--memory-gib 6`, `--forks 6`: loader + cold VM + 6 forks = 48 GiB, plus 3 GiB isolation extras (canary and two peers) = 51 GiB, plus 20% margin = **61.2 GiB free**.
   - `--memory-gib 6`, `--forks 8`: 6×(2+8)+3 = 63 GiB, plus 20% = **75.6 GiB free**.
   - Leave extra headroom if other tenants share the workers. The later RAM-ratio measurement is a worker-memory delta; other tenants can skew it.
6. Build `memshard-guest` on a machine whose CPU architecture matches the cluster workers. The guest binary is dynamically linked against the build host's libc, so an x86_64 binary will not run in an aarch64 guest, and the reverse is also true.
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

Confirm `file` reports the cluster architecture and that the binary is dynamically linked. Copy that guest binary to the machine that will run the harness if you built it elsewhere.

Optional local smoke of dataset generation (no cluster):

```bash
./target/release/memshard-guest generate --bytes 1048576 --out /tmp/memshard-sample.jsonl
wc -c /tmp/memshard-sample.jsonl
```

## 3. Set credentials

```bash
export VIRTAX_API='https://YOUR-API'     # or the in-cluster API name
export VIRTAX_API_KEY='...'              # do not echo this value
```

If you use a session instead, skip the key and confirm `vx whoami` works.

## 4. Dry-run first

This must succeed even if you unset credentials. It creates nothing.

```bash
./target/release/memshard-killtest dry-run \
  --forks 6 \
  --dataset-gib 2 \
  --memory-gib 6 \
  --guest-bin ./target/release/memshard-guest
```

Read the plan. Confirm fork count, dataset size, image, and the 3-hour deadline.

## 5. Real run

Start a clock. Stop at 3 hours no matter what.

```bash
./target/release/memshard-killtest run \
  --forks 6 \
  --dataset-gib 2 \
  --memory-gib 6 \
  --guest-bin ./target/release/memshard-guest \
  --deadline-secs 10800 \
  --results-dir results
```

The process prints `run id: <id>` before it connects. Write that id down.

Before creating anything, the harness prints worker free memory and the expected peak with margin. If free memory is below that peak, the run exits without creating resources.

To measure 8 forks after a 6-fork PASS:

```bash
./target/release/memshard-killtest run --forks 8 --dataset-gib 2 --memory-gib 6 \
  --guest-bin ./target/release/memshard-guest
```

## 6. Read the verdict

- Stdout ends with `VERDICT: PASS` or `VERDICT: FAIL` and a table.
- Files: `results/<run-id>.json` and `results/<run-id>.md`.
- Exit `0` = PASS, `2` = FAIL, `1` = error, `130` = interrupted.

Interpret:

1. **Dirty pages.** If any fork `Private_Dirty` exceeds the limit, read-only queries are copying too much heap. MemShard is not viable as designed.
2. **RAM ratio.** If the printed ratio is above ~2.0, host RAM is not staying low with active forks. This ratio is a worker `memory_in_use` delta from the pre-run baseline. Other tenants on the same workers can raise or lower that delta.
3. **Timings.** Fork first query should be much faster than cold load. Fork startup should be under 1s.
4. **Isolation.** Same-network peers may be reachable; that is a virtax fact. After per-tenant networks, peers, internet, cluster nodes, host services, and metadata must be blocked. A probe that fails to run is `Unknown` and fails the isolation check. If a host service answers, isolation is not tight.

If the verdict is FAIL, stop. Do not keep iterating on the cluster in this kill-test window.

## 7. Cleanup verification (mandatory)

The harness tries to clean up on success, failure, Ctrl-C, and the 3-hour deadline. That is not enough by itself. **After every run, including a clean PASS, you must list leftovers.**

SIGKILL, an OOM kill, or a second Ctrl-C can skip Drop and leave machines, points, disks, or networks behind. A failed disk delete is retried, but leftovers still have to be confirmed gone.

Replace `<run-id>` with the printed id.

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

Each command should print an empty list (or only a header). If anything remains:

```bash
./target/release/memshard-killtest cleanup --run-id <run-id>
```

`cleanup --run-id` exits non-zero if any owned resource is still present after the delete pass. Then repeat `--list-only` and the four `vx ... list` commands.

If a machine is stuck stopping, wait and run cleanup again. Do not delete unlabeled resources.

## 8. Hard 3-hour stop

If wall clock reaches 3 hours:

1. The harness itself times out `run_live`, drops the cleanup guard, and exits. If it does not, press Ctrl-C once, or send SIGTERM.
2. Do not press Ctrl-C a second time; that can skip cleanup.
3. Run the mandatory step 7 checks: `cleanup --run-id <run-id> --list-only` and the four `vx ... list --label` commands.
4. If anything remains, run `cleanup --run-id <run-id>` and list again.
5. Record FAIL / incomplete. Do not start a second unbounded run in the same window.

## 9. What you should not do

- Do not edit cluster config or rerun the installer to make the test pass.
- Do not raise machine size past the configured bound without recording it.
- Do not point the harness at a cluster you do not own.
- Do not paste API keys into tickets or the results files.
- Do not treat a finished process as proof that the cluster is clean. Step 7 is mandatory.
