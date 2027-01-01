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
5. Workers have room for one loaded VM (default 6 GiB) plus copy-on-write overhead. For 6 forks the PASS budget is about 2× one loaded VM, not 6×.
6. You will not reuse a run id that still has leftover resources.

Check identity without printing secrets:

```bash
vx whoami
```

## 2. Build

From the repository root:

```bash
cargo build --release -p memshard-guest -p memshard-killtest
ls -l target/release/memshard-guest target/release/memshard-killtest
```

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
2. **RAM ratio.** If the printed ratio is above ~2.0, host RAM is not staying low with active forks.
3. **Timings.** Fork first query should be much faster than cold load. Fork startup should be under 1s.
4. **Isolation.** Same-network peers may be reachable; that is a virtax fact. After per-tenant networks, peers, internet, cluster nodes, host services, and metadata must be blocked. If a host service answers, isolation is not tight.

If the verdict is FAIL, stop. Do not keep iterating on the cluster in this kill-test window.

## 7. Cleanup verification

The harness cleans up on success, failure, and Ctrl-C. Verify anyway.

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

Then repeat the four `vx ... list` commands.

If a machine is stuck stopping, wait and run cleanup again. Do not delete unlabeled resources.

## 8. Hard 3-hour stop

If wall clock reaches 3 hours:

1. Press Ctrl-C, or send SIGTERM to the harness.
2. Run `cleanup --run-id <run-id>`.
3. Verify with the `vx` list commands above.
4. Record FAIL / incomplete. Do not start a second unbounded run in the same window.

## 9. What you should not do

- Do not edit cluster config or rerun the installer to make the test pass.
- Do not raise machine size past the configured bound without recording it.
- Do not point the harness at a cluster you do not own.
- Do not paste API keys into tickets or the results files.
