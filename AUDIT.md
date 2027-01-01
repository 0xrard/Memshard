# Audit map

This file maps the five independent-audit checks to the exact files and functions that enforce them. An auditor should be able to confirm each check from the source without running the harness against a cluster.

## 1. Credentials leave the process only toward the configured virtax API

**Claim.** No token or credential is sent anywhere except the configured virtax cluster API. The harness has no telemetry and makes no other network calls. Dataset generation is local or inside the guest. Secrets are never logged or printed.

| Enforcement | Location |
| --- | --- |
| Only `connect.rs` opens a virtax client (`Client::connect` / `Client::builder`) | `crates/memshard-killtest/src/connect.rs` (`connect`) |
| Only `live.rs` holds the connected client | `crates/memshard-killtest/src/live.rs` (`LiveCluster`) |
| Source test: no other harness module opens or holds a virtax client | `crates/memshard-killtest/tests/audit_source.rs` (`only_connect_opens_the_virtax_client`) |
| Credentials loaded from `VIRTAX_API` / `VIRTAX_API_KEY` or vx `session.json` | `connect.rs` (`connect`, `read_session`) |
| Session `Debug` redacts the token | `connect.rs` (`impl Debug for SessionFile`) |
| Secrets redacted before error output, including non-empty keys shorter than 4 characters | `connect.rs` (`redact`); tests `redact_hides_api_key`, `redact_hides_short_api_key`; `main.rs` (`redact_err`); `run.rs` / `cleanup.rs` cleanup errors |
| Dry-run CLI test strips credentials and still succeeds | `crates/memshard-killtest/tests/dry_run_cli.rs` |
| Guest generation is local; probes run inside the VM | `crates/memshard-guest/src/dataset.rs`, `probe.rs` |
| Optional image build is documented as build-time only | `guest/Dockerfile`, `README.md` |
| Harness `Cargo.toml` has no HTTP client, OpenTelemetry, or metrics exporter | `crates/memshard-killtest/Cargo.toml`; test `harness_has_no_telemetry_or_extra_http_client` |

The virtax SDK itself opens a gRPC connection to the configured API. That is the intended destination. Reading `~/.config/virtax/session.json` is a local file read of the vx session, not a cluster-config write.

## 2. No cluster config or installer access

**Claim.** Nothing reads-for-write, writes, or edits `cluster.toml` or any cluster config, and the installer is never invoked.

| Enforcement | Location |
| --- | --- |
| Production source contains no `cluster.toml`, `virtax-install`, `virtax_install`, or `vx cluster` | `crates/memshard-killtest/tests/audit_source.rs` (`code_never_touches_cluster_config_or_installer`) |
| Cluster interaction is only the typed SDK in `live.rs` | `crates/memshard-killtest/src/live.rs` |
| Host services and nodes are listed, never changed | `LiveCluster::host_services`, `LiveCluster::nodes` |
| Before any create, and again before each sequential phase, worker free memory is read and the run is refused if it is below that phase's remaining allocation plus the host reserve | `run.rs` (`require_free_capacity`), `config.rs` (`phase_peaks`, `expected_peak_bytes`, `phase_free_needed`, `worker_free_bytes`) |

The capacity check counts only the current sequential phase. Cold load is deleted before forks start. The printed expected peak is the largest phase (6 forks of 4 GiB plus 3 GiB isolation extras = 27 GiB) plus a 2 GiB host reserve.

After loader and cold removal, `run.rs` (`wait_for_settled_worker_memory`) polls `cluster.nodes()` every 2 s for up to 120 s and logs every sample. Worker `memory_in_use` must stay unchanged for 25 s (configurable, minimum 25 s) so one stale ~10 s heartbeat cannot look settled. The nodes API exposes no heartbeat timestamp or version; changes in other worker-reported fields are logged. If the cap expires first, the forks capacity gate still runs on the last sample, and the RAM gate is INVALID.

## 3. Run id on every created resource; deletes are guarded

**Claim.** Every machine, point, disk, and network the harness creates carries the run id. Every delete acts only on resources carrying that run id.

| Enforcement | Location |
| --- | --- |
| Label key `memshard.run` and name prefix `ms-<run-id>-` | `crates/memshard-killtest/src/config.rs` (`LABEL_RUN`, `NAME_PREFIX`, `RunConfig::resource_name`) |
| Create names must carry the prefix | `ownership.rs` (`assert_create_name`), `live.rs` (`confirm_create_name`) |
| Creates attach both labels and then re-check the returned resource | `live.rs` (`LiveCluster::labels`, `confirm_created` after every create / capture / copy) |
| Fork boot disks are copied with name and labels at create time | `live.rs` (`point_boot_disk` uses `copy_disk`, not unlabeled `PointHandle::boot_disk`) |
| Ownership requires **both** label and name prefix | `ownership.rs` (`belongs_to_run`, `assert_owned`) |
| Every stop/remove/grow path calls `assert_owned` before the SDK change | `live.rs` (`stop_machine`, `remove_machine`, `remove_point`, `remove_disk`, `remove_network`, `grow_disk`); source test `live_deletes_are_guarded_by_assert_owned` |
| Guest writes and execs also require an owned machine | `live.rs` (`write_file`, `exec`, `require_owned_machine`) |
| Machine remove leaves disks; disk deletes go through guarded `remove_disk` | `live.rs` (`remove_machine` does not pass `RemoveDisks::All`) |
| List-for-cleanup filters again with `belongs_to_run` | `cleanup.rs` (`list_owned`) |
| Unit tests for foreign names, missing labels, wrong run ids, list-then-delete | `ownership.rs` tests, `cleanup.rs` (`cleanup_lists_then_deletes_only_owned_resources`) |

A point remove also removes that point's frozen disks. Those frozen disks belong to the owned point.

## 4. Cleanup always runs

**Claim.** Cleanup runs on success, error, panic, SIGINT/SIGTERM, and the hard deadline. The standalone `cleanup --run-id` subcommand lists before deleting and exits non-zero if any owned resource remains.

| Enforcement | Location |
| --- | --- |
| Success and error path of a live run | `run.rs` (`run_live`: `cleanup_run`, then `guard.disarm` only if cleanup succeeded and the re-list is empty) |
| After deletes, cleanup re-lists by run id; leftovers are an error | `cleanup.rs` (`cleanup_run`); test `leftover_disk_makes_cleanup_fail` |
| One failed stop/remove does not skip later resources; each delete is retried a bounded number of times; errors are returned together | `cleanup.rs` (`retry_op`, `DELETE_RETRIES`); test `one_failed_machine_does_not_skip_the_rest` |
| Drop guard for panic, early return, and cancelled futures | `cleanup.rs` (`CleanupGuard`, `Drop`); test `drop_guard_cleans_owned_resources` |
| SIGINT and SIGTERM cancel `run_live` so the drop guard runs | `main.rs` (`tokio::select!` with `wait_for_stop_signal`); `run.rs` (`wait_for_stop_signal`) |
| Hard deadline wraps `run_live` in `tokio::time::timeout` inside the same `select!`, so expiry drops the future and the guard | `main.rs` |
| SDK waits and RPCs have timeouts so a hung wait cannot outlive the run | `live.rs` (`sdk_wait`, `CONNECT_WAIT`, `RPC_WAIT`, `DISK_WAIT`, `MACHINE_WAIT`, `POINT_WAIT`, `STOP_WAIT`, exec drain) |
| Signal path does not call `process::exit` (which would skip Drop) | `main.rs`; test `main_signal_path_does_not_skip_drop_with_process_exit` |
| Standalone cleanup lists first and exits non-zero when resources remain | `cleanup.rs` (`cleanup_run` prints `Listed::render` before any delete); `run.rs` (`cleanup_command`); source test `cleanup_lists_before_deleting`; CLI `cleanup --run-id` and `--list-only` |
| Between-step deadline checks remain as a secondary stop | `run.rs` (`Deadline::check`) |

SIGKILL, OOM kill, and a second Ctrl-C can still leave resources. RUNBOOK step 7 is mandatory after every run.

## 5. Dry-run creates nothing

**Claim.** `--dry-run` / `dry-run` creates nothing. Dry-run never constructs a client capable of mutating calls. A test proves no mutating call happens.

| Enforcement | Location |
| --- | --- |
| `main.rs` dry-run arms call only `dry_run::execute` | `crates/memshard-killtest/src/main.rs` |
| `execute` is the production dry-run entry for both `dry-run` and `run --dry-run`; it prints the plan and asserts zero client opens | `crates/memshard-killtest/src/dry_run.rs` (`execute`, `execute_with_probe`, `print_plan`), `plan.rs` (`render`) |
| Source test: dry-run arms never open a live client | `tests/audit_source.rs` (`dry_run_module_never_opens_a_live_client`, `main_dry_run_arm_does_not_open_a_live_client`) |
| `DryRunCluster` mutating methods increment a counter and refuse | `cluster.rs` (`DryRunCluster::refuse_mutation`) |
| Test: the real dry-run entry records **zero** mutations, zero cluster calls, and zero client opens | `dry_run.rs` (`dry_run_execute_makes_no_mutating_calls`) |
| CLI test: `dry-run` and `run --dry-run` succeed with no `VIRTAX_API` | `tests/dry_run_cli.rs` |

Production dry-run does not construct `LiveCluster`. `execute` still builds a `DryRunCluster` probe so any accidental cluster call would be recorded and fail the dry-run.

## Other audit fixes

| Item | Location |
| --- | --- |
| Failed isolation probe is `Unknown`; any `Unknown` fails the isolation check | `run.rs` (`probe`, `parse_probe`), `thresholds.rs` (`Reachability::Unknown`, `isolation_check`); test `isolation_fails_if_any_probe_is_unknown` |
| Host-service probe target keeps an existing port and otherwise uses port 80 | `run.rs` (`host_service_target`); tests `host_service_target_keeps_an_existing_port`, `host_service_target_adds_port_80_when_missing` |
| OCI create runs `/bin/sleep infinity` with non-empty args. virtax `command()` replaces the image entrypoint and `args()` replaces the image CMD. proto3 omits empty repeated `args`, so `args([])` left Debian `CMD ["bash"]` in place and `sleep infinity bash` stopped the VM. Temurin worked because that image has `Cmd: null`. | `live.rs` (`create_machine`); source test `live_deletes_are_guarded_by_assert_owned` |
| After loader and cold removal, forks capacity waits until worker `memory_in_use` stays unchanged for 25 s; a timeout leaves the RAM gate INVALID | `run.rs` (`wait_for_settled_worker_memory`); `config.rs` (`memory_unchanged_long_enough`); test `four_identical_readings_over_six_seconds_are_not_settled` |
| RAM gate reports settled post-removal and pre-run ratios and gates on the higher one | `run.rs`, `thresholds.rs` (`ram_ratio_check_both`); test `ram_ratio_gates_on_the_higher_definition` |
| Loader and cold boot disks are grown only after an ownership check, so a 2–3 GiB dataset fits | `live.rs` (`grow_disk`), `run.rs`, `config.rs` (`boot_disk_bytes`) |
| Dirty-page gate uses the post-query minus post-start `Private_Dirty` delta | `run.rs`, `thresholds.rs` (`dirty_check`); test `dirty_delta_ignores_pre_fork_heap` |
| Fork dirty baseline is taken after `/health` and before any query | `run.rs` (`wait_ready`), guest `serve.rs` (`check_health`) |
| Workload counts HTTP errors; RAM and dirty gates are INVALID if error rate > 1% or a tenant has zero successes | `serve.rs` (`run_workload_for`), `thresholds.rs` (`workload_check`) |
| RAM gate is INVALID with fewer than 10 valid samples, a host-memory delta `<= 0`, or an unsettled post-removal baseline | `run.rs` (`concurrent_load`), `thresholds.rs` (`ram_ratio_check_both`) |
| Dataset/index must fit in `--memory-gib`: ~0.85x dataset RSS + 1 GiB headroom | `config.rs` (`required_guest_memory_bytes`); test `rejects_dataset_that_cannot_fit_in_vm_memory` |
