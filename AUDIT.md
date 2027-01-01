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
| Secrets redacted before error output | `connect.rs` (`redact`), `main.rs` (`redact_err`), `run.rs` / `cleanup.rs` cleanup errors |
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

## 3. Run id on every created resource; deletes are guarded

**Claim.** Every machine, point, disk, and network the harness creates carries the run id. Every delete acts only on resources carrying that run id.

| Enforcement | Location |
| --- | --- |
| Label key `memshard.run` and name prefix `ms-<run-id>-` | `crates/memshard-killtest/src/config.rs` (`LABEL_RUN`, `NAME_PREFIX`, `RunConfig::resource_name`) |
| Create names must carry the prefix | `ownership.rs` (`assert_create_name`), `live.rs` (`confirm_create_name`) |
| Creates attach both labels and then re-check the returned resource | `live.rs` (`LiveCluster::labels`, `confirm_created` after every create / capture / copy) |
| Fork boot disks are copied with name and labels at create time | `live.rs` (`point_boot_disk` uses `copy_disk`, not unlabeled `PointHandle::boot_disk`) |
| Ownership requires **both** label and name prefix | `ownership.rs` (`belongs_to_run`, `assert_owned`) |
| Every stop/remove path calls `assert_owned` before the SDK delete | `live.rs` (`stop_machine`, `remove_machine`, `remove_point`, `remove_disk`, `remove_network`); source test `live_deletes_are_guarded_by_assert_owned` |
| Guest writes and execs also require an owned machine | `live.rs` (`write_file`, `exec`, `require_owned_machine`) |
| Machine remove leaves disks; disk deletes go through guarded `remove_disk` | `live.rs` (`remove_machine` does not pass `RemoveDisks::All`) |
| List-for-cleanup filters again with `belongs_to_run` | `cleanup.rs` (`list_owned`) |
| Unit tests for foreign names, missing labels, wrong run ids, list-then-delete | `ownership.rs` tests, `cleanup.rs` (`cleanup_lists_then_deletes_only_owned_resources`) |

A point remove also removes that point's frozen disks. Those frozen disks belong to the owned point.

## 4. Cleanup always runs

**Claim.** Cleanup runs on success, error, panic, SIGINT/SIGTERM, plus the standalone `cleanup --run-id` subcommand that lists before deleting.

| Enforcement | Location |
| --- | --- |
| Success and error path of a live run | `run.rs` (`run_live`: `cleanup_run`, then `guard.disarm` only if cleanup succeeded) |
| Drop guard for panic, early return, and cancelled futures | `cleanup.rs` (`CleanupGuard`, `Drop`); test `drop_guard_cleans_owned_resources` |
| SIGINT and SIGTERM cancel `run_live` so the drop guard runs | `main.rs` (`tokio::select!` with `wait_for_stop_signal`); `run.rs` (`wait_for_stop_signal`) |
| Signal path does not call `process::exit` (which would skip Drop) | `main.rs`; test `main_signal_path_does_not_skip_drop_with_process_exit` |
| Standalone cleanup lists first | `cleanup.rs` (`cleanup_run` prints `Listed::render` before any delete); source test `cleanup_lists_before_deleting`; CLI `cleanup --run-id` and `--list-only` |
| Deadline / error still returns through `run_live`, which cleans | `run.rs` |

## 5. Dry-run creates nothing

**Claim.** `--dry-run` / `dry-run` creates nothing. Dry-run never constructs a client capable of mutating calls. A test proves no mutating call happens.

| Enforcement | Location |
| --- | --- |
| `main.rs` dry-run arms call only `dry_run::print_plan` | `crates/memshard-killtest/src/main.rs` |
| `print_plan` only renders text | `crates/memshard-killtest/src/dry_run.rs` (`print_plan`), `plan.rs` (`render`) |
| Source test: dry-run arms never open a live client | `tests/audit_source.rs` (`dry_run_module_never_opens_a_live_client`, `main_dry_run_arm_does_not_open_a_live_client`) |
| `DryRunCluster` mutating methods increment a counter and refuse | `cluster.rs` (`DryRunCluster::refuse_mutation`) |
| Test: dry-run path records **zero** mutations and zero calls | `dry_run.rs` (`dry_run_makes_no_mutating_calls`) |
| CLI test: `dry-run` and `run --dry-run` succeed with no `VIRTAX_API` | `tests/dry_run_cli.rs` |

Production dry-run does not construct `LiveCluster` or `DryRunCluster`. `DryRunCluster` exists so a mistaken wiring of the live runner to a dry-run object would fail loudly and be visible to the mutation counter.
