//! Dry-run must succeed without credentials and must not need a cluster.

use std::process::Command;

#[test]
fn dry_run_creates_nothing_and_needs_no_credentials() {
    let bin = env!("CARGO_BIN_EXE_memshard");
    let output = Command::new(bin)
        .args(["--dry-run", "--run-id", "testrun1", "status"])
        .env_remove("VIRTAX_API")
        .env_remove("VIRTAX_API_KEY")
        .output()
        .expect("run dry-run");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "dry-run failed: stdout={stdout} stderr={stderr}"
    );
    assert!(stdout.contains("creates nothing"));
    assert!(!stdout.to_lowercase().contains("virtax_api_key"));
}

#[test]
fn dry_run_index_build_creates_nothing() {
    let bin = env!("CARGO_BIN_EXE_memshard");
    let output = Command::new(bin)
        .args([
            "--dry-run",
            "--run-id",
            "testrun1",
            "index",
            "build",
            "--dataset-gib",
            "2.5",
        ])
        .env_remove("VIRTAX_API")
        .env_remove("VIRTAX_API_KEY")
        .output()
        .expect("run dry-run");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("creates nothing"));
}

#[test]
fn dry_run_bench_and_down_create_nothing() {
    let bin = env!("CARGO_BIN_EXE_memshard");
    for args in [
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "bench",
            "--tenants",
            "6",
        ],
        vec!["--dry-run", "--run-id", "testrun1", "down"],
        vec!["--dry-run", "--run-id", "testrun1", "tenant", "add", "acme"],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "tenant",
            "ingest",
            "acme",
            "docs.jsonl",
        ],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "bench",
            "--tenants",
            "6",
            "--private-docs-mib",
            "1",
        ],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "refresh",
            "--under-load",
        ],
        vec!["--dry-run", "--run-id", "testrun1", "serve", "--no-auth"],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "upgrade",
            "--guest-bin",
            "target/release/memshard-guest",
        ],
        vec!["--dry-run", "--run-id", "testrun1", "rollback"],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "tenant",
            "fork",
            "acme",
            "acme2",
        ],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "refresh",
            "--canary",
            "acme",
            "--canary-fail-inject",
        ],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "refresh",
            "--under-load",
            "--canary",
            "acme",
        ],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "--ingest-trim",
            "false",
            "status",
        ],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "--no-ingest-trim",
            "status",
        ],
        vec![
            "--dry-run",
            "--run-id",
            "testrun1",
            "bench",
            "--sweep",
            "2,4,8,12,16",
            "--dataset-gib",
            "0.5",
            "--memory-gib",
            "1",
        ],
        vec!["--dry-run", "--run-id", "testrun1", "diag", "mem", "acme"],
    ] {
        let output = Command::new(bin)
            .args(&args)
            .env_remove("VIRTAX_API")
            .env_remove("VIRTAX_API_KEY")
            .output()
            .expect("run dry-run");
        assert!(output.status.success(), "dry-run failed for {args:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("creates nothing"));
    }
}
