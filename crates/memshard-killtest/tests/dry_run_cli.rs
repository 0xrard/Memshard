//! Dry-run must succeed without credentials and must not need a cluster.

use std::process::Command;

#[test]
fn dry_run_cli_creates_nothing_and_needs_no_credentials() {
    let bin = env!("CARGO_BIN_EXE_memshard-killtest");
    let output = Command::new(bin)
        .args([
            "dry-run",
            "--run-id",
            "testrun1",
            "--guest-bin",
            "/tmp/memshard-guest",
            "--forks",
            "6",
        ])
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
    assert!(stdout.contains("testrun1"));
    assert!(!stdout.to_lowercase().contains("virtax_api_key"));
}

#[test]
fn run_dry_run_flag_also_creates_nothing() {
    let bin = env!("CARGO_BIN_EXE_memshard-killtest");
    let output = Command::new(bin)
        .args([
            "run",
            "--dry-run",
            "--run-id",
            "testrun1",
            "--guest-bin",
            "/tmp/memshard-guest",
        ])
        .env_remove("VIRTAX_API")
        .env_remove("VIRTAX_API_KEY")
        .output()
        .expect("run --dry-run");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("creates nothing"));
}
