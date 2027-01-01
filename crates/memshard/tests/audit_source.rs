//! Source-level checks for the control plane.

use std::fs;
use std::path::PathBuf;

fn src(name: &str) -> String {
    fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("src")
            .join(name),
    )
    .unwrap()
}

#[test]
fn dry_run_never_opens_a_live_client() {
    let main = src("main.rs");
    let dry = src("dry.rs");
    assert!(main.contains("if cli.dry_run"));
    assert!(main.contains("dry::execute"));
    assert!(!dry.contains("LiveCluster"));
    assert!(!dry.contains("connect::connect"));
}

#[test]
fn live_ops_go_through_owned_cluster_api() {
    let ops = src("ops.rs");
    assert!(ops.contains("LiveCluster::connect"));
    assert!(ops.contains("cleanup_run"));
    assert!(ops.contains("egress_nothing: true"));
    assert!(ops.contains("wake_machine"));
    assert!(ops.contains("hibernate_machine"));
}

#[test]
fn credentials_are_never_printed() {
    for name in [
        "main.rs",
        "ops.rs",
        "bench.rs",
        "router.rs",
        "dry.rs",
        "token.rs",
        "overlay.rs",
        "under_load.rs",
        "refresh.rs",
        "rollback.rs",
        "recover.rs",
        "sweep.rs",
    ] {
        let text = src(name);
        assert!(!text.contains("VIRTAX_API_KEY"));
        assert!(!text.to_lowercase().contains("println!(\"{key"));
    }
}

#[test]
fn crate_has_no_http_client_or_telemetry() {
    let manifest =
        fs::read_to_string(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")).unwrap();
    for needle in ["reqwest", "ureq", "hyper", "opentelemetry", "sentry"] {
        assert!(!manifest.contains(needle), "unexpected dependency {needle}");
    }
}
