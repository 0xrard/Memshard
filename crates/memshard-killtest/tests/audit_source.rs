//! Source-level audit checks that do not need a cluster.

use std::fs;
use std::path::{Path, PathBuf};

fn crate_src() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src")
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

fn read(name: &str) -> String {
    fs::read_to_string(crate_src().join(name)).unwrap()
}

fn walk_rs(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if !dir.exists() {
        return out;
    }
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(walk_rs(&path));
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
    out
}

fn production_code_files() -> Vec<PathBuf> {
    let root = repo_root();
    let mut files = walk_rs(&root.join("crates/memshard-killtest/src"));
    files.extend(walk_rs(&root.join("crates/memshard-guest/src")));
    let script = root.join("scripts/build-guest.sh");
    if script.exists() {
        files.push(script);
    }
    let docker = root.join("guest/Dockerfile");
    if docker.exists() {
        files.push(docker);
    }
    files
}

#[test]
fn dry_run_module_never_opens_a_live_client() {
    let src = read("dry_run.rs");
    assert!(!src.contains("LiveCluster::"));
    assert!(!src.contains("connect::connect"));
    assert!(!src.contains("Client::connect"));
}

#[test]
fn main_dry_run_arm_does_not_open_a_live_client() {
    let src = read("main.rs");
    let dry = src
        .split("Command::DryRun")
        .nth(1)
        .unwrap()
        .split("Command::Run(flags) if flags.dry_run")
        .next()
        .unwrap();
    assert!(!dry.contains("LiveCluster"));
    assert!(!dry.contains("connect::"));
    assert!(dry.contains("dry_run::execute"));

    let run_dry = src
        .split("Command::Run(flags) if flags.dry_run")
        .nth(1)
        .unwrap()
        .split("Command::Run(flags) =>")
        .next()
        .unwrap();
    assert!(!run_dry.contains("LiveCluster"));
    assert!(run_dry.contains("dry_run::execute"));
}

#[test]
fn code_never_touches_cluster_config_or_installer() {
    let mut hits = Vec::new();
    for entry in production_code_files() {
        let text = fs::read_to_string(&entry).unwrap();
        for needle in [
            "cluster.toml",
            "virtax-install",
            "virtax_install",
            "vx cluster",
        ] {
            if text.contains(needle) {
                hits.push(format!("{} contains {needle}", entry.display()));
            }
        }
    }
    assert!(hits.is_empty(), "{hits:?}");
}

#[test]
fn only_connect_opens_the_virtax_client() {
    for entry in walk_rs(&crate_src()) {
        let name = entry.file_name().unwrap().to_string_lossy();
        let text = fs::read_to_string(&entry).unwrap();
        if name == "connect.rs" {
            assert!(text.contains("Client::connect") || text.contains("Client::builder"));
            continue;
        }
        assert!(
            !text.contains("Client::connect")
                && !text.contains("Client::from_env")
                && !text.contains("Client::builder"),
            "{} opens a virtax client",
            entry.display()
        );
        if name != "live.rs" {
            assert!(
                !text.contains("virtax::Client"),
                "{} holds a virtax client",
                entry.display()
            );
        }
    }
}

#[test]
fn forks_capacity_waits_for_settled_worker_memory() {
    let src = read("run.rs");
    let remove = src
        .find("cluster.remove_machine(&loader.id, &config.run_id)")
        .expect("loader remove");
    let settle = src
        .find("wait_for_settled_worker_memory")
        .expect("settle poll");
    let forks_gate = src
        .find("require_free_capacity(&settled.nodes, config, \"forks\")")
        .expect("forks capacity gate");
    assert!(
        remove < settle && settle < forks_gate,
        "forks capacity gate must run after the post-remove settle poll"
    );
    assert!(
        src.contains("worker_delta(fork_baseline_used, peak_used)"),
        "RAM ratio must compute the settled fork-phase baseline"
    );
    assert!(
        src.contains("worker_delta(before_used, peak_used)"),
        "RAM ratio must also compute the pre-run baseline"
    );
    assert!(
        src.contains("ram_ratio_check_both"),
        "RAM gate must consider both ratio definitions"
    );
    assert!(
        src.contains("baseline_settled"),
        "an unsettled baseline must be visible to the RAM gate"
    );
}

#[test]
fn live_deletes_are_guarded_by_assert_owned() {
    let src = read("live.rs");
    for name in [
        "stop_machine",
        "hibernate_machine",
        "wake_machine",
        "remove_machine",
        "remove_point",
        "remove_disk",
        "remove_network",
        "grow_disk",
    ] {
        let start = src
            .find(&format!("async fn {name}"))
            .unwrap_or_else(|| panic!("missing {name}"));
        let window = &src[start..src.len().min(start + 800)];
        assert!(
            window.contains("assert_owned"),
            "{name} is not guarded by assert_owned"
        );
    }
    assert!(
        !src.contains("RemoveDisks::All"),
        "machine remove must not delete disks except through guarded remove_disk"
    );
    assert!(
        src.contains(".command([\"/bin/sleep\"])") && src.contains(".args([\"infinity\"])"),
        "OCI create must run /bin/sleep infinity with non-empty args so proto3 cannot drop them and reuse the image CMD"
    );
    assert!(
        !src.contains(".args(std::iter::empty"),
        "empty OCI args are omitted on the proto3 wire and do not clear the image CMD"
    );
}

#[test]
fn harness_has_no_telemetry_or_extra_http_client() {
    let manifest =
        fs::read_to_string(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")).unwrap();
    for needle in [
        "opentelemetry",
        "reqwest",
        "ureq",
        "sentry",
        "prometheus",
        "hyper",
    ] {
        assert!(
            !manifest.contains(needle),
            "harness Cargo.toml must not depend on {needle}"
        );
    }
}

#[test]
fn cleanup_lists_before_deleting() {
    let src = read("cleanup.rs");
    let start = src.find("pub async fn cleanup_run").unwrap();
    let body = &src[start..];
    let list_at = body.find("list_owned").unwrap();
    let render_at = body.find("listed.render").unwrap();
    let delete_at = body.find("stop_machine").unwrap();
    assert!(list_at < render_at && render_at < delete_at);
}

#[test]
fn main_signal_path_does_not_skip_drop_with_process_exit() {
    let src = read("main.rs");
    assert!(!src.contains("process::exit("));
    assert!(!src.contains("std::process::exit"));
    assert!(src.contains("wait_for_stop_signal"));
    assert!(src.contains("drop guard"));
}
