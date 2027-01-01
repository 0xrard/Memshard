//! HTTP error bodies must not echo credentials.

use memshard::router::redact_error;

#[test]
fn error_bodies_are_redacted() {
    std::env::set_var("VIRTAX_API_KEY", "super-secret-key");
    let body = redact_error("exec failed with super-secret-key");
    assert!(!body.contains("super-secret-key"));
    assert!(body.contains("[redacted]"));
    std::env::remove_var("VIRTAX_API_KEY");
}
