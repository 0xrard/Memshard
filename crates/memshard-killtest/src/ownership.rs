//! Run-id ownership checks. Every delete is refused unless the resource
//! carries this run's label **and** name prefix.

use std::collections::BTreeMap;

use crate::config::{name_prefix, LABEL_RUN};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedResource {
    pub kind: ResourceKind,
    pub id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceKind {
    Machine,
    Point,
    Disk,
    Network,
}

impl ResourceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Machine => "machine",
            Self::Point => "point",
            Self::Disk => "disk",
            Self::Network => "network",
        }
    }
}

/// True only when both the label and the name prefix match `run_id`.
pub fn belongs_to_run(name: &str, labels: &BTreeMap<String, String>, run_id: &str) -> bool {
    labels.get(LABEL_RUN).map(String::as_str) == Some(run_id)
        && name.starts_with(&name_prefix(run_id))
}

/// Refuse to create a resource whose name does not carry the run-id prefix.
pub fn assert_create_name(name: &str, run_id: &str) -> Result<(), String> {
    if name.starts_with(&name_prefix(run_id)) {
        Ok(())
    } else {
        Err(format!(
            "refusing to create {name}: name must start with {}",
            name_prefix(run_id)
        ))
    }
}

/// After a create, the cluster must have stored both the label and the prefix.
pub fn assert_created(
    kind: ResourceKind,
    id: &str,
    name: &str,
    labels: &BTreeMap<String, String>,
    run_id: &str,
) -> Result<(), String> {
    if belongs_to_run(name, labels, run_id) {
        Ok(())
    } else {
        Err(format!(
            "created {} {id} ({name}) is missing run id {run_id}; refusing to continue",
            kind.as_str()
        ))
    }
}

pub fn assert_owned(
    kind: ResourceKind,
    id: &str,
    name: &str,
    labels: &BTreeMap<String, String>,
    run_id: &str,
) -> Result<(), String> {
    if belongs_to_run(name, labels, run_id) {
        Ok(())
    } else {
        Err(format!(
            "refusing to delete {} {id} ({name}): it does not carry run id {run_id}",
            kind.as_str()
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(run: &str) -> BTreeMap<String, String> {
        let mut labels = BTreeMap::new();
        labels.insert(LABEL_RUN.into(), run.into());
        labels
    }

    #[test]
    fn accepts_matching_label_and_prefix() {
        assert!(belongs_to_run(
            "ms-abc123-loader",
            &labels("abc123"),
            "abc123"
        ));
    }

    #[test]
    fn rejects_missing_label() {
        assert!(!belongs_to_run(
            "ms-abc123-loader",
            &BTreeMap::new(),
            "abc123"
        ));
    }

    #[test]
    fn rejects_wrong_run() {
        assert!(!belongs_to_run(
            "ms-abc123-loader",
            &labels("other1"),
            "abc123"
        ));
    }

    #[test]
    fn rejects_foreign_name_even_with_label() {
        let err = assert_owned(
            ResourceKind::Machine,
            "mch_1",
            "production-db",
            &labels("abc123"),
            "abc123",
        )
        .unwrap_err();
        assert!(err.contains("refusing to delete"));
    }

    #[test]
    fn create_name_must_carry_prefix() {
        assert!(assert_create_name("ms-abc123-loader", "abc123").is_ok());
        assert!(assert_create_name("production-db", "abc123").is_err());
    }

    #[test]
    fn created_resource_must_keep_label_and_prefix() {
        assert!(assert_created(
            ResourceKind::Disk,
            "dsk_1",
            "ms-abc123-boot",
            &labels("abc123"),
            "abc123"
        )
        .is_ok());
        assert!(assert_created(
            ResourceKind::Disk,
            "dsk_1",
            "ms-abc123-boot",
            &BTreeMap::new(),
            "abc123"
        )
        .is_err());
    }
}
