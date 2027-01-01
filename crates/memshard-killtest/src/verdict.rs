//! Single PASS/FAIL verdict from the measured checks.

use serde::{Deserialize, Serialize};

use crate::thresholds::Check;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Verdict {
    Pass,
    Fail,
}

impl Verdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Fail => "FAIL",
        }
    }

    pub fn from_checks(checks: &[Check]) -> Self {
        if checks.iter().all(|c| c.pass) {
            Self::Pass
        } else {
            Self::Fail
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_pass_is_pass() {
        let checks = vec![Check {
            name: "a".into(),
            pass: true,
            detail: String::new(),
        }];
        assert_eq!(Verdict::from_checks(&checks), Verdict::Pass);
    }

    #[test]
    fn any_fail_is_fail() {
        let checks = vec![
            Check {
                name: "a".into(),
                pass: true,
                detail: String::new(),
            },
            Check {
                name: "b".into(),
                pass: false,
                detail: String::new(),
            },
        ];
        assert_eq!(Verdict::from_checks(&checks), Verdict::Fail);
    }
}
