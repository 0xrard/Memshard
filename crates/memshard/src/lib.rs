//! MemShard control plane.
//!
//! Dry-run never constructs a live virtax client. Mutating work goes through
//! the audited [`memshard_killtest::cluster::ClusterApi`].

pub mod bench;
pub mod cli;
pub mod dry;
pub mod guest;
pub mod hold;
pub mod http;
pub mod inflight;
pub mod measure;
pub mod ops;
pub mod overlay;
pub mod recover;
pub mod refresh;
pub mod rollback;
pub mod router;
pub mod sha256;
pub mod state;
pub mod sweep;
pub mod token;
pub mod under_load;

pub use cli::{Cli, Command};
