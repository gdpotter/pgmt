pub mod apply;
pub mod diff;
pub mod new;
mod pending;
pub mod pipeline;
pub mod provision;
pub mod resolve;
pub mod section_executor;
pub mod status;
pub mod target;
pub mod update;
pub mod validate;

// Re-export all command functions
pub use apply::cmd_migrate_apply;
pub use diff::cmd_migrate_diff;
pub use new::cmd_migrate_new;
pub use provision::cmd_migrate_provision;
pub use resolve::{ResolveVerb, cmd_migrate_resolve};
pub use status::cmd_migrate_status;
pub use update::cmd_migrate_update;
pub use validate::cmd_migrate_validate;
