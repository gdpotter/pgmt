pub mod execution;
pub mod execution_helpers;
pub mod lock;
pub mod shutdown;
pub mod user_interaction;
pub mod verification;
pub mod watch;

pub use lock::ApplyLock;
pub use shutdown::ShutdownSignal;

/// Execution mode for apply operations
#[derive(Clone)]
pub enum ExecutionMode {
    /// Preview changes without applying them
    DryRun,
    /// Apply all changes without user confirmation
    Force,
    /// Apply only safe operations, skip destructive ones
    SafeOnly,
    /// Fail if any destructive operations exist (default in non-TTY)
    RequireApproval,
    /// Auto-apply safe, prompt for destructive (default in TTY)
    Interactive,
}

/// Outcome of an apply operation, used for exit code determination
#[derive(Debug, Clone, PartialEq)]
pub enum ApplyOutcome {
    /// No changes were needed
    NoChanges,
    /// All changes were applied successfully
    Applied,
    /// Safe changes applied, destructive skipped (safe-only mode)
    Skipped,
    /// Destructive operations exist, not applied (require-approval mode)
    DestructiveRequired,
    /// User cancelled the operation
    Cancelled,
}

/// What became of one plan.
pub enum PlanResult {
    Finished(ApplyOutcome),
    /// The user wants a new plan, made from the schema files and database as
    /// they are now.
    Refresh,
}

use crate::catalog::Catalog;
use crate::config::{Config, DevUrl, ObjectFilter, ShadowDatabase};
use crate::modules::sectionize_unmoduled;
use crate::schema_ops::desired_and_target;
use anyhow::{Context, Result};
use sqlx::PgPool;
use std::path::Path;
use tracing::info;

/// Main apply command entry point
pub async fn cmd_apply(
    config: &Config,
    root_dir: &Path,
    execution_mode: ExecutionMode,
    dev: &DevUrl,
    shadow: &ShadowDatabase,
) -> Result<ApplyOutcome> {
    let shutdown_signal = ShutdownSignal::new();
    shutdown_signal.wait_for_signal().await;

    info!("Checking for concurrent operations...");
    let _lock = ApplyLock::new(root_dir);
    _lock.acquire()?;

    info!("Connecting to development database...");
    let dev_pool =
        crate::db::connection::connect_to_database(dev.as_str(), "development database").await?;

    let outcome = plan_and_apply(
        config,
        root_dir,
        &dev_pool,
        shadow,
        execution_mode,
        &shutdown_signal,
    )
    .await?;
    if outcome == ApplyOutcome::NoChanges {
        println!("✅ No schema changes detected - database is up to date");
    }
    Ok(outcome)
}

/// Compare the schema files with the dev database and apply the difference,
/// starting over each time the user asks for a refresh.
async fn plan_and_apply(
    config: &Config,
    root_dir: &Path,
    dev_pool: &PgPool,
    shadow: &ShadowDatabase,
    execution_mode: ExecutionMode,
    shutdown_signal: &ShutdownSignal,
) -> Result<ApplyOutcome> {
    let filter = ObjectFilter::from_config(config);
    loop {
        // Each pass provisions and reclaims its own fresh shadow branch: reusing
        // one would collide (branch cleans are no-ops) and leak a branch per
        // pass. The dev catalog does not depend on the shadow work, so it loads
        // while the schema files are applied.
        info!("Processing schema to shadow database and analyzing the dev database...");
        let comparison = desired_and_target(config, root_dir, shadow, async {
            Catalog::load_managed(dev_pool, &filter)
                .await
                .context("Failed to load catalog from development database")
        })
        .await?;
        let new = comparison.desired.catalog;
        let old = comparison.target;

        info!("Computing schema differences...");
        let sections = sectionize_unmoduled(&old, &new)?;
        let step_count: usize = sections.iter().map(|s| s.steps.len()).sum();
        if step_count == 0 {
            return Ok(ApplyOutcome::NoChanges);
        }
        info!(
            "Found {} migration step{}",
            step_count,
            if step_count == 1 { "" } else { "s" }
        );

        if shutdown_signal.is_shutdown() {
            println!("🛑 Shutdown signal received, stopping gracefully...");
            return Ok(ApplyOutcome::Cancelled);
        }

        match execution::execute_plan(&sections, dev_pool, execution_mode.clone(), &new, config)
            .await?
        {
            PlanResult::Finished(outcome) => return Ok(outcome),
            PlanResult::Refresh => println!("🔄 Refreshing schema analysis..."),
        }
    }
}

/// Apply command with file watching support
pub async fn cmd_apply_watch(
    config: &Config,
    root_dir: &Path,
    execution_mode: ExecutionMode,
    dev: &DevUrl,
    shadow: &ShadowDatabase,
) -> Result<ApplyOutcome> {
    watch::cmd_apply_watch_impl(config, root_dir, execution_mode, dev, shadow).await
}
