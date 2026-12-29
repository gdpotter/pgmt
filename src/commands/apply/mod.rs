pub mod choose;
pub mod lock;
pub mod preview;
pub mod watch;

pub use lock::ApplyLock;
pub use watch::cmd_apply_watch;

use crate::catalog::Catalog;
use crate::config::{Config, DevUrl, ObjectFilter, ShadowDatabase};
use crate::db::connection::connect_to_database;
use crate::db::plan_executor::{RenderedSection, execute_sections, render_sections};
use crate::diff::plan;
use crate::modules::sectionize_unmoduled;
use crate::schema_ops::{DesiredState, desired_and_target, settle_target};
use anyhow::{Context, Result};
use choose::{Choice, choose};
use preview::{count, print_plan};
use sqlx::PgPool;
use std::path::Path;
use tracing::{info, warn};

/// Execution mode for apply operations
#[derive(Clone, Copy)]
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
    /// The changes were shown, not applied (dry run)
    Previewed,
    /// All changes were applied successfully
    Applied,
    /// Some destructive changes were skipped, and the rest applied
    Skipped,
    /// Destructive operations exist, not applied (require-approval mode)
    DestructiveRequired,
    /// User cancelled the operation
    Cancelled,
}

/// Main apply command entry point
pub async fn cmd_apply(
    config: &Config,
    root_dir: &Path,
    execution_mode: ExecutionMode,
    dev: &DevUrl,
    shadow: &ShadowDatabase,
) -> Result<ApplyOutcome> {
    Apply::start(config, root_dir, execution_mode, dev, shadow)
        .await?
        .run()
        .await
}

/// The dev database being kept in step with a project's schema files. No other
/// apply can work on the project while this one exists.
struct Apply<'a> {
    config: &'a Config,
    root_dir: &'a Path,
    mode: ExecutionMode,
    shadow: &'a ShadowDatabase,
    dev_pool: PgPool,
    _lock: ApplyLock,
}

impl<'a> Apply<'a> {
    async fn start(
        config: &'a Config,
        root_dir: &'a Path,
        mode: ExecutionMode,
        dev: &DevUrl,
        shadow: &'a ShadowDatabase,
    ) -> Result<Self> {
        let _lock = ApplyLock::acquire(root_dir)?;
        info!("Connecting to development database...");
        let dev_pool = connect_to_database(dev.as_str(), "development database").await?;
        Ok(Self {
            config,
            root_dir,
            mode,
            shadow,
            dev_pool,
            _lock,
        })
    }

    /// Compare the schema files with the dev database and apply the difference,
    /// starting over each time the user asks for a refresh.
    async fn run(&self) -> Result<ApplyOutcome> {
        loop {
            // The dev catalog does not depend on the shadow work, so it loads
            // while the schema files are applied.
            info!("Processing schema to shadow database and analyzing the dev database...");
            let comparison = desired_and_target(
                self.config,
                self.root_dir,
                self.shadow,
                self.load_dev_catalog(),
            )
            .await?;
            let desired = comparison.desired;

            let plan = sectionize_unmoduled(&comparison.target, &desired.catalog)?;
            let steps: Vec<_> = plan.iter().flat_map(|s| &s.steps).collect();
            if steps.is_empty() {
                println!("✅ No schema changes detected - database is up to date");
                return Ok(ApplyOutcome::NoChanges);
            }
            let sections = render_sections(&plan);
            print_plan(&steps, &sections);

            match choose(self.mode, &sections)? {
                Choice::Run(chosen) => {
                    let skipped = statement_count(&sections) - statement_count(&chosen);
                    self.execute(&chosen).await?;
                    if skipped > 0 {
                        let applied = count(statement_count(&chosen), "statement");
                        println!("✅ Applied {applied}, skipped {skipped}");
                        return Ok(ApplyOutcome::Skipped);
                    }
                    self.warn_about_remaining(&desired).await?;
                    println!("✅ Applied {}", count(steps.len(), "change"));
                    return Ok(ApplyOutcome::Applied);
                }
                Choice::Stop(outcome) => return Ok(outcome),
                Choice::Refresh => println!("🔄 Refreshing schema analysis..."),
            }
        }
    }

    async fn load_dev_catalog(&self) -> Result<Catalog> {
        Catalog::load_managed(&self.dev_pool, &ObjectFilter::from_config(self.config))
            .await
            .context("Failed to load catalog from development database")
    }

    async fn execute(&self, sections: &[RenderedSection]) -> Result<()> {
        let total = statement_count(sections);
        info!("Running {}...", count(total, "statement"));
        execute_sections(&self.dev_pool, sections, |done| {
            info!("Ran {done}/{total} statements")
        })
        .await
    }

    /// After a whole plan has run, the dev database should match the schema
    /// files. Name whatever still differs.
    async fn warn_about_remaining(&self, desired: &DesiredState) -> Result<()> {
        let dev = self.load_dev_catalog().await?;
        let dev = settle_target(self.config, self.root_dir, self.shadow, dev, desired).await?;
        for step in plan(&dev, &desired.catalog)? {
            warn!("Still differs after applying: {}", step.summary());
        }
        Ok(())
    }
}

fn statement_count(sections: &[RenderedSection]) -> usize {
    sections.iter().map(|s| s.statements.len()).sum()
}
