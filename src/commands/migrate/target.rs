//! Opening the database a deploy command works on.

use crate::config::{Config, TargetUrl};
use crate::db::connection::{connect_for_dry_run, connect_to_database};
use crate::migration_tracking::{MigrationLock, ensure_tracking_tables};
use anyhow::Result;
use sqlx::PgPool;

/// Run a deploy command on its target, with pgmt's tracking tables in place.
///
/// The advisory lock is held for the whole run, so two commands never work from
/// the same tracking state. It lives on its own connection and is released
/// however the run ends.
///
/// A dry run sees the target exactly as the real run would, but none of what it
/// does lasts: see [`connect_for_dry_run`].
pub async fn with_target<T>(
    config: &Config,
    target: &TargetUrl,
    dry_run: bool,
    run: impl AsyncFnOnce(&PgPool) -> Result<T>,
) -> Result<T> {
    let tracking_table = &config.migration.tracking_table;
    let pool = if dry_run {
        connect_for_dry_run(target.as_str(), "target database").await?
    } else {
        connect_to_database(target.as_str(), "target database").await?
    };
    let lock = MigrationLock::acquire(target.as_str(), tracking_table).await?;

    let result = async {
        ensure_tracking_tables(&pool, tracking_table).await?;
        run(&pool).await
    }
    .await;

    pool.close().await;
    let released = lock.release().await;
    let value = result?;
    released?;
    if dry_run {
        println!("\nThis was a dry run: the target database was not changed.");
    }
    Ok(value)
}
