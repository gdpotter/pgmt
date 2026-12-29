use anyhow::{Context, Result};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions, Connection, PgPool};
use std::str::FromStr;
use std::time::Duration;
use tracing::info;
use tracing::log::LevelFilter;

/// Mask password in database URL for display
pub fn mask_url_password(url: &str) -> String {
    if !url.contains("://") {
        return url.to_string();
    }

    let parts: Vec<&str> = url.splitn(2, "://").collect();
    if parts.len() != 2 {
        return url.to_string();
    }

    let protocol = parts[0];
    let rest = parts[1];

    // Check if there's user info (user:pass@host or user@host)
    if let Some(at_pos) = rest.find('@') {
        let user_info = &rest[..at_pos];
        let host_and_path = &rest[at_pos + 1..];

        // Check if there's a password (user:pass)
        if let Some(colon_pos) = user_info.find(':') {
            let username = &user_info[..colon_pos];
            return format!("{}://{}:***@{}", protocol, username, host_and_path);
        }
    }

    url.to_string()
}

/// Pool options shared by every pgmt pool.
///
/// `test_before_acquire` is OFF: sqlx's default pings the connection on every
/// acquire, so each statement costs two round trips instead of one against a
/// remote database. pgmt runs its statements sequentially and reports failures
/// rather than retrying blindly, so a connection that died while idle should
/// surface as the query error it is instead of being silently swapped out.
fn pgmt_pool_options() -> PgPoolOptions {
    PgPoolOptions::new().test_before_acquire(false)
}

/// Connect to a database with a 5-second timeout and enriched error messages
///
/// Use this for one-shot connections where retry logic is not needed.
/// The `label` describes the database role (e.g., "development database", "target database")
/// and is included in error messages along with the masked URL.
pub async fn connect_to_database(url: &str, label: &str) -> Result<PgPool> {
    connect_with(pgmt_pool_options(), url, label).await
}

async fn connect_with(options: PgPoolOptions, url: &str, label: &str) -> Result<PgPool> {
    options
        .acquire_timeout(Duration::from_secs(5))
        .connect(url)
        .await
        .with_context(|| {
            format!(
                "Failed to connect to {} at {}",
                label,
                mask_url_password(url)
            )
        })
}

/// Connect to a database so that nothing done through the pool lasts.
///
/// The pool has a single connection, inside a transaction that is never
/// committed: Postgres rolls it back when the connection closes. A transaction
/// begun on the pool is a savepoint in that one.
pub async fn connect_for_dry_run(url: &str, label: &str) -> Result<PgPool> {
    let options = pgmt_pool_options()
        .max_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .after_connect(|conn, _| {
            Box::pin(async move {
                // Dropping the transaction would roll it back right away.
                std::mem::forget(conn.begin().await?);
                Ok(())
            })
        });
    connect_with(options, url, label).await
}

const SHADOW_CONNECT_RETRIES: u32 = 5;
const SHADOW_RETRY_DELAY: Duration = Duration::from_millis(200);

/// Connect to a shadow database, retrying while its container starts up.
///
/// Slow statements aren't logged: a whole schema file can be one statement, and
/// the log would repeat all of it.
pub async fn connect_to_shadow(url: &str) -> Result<PgPool> {
    let options = PgConnectOptions::from_str(url)
        .map_err(|e| anyhow::anyhow!("Invalid database URL: {}", e))?
        .log_slow_statements(LevelFilter::Off, Duration::ZERO);

    let mut retries = 0;
    loop {
        match pgmt_pool_options().connect_with(options.clone()).await {
            Ok(pool) => {
                info!("✅ Connected to shadow database (retries: {retries})");
                return Ok(pool);
            }
            Err(e) if retries == SHADOW_CONNECT_RETRIES => {
                return Err(anyhow::anyhow!(
                    "Failed to connect to database at {} after {} attempts: {}",
                    mask_url_password(url),
                    retries + 1,
                    e
                ));
            }
            Err(_) => {
                retries += 1;
                tokio::time::sleep(SHADOW_RETRY_DELAY).await;
            }
        }
    }
}

/// Initialize database session with proper schema context for migration execution
///
/// This sets up the PostgreSQL session with standard settings that ensure
/// consistent behavior across different environments and migration scenarios.
pub async fn initialize_database_session(pool: &PgPool) -> Result<()> {
    // Set search_path to ensure proper schema resolution
    // This is critical for migrations that don't specify schemas explicitly
    sqlx::query("SET search_path = public, pg_catalog")
        .execute(pool)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to set search_path: {}", e))?;

    sqlx::query("SET standard_conforming_strings = on")
        .execute(pool)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to set standard_conforming_strings: {}", e))?;

    // Log current session settings for debugging
    let search_path: (String,) = sqlx::query_as("SHOW search_path")
        .fetch_one(pool)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to query search_path: {}", e))?;

    info!(
        "🔧 Database session initialized with search_path: {}",
        search_path.0
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mask_url_password() {
        // URL with password
        assert_eq!(
            mask_url_password("postgres://user:secret@localhost:5432/mydb"),
            "postgres://user:***@localhost:5432/mydb"
        );

        // URL without password
        assert_eq!(
            mask_url_password("postgres://user@localhost/mydb"),
            "postgres://user@localhost/mydb"
        );

        // URL without any auth
        assert_eq!(
            mask_url_password("postgres://localhost/mydb"),
            "postgres://localhost/mydb"
        );

        // Invalid URL (no protocol)
        assert_eq!(mask_url_password("not a url"), "not a url");
    }
}
