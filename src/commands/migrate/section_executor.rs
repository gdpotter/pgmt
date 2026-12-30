use crate::config::types::TrackingTable;
use crate::db::error_context::SqlErrorContext;
use crate::migration::section_parser::{
    BackoffStrategy, LockTimeoutAction, MigrationSection, RetryConfig, TransactionMode,
};
use crate::migration_tracking::section_tracking::*;
use crate::progress::SectionReporter;
use anyhow::Result;
use sqlx::PgPool;
use sqlx::postgres::{PgDatabaseError, PgQueryResult};
use std::time::{Duration, Instant};

/// Format a SQL execution error with rich PostgreSQL context (DETAIL, HINT, etc.)
fn format_section_error(error: sqlx::Error, section: &MigrationSection) -> anyhow::Error {
    let ctx = SqlErrorContext::from_sqlx_error(&error, &section.sql);
    let message = ctx.format(&section.name, &section.sql);
    match one_statement_note(&error, section) {
        Some(note) => anyhow::anyhow!("{message}\n\n{note}"),
        None => anyhow::anyhow!("{message}"),
    }
}

/// What to do about a section that failed because it holds several statements.
///
/// PostgreSQL runs statements sent together in one transaction, which is what a
/// section outside of one is there to avoid. pgmt never parses the section SQL,
/// so this goes by the error alone.
fn one_statement_note(error: &sqlx::Error, section: &MigrationSection) -> Option<String> {
    if section.mode == TransactionMode::Transactional {
        return None;
    }
    let error = error.as_database_error()?;
    let several = match error.code().as_deref() {
        // active_sql_transaction
        Some("25001") => true,
        // A syntax error, for a prepared statement with several commands.
        Some("42601") => error.message().contains("multiple commands"),
        _ => false,
    };
    several.then(|| {
        format!(
            "PostgreSQL runs the statements of a section together in one transaction, which \
             mode=\"{}\" is there to avoid. Put each statement in a section of its own.",
            section.mode.as_str()
        )
    })
}

/// Read-only probe for INVALID indexes, run only after a non-transactional
/// section has exhausted its retries.
///
/// A failed or interrupted `CREATE INDEX CONCURRENTLY` leaves an INVALID index
/// behind; the naive retry then dies with `already exists` and the user gets no
/// hint about the leftover or the fix. This query lists any invalid indexes and,
/// if there are some, returns a guidance note to append to the failure.
///
/// Design constraints (do not relax): pgmt never auto-drops the index and never
/// parses the section SQL — this is detect-and-report only. The probe must never
/// mask the original error: if the query itself fails (permissions, etc.), we
/// log at debug and return `None`, leaving the original error untouched.
async fn detect_invalid_index_guidance(pool: &PgPool) -> Option<String> {
    let rows: Vec<(String, String)> = match sqlx::query_as(
        r#"SELECT n.nspname, c.relname
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE NOT i.indisvalid
  AND n.nspname NOT IN ('pg_catalog', 'pg_toast', 'information_schema')
ORDER BY n.nspname, c.relname"#,
    )
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            tracing::debug!("invalid-index detection query failed, skipping guidance: {e}");
            return None;
        }
    };

    if rows.is_empty() {
        return None;
    }

    let qualified: Vec<String> = rows
        .iter()
        .map(|(schema, name)| format!("\"{schema}\".\"{name}\""))
        .collect();
    // Use the first invalid index's bare name in the DROP guidance example.
    let drop_name = &rows[0].1;

    Some(format!(
        "Invalid index(es) found: {}. A failed or interrupted CREATE INDEX \
CONCURRENTLY leaves an INVALID index behind, and re-running the CREATE will \
fail with 'already exists'. Before applying again, run \
`DROP INDEX CONCURRENTLY IF EXISTS {};`, or add it to the migration as a new \
non-transactional section before this one.",
        qualified.join(", "),
        drop_name
    ))
}

/// Execution mode controls retry and timeout behavior
#[derive(Debug, Clone, Copy)]
pub enum ExecutionMode {
    /// Production mode: full retry logic, timeouts, and progress tracking
    Production,
    /// Name each section and record it as done, without running its SQL. For a
    /// target opened as a dry run, where what is recorded doesn't last.
    DryRun,
    /// Validation mode: no retries or timeouts, just execute SQL
    Validation,
}

impl ExecutionMode {
    /// The mode a deploy command runs its sections in.
    pub fn deploy(dry_run: bool) -> Self {
        if dry_run {
            Self::DryRun
        } else {
            Self::Production
        }
    }
}

pub struct SectionExecutor {
    pool: PgPool,
    tracking_table: TrackingTable,
    reporter: SectionReporter,
    mode: ExecutionMode,
    /// Whether the sections being executed belong to a baseline (true) or a
    /// migration (false) — part of the section tracking key, since one version
    /// can host both.
    is_baseline: bool,
}

impl SectionExecutor {
    pub fn new(
        pool: PgPool,
        tracking_table: TrackingTable,
        reporter: SectionReporter,
        mode: ExecutionMode,
        is_baseline: bool,
    ) -> Self {
        Self {
            pool,
            tracking_table,
            reporter,
            mode,
            is_baseline,
        }
    }

    /// Execute a single section
    pub async fn execute_section(
        &mut self,
        migration_version: u64,
        section: &MigrationSection,
    ) -> Result<()> {
        // In Validation mode, skip all tracking and just execute SQL
        if matches!(self.mode, ExecutionMode::Validation) {
            return self.execute_validation(section).await;
        }

        // Check if section is already covered (for resume): completed, or
        // satisfied — a source-covered remap section whose objects are already
        // present; re-executing it would double-create.
        if get_section_status(
            &self.pool,
            &self.tracking_table,
            migration_version,
            self.is_baseline,
            &section.name,
        )
        .await?
        .is_some_and(|st| st.is_covered())
        {
            self.reporter.skip_section(&section.name);
            return Ok(());
        }

        if matches!(self.mode, ExecutionMode::DryRun) {
            println!("  Would run section '{}'", section.name);
            return record_section_complete(
                &self.pool,
                &self.tracking_table,
                migration_version,
                self.is_baseline,
                &section.name,
                None,
                0,
            )
            .await;
        }

        // An empty section is a no-op, never a driver round-trip. It has no DDL
        // to record atomically with, so it bypasses the transaction modes.
        if section.sql.trim().is_empty() {
            self.reporter
                .start_section(&section.name, section.description.as_deref());
            record_section_start(
                &self.pool,
                &self.tracking_table,
                migration_version,
                self.is_baseline,
                &section.name,
            )
            .await?;
            record_section_complete(
                &self.pool,
                &self.tracking_table,
                migration_version,
                self.is_baseline,
                &section.name,
                Some(0),
                0,
            )
            .await?;
            self.reporter
                .complete_section(&section.name, Duration::from_secs(0), Some(0));
            return Ok(());
        }

        let result = self.execute_with_retries(migration_version, section).await;

        match &result {
            Ok(_) => {}
            Err(e) => {
                self.reporter.fail_section(&section.name, e);
            }
        }

        result
    }

    /// Run a section, again if it fails and its retry settings allow it, and
    /// record how it ended.
    async fn execute_with_retries(
        &mut self,
        migration_version: u64,
        section: &MigrationSection,
    ) -> Result<()> {
        self.reporter
            .start_section(&section.name, section.description.as_deref());
        let start = Instant::now();
        record_section_start(
            &self.pool,
            &self.tracking_table,
            migration_version,
            self.is_baseline,
            &section.name,
        )
        .await?;

        let retry = section.retry_config.clone().unwrap_or_default();
        let mut attempt = 1;
        let error = loop {
            self.reporter.attempt(attempt, retry.attempts);
            let error = match self.attempt(migration_version, section, start).await? {
                Ok(rows) => {
                    self.reporter.complete_section_with_retry(
                        &section.name,
                        start.elapsed(),
                        Some(rows as usize),
                        attempt,
                        retry.attempts,
                    );
                    return Ok(());
                }
                Err(error) => error,
            };

            let lock_timeout = classify_timeout_error(&error) == Some(TimeoutKind::Lock);
            let may_retry = !lock_timeout || retry.on_lock_timeout == LockTimeoutAction::Retry;
            if attempt >= retry.attempts || !may_retry {
                break error;
            }
            let delay = calculate_retry_delay(&retry, attempt);
            self.reporter.retry(attempt, &error, lock_timeout, delay);
            tokio::time::sleep(delay).await;
            attempt += 1;
        };

        // A failed CREATE INDEX CONCURRENTLY leaves an invalid index behind,
        // which has to be dropped by hand. In a transaction there can't be one.
        let guidance = match section.mode {
            TransactionMode::Transactional => None,
            TransactionMode::NonTransactional | TransactionMode::Autocommit => {
                detect_invalid_index_guidance(&self.pool).await
            }
        };
        let with_guidance = |message: String| match &guidance {
            Some(note) => format!("{message}\n\n{note}"),
            None => message,
        };
        record_section_failed(
            &self.pool,
            &self.tracking_table,
            migration_version,
            self.is_baseline,
            &section.name,
            &with_guidance(error.to_string()),
        )
        .await?;

        let error = format_section_error(error, section);
        Err(match guidance {
            Some(_) => anyhow::anyhow!(with_guidance(error.to_string())),
            None => error,
        })
    }

    /// Run a section's SQL once and record it as completed, returning the rows it
    /// affected. The inner error is the section's own, which can be retried.
    async fn attempt(
        &self,
        migration_version: u64,
        section: &MigrationSection,
        start: Instant,
    ) -> Result<sqlx::Result<i64>> {
        if section.mode == TransactionMode::Transactional {
            return self
                .attempt_in_transaction(migration_version, section, start)
                .await;
        }
        let rows = match self.run_outside_transaction(section).await {
            Ok(result) => result.rows_affected() as i64,
            Err(error) => return Ok(Err(error)),
        };
        record_section_complete(
            &self.pool,
            &self.tracking_table,
            migration_version,
            self.is_baseline,
            &section.name,
            Some(rows),
            start.elapsed().as_millis() as i64,
        )
        .await?;
        Ok(Ok(rows))
    }

    async fn attempt_in_transaction(
        &self,
        migration_version: u64,
        section: &MigrationSection,
        start: Instant,
    ) -> Result<sqlx::Result<i64>> {
        let mut tx = self.pool.begin().await?;
        for timeout in timeouts(section) {
            sqlx::query(sqlx::AssertSqlSafe(format!("SET LOCAL {timeout}")))
                .execute(&mut *tx)
                .await?;
        }

        // Sent as it is, since a section can hold several statements.
        use sqlx::Executor;
        let rows = match tx.execute(sqlx::AssertSqlSafe(section.sql.clone())).await {
            Ok(result) => result.rows_affected() as i64,
            Err(error) => {
                // The section's own error is the one to report.
                tx.rollback().await.ok();
                return Ok(Err(error));
            }
        };

        // Record completion inside the section's transaction, before commit, so
        // the `completed` tracking row and the section's DDL commit atomically:
        // a crash can never leave the DDL applied with the row stuck at
        // `running`. The recorded duration excludes the commit itself, which is
        // an acceptable trade for the closed crash window.
        record_section_complete(
            &mut *tx,
            &self.tracking_table,
            migration_version,
            self.is_baseline,
            &section.name,
            Some(rows),
            start.elapsed().as_millis() as i64,
        )
        .await?;

        // PostgreSQL can refuse the commit, as it does for a deferred constraint
        // that doesn't hold. If the connection broke instead, the section may
        // have been committed, so it is neither retried nor recorded as failed.
        match tx.commit().await {
            Ok(()) => Ok(Ok(rows)),
            Err(error) if error.as_database_error().is_some() => Ok(Err(error)),
            Err(error) => Err(error.into()),
        }
    }

    /// Run a section's SQL outside of a transaction, under its timeouts.
    ///
    /// The timeouts are settings of a connection, so the SQL has to run on the
    /// one they were set on, and they are taken back before the pool can hand it
    /// to another section.
    async fn run_outside_transaction(
        &self,
        section: &MigrationSection,
    ) -> sqlx::Result<PgQueryResult> {
        let mut connection = self.pool.acquire().await?;
        for timeout in timeouts(section) {
            sqlx::query(sqlx::AssertSqlSafe(format!("SET {timeout}")))
                .execute(&mut *connection)
                .await?;
        }

        let result = execute_without_transaction(&mut *connection, section).await;

        for reset in ["RESET statement_timeout", "RESET lock_timeout"] {
            // A section that broke the connection fails here too. Its own error
            // is the one to report.
            if let Err(e) = sqlx::query(reset).execute(&mut *connection).await
                && result.is_ok()
            {
                return Err(e);
            }
        }
        result
    }

    /// Execute section in validation mode (no retries, no timeouts, no tracking)
    async fn execute_validation(&mut self, section: &MigrationSection) -> Result<()> {
        use sqlx::Executor;
        match section.mode {
            TransactionMode::Transactional => {
                let mut tx = self.pool.begin().await?;
                tx.execute(sqlx::AssertSqlSafe(section.sql.clone()))
                    .await
                    .map_err(|e| format_section_error(e, section))?;
                tx.commit().await?;
            }
            TransactionMode::NonTransactional | TransactionMode::Autocommit => {
                execute_without_transaction(&self.pool, section)
                    .await
                    .map_err(|e| format_section_error(e, section))?;
            }
        };

        Ok(())
    }
}

/// A section's timeouts, as assignments for `SET`.
fn timeouts(section: &MigrationSection) -> Vec<String> {
    let mut timeouts = vec![format!(
        "statement_timeout = '{}'",
        section.timeout.as_millis()
    )];
    if let Some(lock_timeout) = section.lock_timeout {
        timeouts.push(format!("lock_timeout = '{}'", lock_timeout.as_millis()));
    }
    timeouts
}

/// Send a section's SQL without a transaction around it.
///
/// Several statements sent at once share an implicit transaction. An autocommit
/// section promises that each commits on its own, so it is prepared, which
/// PostgreSQL refuses for more than one.
async fn execute_without_transaction(
    executor: impl sqlx::PgExecutor<'_>,
    section: &MigrationSection,
) -> sqlx::Result<PgQueryResult> {
    let sql = sqlx::AssertSqlSafe(section.sql.clone());
    if section.mode == TransactionMode::Autocommit {
        sqlx::query(sql).execute(executor).await
    } else {
        sqlx::raw_sql(sql).execute(executor).await
    }
}

/// PostgreSQL error classification for timeout errors
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeoutKind {
    /// Lock not available (error code 55P03)
    Lock,
    /// Query/statement cancelled (error code 57014)
    Statement,
}

/// Classify a timeout error using PostgreSQL error codes
fn classify_timeout_error(error: &sqlx::Error) -> Option<TimeoutKind> {
    if let Some(db_error) = error.as_database_error()
        && let Some(pg_error) = db_error.try_downcast_ref::<PgDatabaseError>()
    {
        return match pg_error.code() {
            "55P03" => Some(TimeoutKind::Lock),
            "57014" => Some(TimeoutKind::Statement),
            _ => None,
        };
    }
    None
}

/// Calculate retry delay with optional exponential backoff
fn calculate_retry_delay(config: &RetryConfig, attempt: u32) -> Duration {
    match config.backoff {
        BackoffStrategy::None => config.delay,
        BackoffStrategy::Exponential => {
            let multiplier = 2_u64.pow(attempt.saturating_sub(1));
            config.delay.saturating_mul(multiplier.min(32) as u32) // Cap at 32x
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_timeout_error_non_database_errors() {
        // Non-database errors should return None
        let config_error = sqlx::Error::Configuration("statement timeout".into());
        assert_eq!(classify_timeout_error(&config_error), None);

        let other_error = sqlx::Error::Configuration("lock not available".into());
        assert_eq!(classify_timeout_error(&other_error), None);

        let syntax_error = sqlx::Error::Configuration("invalid syntax".into());
        assert_eq!(classify_timeout_error(&syntax_error), None);
    }

    #[test]
    fn test_calculate_retry_delay_none() {
        let config = RetryConfig {
            attempts: 5,
            delay: Duration::from_secs(2),
            backoff: BackoffStrategy::None,
            on_lock_timeout: LockTimeoutAction::Retry,
        };

        assert_eq!(calculate_retry_delay(&config, 1), Duration::from_secs(2));
        assert_eq!(calculate_retry_delay(&config, 2), Duration::from_secs(2));
        assert_eq!(calculate_retry_delay(&config, 5), Duration::from_secs(2));
    }

    #[test]
    fn test_calculate_retry_delay_exponential() {
        let config = RetryConfig {
            attempts: 5,
            delay: Duration::from_secs(1),
            backoff: BackoffStrategy::Exponential,
            on_lock_timeout: LockTimeoutAction::Retry,
        };

        assert_eq!(calculate_retry_delay(&config, 1), Duration::from_secs(1)); // 2^0 = 1
        assert_eq!(calculate_retry_delay(&config, 2), Duration::from_secs(2)); // 2^1 = 2
        assert_eq!(calculate_retry_delay(&config, 3), Duration::from_secs(4)); // 2^2 = 4
        assert_eq!(calculate_retry_delay(&config, 4), Duration::from_secs(8)); // 2^3 = 8
        assert_eq!(calculate_retry_delay(&config, 5), Duration::from_secs(16)); // 2^4 = 16
    }

    #[test]
    fn test_calculate_retry_delay_exponential_capped() {
        let config = RetryConfig {
            attempts: 10,
            delay: Duration::from_secs(1),
            backoff: BackoffStrategy::Exponential,
            on_lock_timeout: LockTimeoutAction::Retry,
        };

        // Should cap at 32x
        assert_eq!(calculate_retry_delay(&config, 6), Duration::from_secs(32)); // 2^5 = 32
        assert_eq!(calculate_retry_delay(&config, 7), Duration::from_secs(32)); // Capped
        assert_eq!(calculate_retry_delay(&config, 10), Duration::from_secs(32)); // Capped
    }
}
