use crate::helpers::harness::{PgTestInstance, TestDatabase};
use crate::helpers::in_use::still_in_use;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::settings::Settings;
use pgmt::db::plan_executor::{execute_sections, render_sections};
use pgmt::diff::operations::{MigrationStep, SqlRenderer};
use pgmt::diff::{PlannedStep, plan};
use pgmt::modules::sectionize_unmoduled;
use pgmt::schema_ops::settle;
use std::collections::BTreeSet;

/// Assert that a database the plan was applied to needs no further migration:
/// planning from its catalog to the desired one yields no steps. pgmt emits
/// server-rendered text (`pg_get_viewdef`, `pg_get_expr`, ...) and the server
/// re-parses it, so a rendering that does not reproduce itself on re-parse
/// shows up here as a diff that would recur on every run.
pub fn assert_converged(applied: &Catalog, desired: &Catalog) -> Result<()> {
    let residual = plan(applied, desired)?;
    if !residual.is_empty() {
        let sql: Vec<String> = residual
            .iter()
            .flat_map(|step| step.to_sql())
            .map(|rendered| rendered.sql)
            .collect();
        panic!(
            "applying the plan did not converge; re-planning still yields {} step(s):\n{}",
            residual.len(),
            sql.join("\n")
        );
    }
    Ok(())
}

/// Constraints, indexes and other settings as PostgreSQL has them, without the
/// casts and parentheses, which move when an expression is printed and parsed
/// again. PostgreSQL numbers the parts of a foreign key to a partitioned table as
/// it makes them, so they are without their names.
///
/// `assert_converged` can't notice a setting that pgmt doesn't look at, since it
/// asks pgmt's own diff.
pub async fn definitions(pool: &sqlx::PgPool) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        r"SELECT regexp_replace(definition, '::[a-z ]+(\[\])?|[()]', '', 'g')
            FROM (
              SELECT format('%s: %s', CASE WHEN whole.oid IS NULL THEN c.conname END,
                            pg_get_constraintdef(c.oid))
                FROM pg_constraint c
                LEFT JOIN pg_constraint whole
                  ON whole.oid = c.conparentid AND whole.conrelid = c.conrelid
               WHERE c.conrelid >= 16384 AND c.contype <> 'n'
              UNION ALL
              SELECT pg_get_indexdef(i.indexrelid)
                FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid
               WHERE t.oid >= 16384 AND t.relkind <> 't'
              UNION ALL
              SELECT format('%s.%s: %s', t.relname, a.attname, a.attgenerated)
                FROM pg_attribute a JOIN pg_class t ON t.oid = a.attrelid
               WHERE t.oid >= 16384 AND t.relkind = 'r'
                 AND a.attnum > 0 AND NOT a.attisdropped
              UNION ALL
              SELECT format('%s: %s %s', c.relname, format_type(seqtypid, NULL),
                            to_jsonb(s) - 'seqrelid' - 'seqtypid')
                FROM pg_sequence s JOIN pg_class c ON c.oid = s.seqrelid
               WHERE c.oid >= 16384
              UNION ALL
              SELECT format('%s: %s', tgname, tgenabled) FROM pg_trigger WHERE NOT tgisinternal
              UNION ALL
              SELECT format('%s: %s', relname, relpersistence)
                FROM pg_class WHERE oid >= 16384 AND relkind = 'r'
              UNION ALL
              SELECT format('%s%s: %s', t.relname, CASE WHEN o.oid <> t.oid THEN ' toast' END, option)
                FROM pg_class t JOIN pg_class o ON o.oid IN (t.oid, t.reltoastrelid),
                     unnest(o.reloptions) AS option
               WHERE t.oid >= 16384 AND t.relkind = 'r'
              UNION ALL
              SELECT format('%s: %s', extname, extnamespace::regnamespace) FROM pg_extension
              UNION ALL
              SELECT format('%s: %s = %s', v.relname, o.option_name,
                            CASE WHEN o.option_name = 'check_option' THEN o.option_value
                                 ELSE o.option_value::boolean::text END)
                FROM pg_class v, pg_options_to_table(v.reloptions) o
               WHERE v.oid >= 16384 AND v.relkind = 'v'
            ) AS printed (definition)
           ORDER BY 1",
    )
    .fetch_all(pool)
    .await?)
}

/// What PostgreSQL has, read without pgmt's catalogs.
struct PostgresState {
    definitions: Vec<String>,
    settings: Settings,
}

impl PostgresState {
    async fn load(pool: &sqlx::PgPool) -> Result<Self> {
        Ok(Self {
            definitions: definitions(pool).await?,
            settings: Settings::load(pool).await?,
        })
    }

    /// `how` is how pgmt got the database to this state.
    fn assert_same_as(&self, wanted: &Self, how: &str) {
        assert_eq!(
            self.definitions, wanted.definitions,
            "PostgreSQL has something else than the target after {how} it"
        );
        // It only means something for a CHECK, which the catalogs compare. A key
        // that a table got as a partition differs in it once detached.
        let lost = |from: &Settings, to: &Settings| -> Vec<_> {
            let mut lost = from.lost_in(to);
            lost.retain(|lost| lost.setting != "pg_constraint.connoinherit");
            lost
        };
        let left_out = lost(&wanted.settings, &self.settings);
        assert_eq!(left_out, [], "{how} it left this out");
        let left_behind = lost(&self.settings, &wanted.settings);
        assert_eq!(left_behind, [], "{how} it left this behind");
    }
}

/// Helper for migration tests that eliminates boilerplate setup
pub struct MigrationTestHelper {
    pg: PgTestInstance,
}

impl MigrationTestHelper {
    pub async fn new() -> Self {
        Self {
            pg: PgTestInstance::new().await,
        }
    }

    /// Set up initial and target databases for migration testing
    pub async fn setup_migration_test(&self) -> (TestDatabase, TestDatabase) {
        let initial_db = self.pg.create_test_database().await;
        let target_db = self.pg.create_test_database().await;
        (initial_db, target_db)
    }

    /// Run the full migration pipeline (`diff::plan`: diff → cascade → order).
    pub async fn run_migration_pipeline(
        &self,
        initial_catalog: &Catalog,
        target_catalog: &Catalog,
    ) -> Result<Vec<MigrationStep>> {
        plan(initial_catalog, target_catalog)
    }

    /// Execute migration steps on a database
    pub async fn execute_migration(
        &self,
        db: &TestDatabase,
        steps: &[MigrationStep],
    ) -> Result<()> {
        for step in steps {
            let sql_list = step.to_sql();
            for rendered in sql_list {
                db.execute(&rendered.sql).await;
            }
        }
        Ok(())
    }

    /// Execute migration steps on a database until one fails, returning that
    /// failure's database error. `None` means every step applied.
    pub async fn apply_error(&self, db: &TestDatabase, steps: &[MigrationStep]) -> Option<String> {
        use sqlx::Executor;
        for step in steps {
            for rendered in step.to_sql() {
                if let Err(e) = db
                    .pool()
                    .execute(sqlx::AssertSqlSafe(rendered.sql.clone()))
                    .await
                {
                    return Some(e.to_string());
                }
            }
        }
        None
    }

    /// Complete end-to-end migration test with clear 3-vector approach:
    /// 1. Setup initial and target databases with provided SQL
    /// 2. Load catalogs, settling the target as the CLI settles its desired state
    /// 3. Run migration pipeline
    /// 4. Apply migration to the initial database, one transaction per section
    /// 5. Verify final state matches target: re-planning yields nothing, and
    ///    PostgreSQL has the same after migrating to it and after creating it
    /// 6. Return migration steps for additional assertions
    pub async fn run_migration_test<F>(
        &self,
        both_dbs_sql: &[&str],     // SQL to run on both initial and target DBs
        initial_only_sql: &[&str], // Additional SQL to run only on initial DB
        target_only_sql: &[&str],  // Additional SQL to run only on target DB
        verification: F,
    ) -> Result<Vec<MigrationStep>>
    where
        F: FnOnce(&[MigrationStep], &Catalog) -> Result<()>,
    {
        // Setup databases
        let (initial_db, target_db) = self.setup_migration_test().await;

        // Apply common SQL to both databases
        for sql in both_dbs_sql {
            initial_db.execute(sql).await;
            target_db.execute(sql).await;
        }

        // Apply initial-only SQL to initial database
        for sql in initial_only_sql {
            initial_db.execute(sql).await;
        }

        // Apply target-only SQL to target database
        for sql in target_only_sql {
            target_db.execute(sql).await;
        }

        // Load catalogs. The target is settled the way the CLI settles its
        // desired state, so the plan aims at what the server makes of pgmt's
        // rendering rather than at the source SQL.
        // Catalog loading sets the session search_path. Keep the fixture pool
        // unchanged for migration execution.
        let catalog_pool = sqlx::PgPool::connect(&initial_db.url()).await?;
        let initial_catalog = Catalog::load_unfiltered(&catalog_pool).await;
        catalog_pool.close().await;
        let initial_catalog = initial_catalog?;
        let settle_db = self.pg.create_test_database().await;
        let target_catalog = settle(
            settle_db.pool(),
            &Catalog::load_unfiltered(target_db.pool()).await?,
            async |pool| Catalog::load_unfiltered(pool).await,
        )
        .await?
        .catalog;

        // Run migration pipeline, sectioned as a migration file would be
        let sections = sectionize_unmoduled(&initial_catalog, &target_catalog)?;
        let steps: Vec<MigrationStep> = sections
            .iter()
            .flat_map(|section| section.steps.iter().cloned())
            .collect();

        // Each section in one transaction, as `pgmt apply` and `migrate apply`
        // run it, so a statement that needs an earlier one committed fails
        // here as it would there.
        execute_sections(initial_db.pool(), &render_sections(&sections), |_| {}).await?;

        // PostgreSQL took the plan, so nothing it dropped was in use.
        let in_use = still_in_use(&steps, &initial_catalog, &target_catalog);
        assert!(in_use.is_empty(), "false alarm: {in_use:#?}");

        // Verify final state
        let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
        assert_converged(&final_catalog, &target_catalog)?;
        let wanted = PostgresState::load(target_db.pool()).await?;
        let applied = PostgresState::load(initial_db.pool()).await?;
        applied.assert_same_as(&wanted, "migrating");
        // Settling created the target in an empty database.
        let created = PostgresState::load(settle_db.pool()).await?;
        created.assert_same_as(&wanted, "creating");
        verification(&steps, &final_catalog)?;

        // Cleanup test databases
        initial_db.cleanup().await;
        target_db.cleanup().await;
        settle_db.cleanup().await;

        Ok(steps)
    }
}

impl MigrationTestHelper {
    pub fn new_sync() -> Self {
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(Self::new())
    }

    /// Get the PostgreSQL major version number (e.g., 13, 14, 15, 16, 17, 18)
    pub async fn pg_major_version(&self) -> u32 {
        let db = self.pg.create_test_database().await;
        let version: (String,) = sqlx::query_as("SHOW server_version")
            .fetch_one(db.pool())
            .await
            .unwrap();
        db.cleanup().await;
        version
            .0
            .split('.')
            .next()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    }

    /// Test with access to the raw catalogs for validation testing.
    /// Similar to run_migration_test but passes catalogs to verification function
    /// instead of running the migration pipeline.
    pub async fn run_catalogs_test<F>(
        &self,
        both_dbs_sql: &[&str],
        initial_only_sql: &[&str],
        target_only_sql: &[&str],
        verification: F,
    ) -> Result<()>
    where
        F: FnOnce(Catalog, Catalog) -> Result<()>,
    {
        // Setup databases
        let (initial_db, target_db) = self.setup_migration_test().await;

        // Apply common SQL to both databases
        for sql in both_dbs_sql {
            initial_db.execute(sql).await;
            target_db.execute(sql).await;
        }

        // Apply initial-only SQL to initial database
        for sql in initial_only_sql {
            initial_db.execute(sql).await;
        }

        // Apply target-only SQL to target database
        for sql in target_only_sql {
            target_db.execute(sql).await;
        }

        // Load catalogs
        let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
        let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

        // Run verification with catalogs
        let result = verification(initial_catalog, target_catalog);

        // Cleanup test databases
        initial_db.cleanup().await;
        target_db.cleanup().await;

        result
    }
}

/// The steps in the order furthest from the planned one that their dependencies
/// allow. It works unless one is missing, which the planned order can hide by
/// being right anyway.
pub fn reordered(planned: &[PlannedStep]) -> Vec<&MigrationStep> {
    let mut left: BTreeSet<usize> = (0..planned.len()).collect();
    let mut steps = Vec::new();
    while let Some(next) = left.iter().rev().copied().find(|&i| {
        let mut dependencies = planned[i].deps.iter();
        dependencies.all(|dependency| !left.contains(dependency))
    }) {
        left.remove(&next);
        steps.push(&planned[next].step);
    }
    steps
}
