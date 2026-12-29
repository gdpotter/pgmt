use crate::helpers::harness::PgTestInstance;
use anyhow::{Context, Result};
use assert_cmd::Command;
use std::fs;
use std::path::PathBuf;
use tempfile::TempDir;
use uuid::Uuid;

/// Modern CLI test helper that combines assert_cmd and expectrl for comprehensive testing
pub struct CliTestHelper {
    pub temp_dir: TempDir,
    pub project_root: PathBuf,
    pub pg_instance: PgTestInstance,
    pub dev_database_url: String,
    pub shadow_database_url: String,
    dev_db_name: String,
    shadow_db_name: String,
    /// Extra databases created by [`CliTestHelper::create_extra_database`],
    /// dropped alongside dev and shadow. Behind a mutex because the helper is
    /// handed to tests by shared reference.
    extra_db_names: std::sync::Mutex<Vec<String>>,
}

impl CliTestHelper {
    /// Create a new CLI test environment with temporary project and databases
    pub async fn new() -> Self {
        // Load .env file for test environment configuration
        dotenvy::dotenv().ok();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let project_root = temp_dir.path().to_path_buf();

        let pg_instance = PgTestInstance::new().await;

        // Create two separate database names for dev and shadow
        let _port = pg_instance.get_host_port();
        let dev_db_name = format!("test_dev_{}", Uuid::new_v4().simple());
        let shadow_db_name = format!("test_shadow_{}", Uuid::new_v4().simple());

        // Create the databases manually using the PostgreSQL instance
        let base_pool = sqlx::PgPool::connect(&pg_instance.base_url)
            .await
            .expect("Failed to connect to postgres");

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE \"{}\"",
            dev_db_name
        )))
        .execute(&base_pool)
        .await
        .expect("Failed to create dev database");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE \"{}\"",
            shadow_db_name
        )))
        .execute(&base_pool)
        .await
        .expect("Failed to create shadow database");

        base_pool.close().await;

        let dev_database_url = if let Some(last_slash) = pg_instance.base_url.rfind('/') {
            format!("{}/{}", &pg_instance.base_url[..last_slash], dev_db_name)
        } else {
            format!("{}/{}", pg_instance.base_url, dev_db_name)
        };
        let shadow_database_url = if let Some(last_slash) = pg_instance.base_url.rfind('/') {
            format!("{}/{}", &pg_instance.base_url[..last_slash], shadow_db_name)
        } else {
            format!("{}/{}", pg_instance.base_url, shadow_db_name)
        };

        Self {
            temp_dir,
            project_root,
            pg_instance,
            dev_database_url,
            shadow_database_url,
            dev_db_name,
            shadow_db_name,
            extra_db_names: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Drop every database this helper created — dev, shadow, and any extra
    /// target. Leaked databases are never reclaimed on the test server, so a
    /// helper must take its own with it.
    pub async fn cleanup(&self) {
        let base_url = self.pg_instance.base_url.clone();
        let mut names = vec![self.dev_db_name.clone(), self.shadow_db_name.clone()];
        names.extend(self.extra_db_names.lock().unwrap().iter().cloned());

        // Best effort, with a per-drop budget: one shared timeout would be
        // consumed by the first slow drop and strand every database after it.
        let budget = std::time::Duration::from_secs(5);
        let connect = tokio::time::timeout(budget, sqlx::PgPool::connect(&base_url));
        if let Ok(Ok(pool)) = connect.await {
            for name in names {
                let drop_db = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
                    name
                )))
                .execute(&pool);
                let _ = tokio::time::timeout(budget, drop_db).await;
            }
            pool.close().await;
        }
    }

    /// Initialize a pgmt project structure
    pub fn init_project(&self) -> Result<()> {
        // Create project directories
        fs::create_dir_all(self.project_root.join("schema"))?;
        fs::create_dir_all(self.project_root.join("migrations"))?;
        fs::create_dir_all(self.project_root.join("schema_baselines"))?;

        // Create pgmt.yaml config file with new structured format
        let config_content = format!(
            r#"databases:
  dev_url: {}
  shadow:
    auto: false
    url: {}

directories:
  schema_dir: schema/
  migrations_dir: migrations/
  baselines_dir: schema_baselines/
  roles_file: roles.sql

objects:
  include:
    schemas: []
    tables: []
  exclude:
    schemas: ["pg_*", "information_schema"]
    tables: []
  comments: true
  grants: true
  triggers: true
  extensions: true

migration:
  validate_baseline_consistency: true
  create_baselines_by_default: false
"#,
            self.dev_database_url, self.shadow_database_url
        );

        fs::write(self.project_root.join("pgmt.yaml"), config_content)?;

        Ok(())
    }

    /// Create a command for non-interactive CLI testing using assert_cmd
    /// This is the preferred method for testing straightforward commands
    pub fn command(&self) -> Command {
        let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("pgmt");
        cmd.current_dir(&self.project_root);
        cmd
    }

    /// Run a deploy command (`migrate apply` or `migrate provision`) that must
    /// be refused, as a dry run and then for real. Both have to refuse it with
    /// the same words.
    pub fn refused_deploy(&self, command: &str, args: &[&str]) -> assert_cmd::assert::Assert {
        let run = |extra: &[&str]| {
            let target = ["--target-url", &self.dev_database_url];
            let mut cmd = self.command();
            cmd.args(["migrate", command]).args(target).args(args);
            cmd.args(extra).assert().failure()
        };
        let stderr = |assert: &assert_cmd::assert::Assert| {
            String::from_utf8_lossy(&assert.get_output().stderr).into_owned()
        };
        let preview = run(&["--dry-run"]);
        let real = run(&[]);
        assert_eq!(stderr(&preview), stderr(&real));
        real
    }

    /// Create an interactive session for testing prompts using expectrl
    /// Use this for commands that require user input
    #[cfg(not(windows))]
    pub async fn interactive_command(&self, args: &[&str]) -> Result<expectrl::session::OsSession> {
        use std::process::Command;

        // Use the pre-built binary instead of cargo run for better reliability
        let binary_path = env!("CARGO_BIN_EXE_pgmt");

        let mut cmd = Command::new(binary_path);
        cmd.args(args).current_dir(&self.project_root);

        // Use Session::spawn with Command
        let mut session = expectrl::Session::spawn(cmd)?;
        session.set_expect_timeout(Some(std::time::Duration::from_secs(30)));
        Ok(session)
    }

    /// Write a schema file to the project
    pub fn write_schema_file(&self, filename: &str, content: &str) -> Result<()> {
        let schema_path = self.project_root.join("schema").join(filename);
        if let Some(parent) = schema_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(schema_path, content)?;
        Ok(())
    }

    /// Write a roles.sql file to the project root
    pub fn write_roles_file(&self, content: &str) -> Result<()> {
        fs::write(self.project_root.join("roles.sql"), content)?;
        Ok(())
    }

    /// Write multiple schema files at once
    pub fn write_schema_files(&self, files: &[(&str, &str)]) -> Result<()> {
        for (filename, content) in files {
            self.write_schema_file(filename, content)?;
        }
        Ok(())
    }

    /// Get the path to the migrations directory
    pub fn migrations_dir(&self) -> PathBuf {
        self.project_root.join("migrations")
    }

    /// Get the path to the baselines directory
    pub fn baselines_dir(&self) -> PathBuf {
        self.project_root.join("schema_baselines")
    }

    /// List all migration files
    pub fn list_migration_files(&self) -> Result<Vec<String>> {
        let migrations_dir = self.migrations_dir();
        if !migrations_dir.exists() {
            return Ok(vec![]);
        }

        let mut files = Vec::new();
        for entry in fs::read_dir(migrations_dir)? {
            let entry = entry?;
            if let Some(filename) = entry.file_name().to_str()
                && filename.ends_with(".sql")
            {
                files.push(filename.to_string());
            }
        }
        files.sort();
        Ok(files)
    }

    /// List all baseline files
    pub fn list_baseline_files(&self) -> Result<Vec<String>> {
        let baselines_dir = self.baselines_dir();
        if !baselines_dir.exists() {
            return Ok(vec![]);
        }

        let mut files = Vec::new();
        for entry in fs::read_dir(baselines_dir)? {
            let entry = entry?;
            if let Some(filename) = entry.file_name().to_str()
                && filename.ends_with(".sql")
            {
                files.push(filename.to_string());
            }
        }
        files.sort();
        Ok(files)
    }

    /// Read the content of a migration file
    pub fn read_migration_file(&self, filename: &str) -> Result<String> {
        let path = self.migrations_dir().join(filename);
        fs::read_to_string(path).context("Failed to read migration file")
    }

    /// Write a migration file directly (for testing scenarios with existing migrations)
    pub fn write_migration_file(&self, filename: &str, content: &str) -> Result<()> {
        let migrations_dir = self.migrations_dir();
        fs::create_dir_all(&migrations_dir)?;
        let path = migrations_dir.join(filename);
        fs::write(path, content).context("Failed to write migration file")
    }

    /// Create an additional empty database on the same instance and return its
    /// connection URL. Used to test target-vs-dev routing (the extra DB stands
    /// in for a deployment target distinct from dev). It is registered for
    /// cleanup, so it is dropped with the helper's own databases.
    pub async fn create_extra_database(&self) -> Result<String> {
        let name = format!("test_target_{}", Uuid::new_v4().simple());
        let base_pool = sqlx::PgPool::connect(&self.pg_instance.base_url).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{}\"", name)))
            .execute(&base_pool)
            .await?;
        base_pool.close().await;
        self.extra_db_names.lock().unwrap().push(name.clone());
        let url = if let Some(last_slash) = self.pg_instance.base_url.rfind('/') {
            format!("{}/{}", &self.pg_instance.base_url[..last_slash], name)
        } else {
            format!("{}/{}", self.pg_instance.base_url, name)
        };
        Ok(url)
    }

    /// Read the content of a baseline file
    pub fn read_baseline_file(&self, filename: &str) -> Result<String> {
        let path = self.baselines_dir().join(filename);
        fs::read_to_string(path).context("Failed to read baseline file")
    }

    /// Connect to the dev database and return a connection pool
    pub async fn connect_to_dev_db(&self) -> Result<sqlx::PgPool> {
        sqlx::PgPool::connect(&self.dev_database_url)
            .await
            .context("Failed to connect to dev database")
    }

    /// Connect to the shadow database and return a connection pool
    pub async fn connect_to_shadow_db(&self) -> Result<sqlx::PgPool> {
        sqlx::PgPool::connect(&self.shadow_database_url)
            .await
            .context("Failed to connect to shadow database")
    }

    /// Verify that a table exists in the dev database
    pub async fn table_exists_in_dev(&self, schema: &str, table: &str) -> Result<bool> {
        let pool = self.connect_to_dev_db().await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)"
        )
        .bind(schema)
        .bind(table)
        .fetch_one(&pool)
        .await?;
        pool.close().await;
        Ok(exists)
    }

    /// Seed a section tracking row's status directly, simulating a post-crash
    /// state that can't be produced black-box. When setting a non-completed
    /// status (e.g. `running`), `completed_at` is cleared so the row looks like
    /// a section that started but never recorded completion.
    pub async fn seed_section_status(
        &self,
        migration_version: i64,
        section_name: &str,
        status: &str,
    ) -> Result<()> {
        let pool = self.connect_to_dev_db().await?;
        sqlx::query(
            "UPDATE public.pgmt_migrations_sections
             SET status = $1,
                 completed_at = CASE WHEN $1 = 'completed' THEN completed_at ELSE NULL END
             WHERE migration_version = $2 AND section_name = $3",
        )
        .bind(status)
        .bind(migration_version)
        .bind(section_name)
        .execute(&pool)
        .await?;
        pool.close().await;
        Ok(())
    }

    /// Read a section tracking row's `(status, last_error)`.
    pub async fn section_row_in_dev(
        &self,
        migration_version: i64,
        section_name: &str,
    ) -> Result<Option<(String, Option<String>)>> {
        let pool = self.connect_to_dev_db().await?;
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT status, last_error FROM public.pgmt_migrations_sections
             WHERE migration_version = $1 AND section_name = $2",
        )
        .bind(migration_version)
        .bind(section_name)
        .fetch_optional(&pool)
        .await?;
        pool.close().await;
        Ok(row)
    }

    /// Get the comment on a table in the dev database
    pub async fn get_table_comment_in_dev(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<String>> {
        let pool = self.connect_to_dev_db().await?;
        let comment: Option<Option<String>> = sqlx::query_scalar(
            "SELECT obj_description(c.oid) FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relname = $2",
        )
        .bind(schema)
        .bind(table)
        .fetch_optional(&pool)
        .await?;
        pool.close().await;
        Ok(comment.flatten())
    }
}

/// A three-module `modules:` block (core, billing→core, analytics→core) that
/// several module CLI test files share.
pub const THREE_MODULES_YAML: &str = r#"
modules:
  core:
    paths: ["schema/core/**"]
  billing:
    paths: ["schema/billing/**"]
    depends_on: [core]
  analytics:
    paths: ["schema/analytics/**"]
    depends_on: [core]
"#;

/// Append a `modules:` block to the project's pgmt.yaml (enabling the feature).
pub fn enable_modules(helper: &CliTestHelper, yaml: &str) -> Result<()> {
    let config_path = helper.project_root.join("pgmt.yaml");
    let mut config = std::fs::read_to_string(&config_path)?;
    config.push_str(yaml);
    std::fs::write(config_path, config)?;
    Ok(())
}

/// Write the schema files matching [`THREE_MODULES_YAML`]: core.users, plus
/// billing.invoices and analytics.events FK-referencing it.
pub fn write_three_module_schema(helper: &CliTestHelper) -> Result<()> {
    helper.write_schema_file(
        "core/users.sql",
        "CREATE TABLE users (id SERIAL PRIMARY KEY);",
    )?;
    helper.write_schema_file(
        "billing/invoices.sql",
        "-- require: core/users.sql\n\
         CREATE TABLE invoices (id SERIAL PRIMARY KEY, user_id INT REFERENCES users(id));",
    )?;
    helper.write_schema_file(
        "analytics/events.sql",
        "-- require: core/users.sql\n\
         CREATE TABLE events (id SERIAL PRIMARY KEY, user_id INT REFERENCES users(id));",
    )?;
    Ok(())
}

/// The registration checksum for the named section of a migration/baseline SQL
/// file (raw header + body, exactly as `apply` stores it).
pub fn section_checksum(file_sql: &str, name: &str) -> String {
    let sections =
        pgmt::migration::parse_migration_sections(std::path::Path::new("m.sql"), file_sql).unwrap();
    let section = sections
        .iter()
        .find(|s| s.name == name)
        .expect("section present");
    pgmt::migration_tracking::calculate_checksum(&section.checksum_content())
}

/// Distinct migration versions are timestamps: force the wall clock forward
/// (>1s) between generation calls so the next `migrate new` gets a new version.
pub fn next_version_tick() {
    std::thread::sleep(std::time::Duration::from_millis(1100));
}

/// Run a CLI test with automatic database cleanup
///
/// This is the idiomatic pattern for CLI testing with guaranteed cleanup.
/// Similar to `with_test_db` for database tests.
///
/// # Example
/// ```
/// #[tokio::test]
/// async fn test_migrate_new() -> Result<()> {
///     with_cli_helper(async |helper| {
///         helper.init_project()?;
///         helper.command()
///             .args(&["migrate", "new", "test"])
///             .assert()
///             .success();
///         Ok(())
///     }).await
/// }
/// ```
pub async fn with_cli_helper<F, R>(test_fn: F) -> R
where
    F: std::ops::AsyncFnOnce(&CliTestHelper) -> R,
{
    let helper = CliTestHelper::new().await;
    let result = test_fn(&helper).await;
    helper.cleanup().await;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_cli_helper_setup() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Verify project structure was created
            assert!(helper.project_root.join("pgmt.yaml").exists());
            assert!(helper.project_root.join("schema").exists());
            assert!(helper.project_root.join("migrations").exists());
            assert!(helper.project_root.join("schema_baselines").exists());

            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_command_creation() -> Result<()> {
        with_cli_helper(async |helper| {
            helper.init_project()?;

            // Test that we can create a command
            let mut cmd = helper.command();
            cmd.arg("--help");

            Ok(())
        })
        .await
    }
}
