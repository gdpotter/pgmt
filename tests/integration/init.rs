use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::commands::init::import::ImportSource;
use pgmt::commands::init::{BaselineCreationConfig, InitOptions, ObjectManagementConfig};
use pgmt::config::types::{Directories, Objects, ShadowDatabase, ShadowResetMode};
use pgmt::db::schema_processor::SchemaProcessor;
use pgmt::prompts::ShadowDatabaseInput;
use pgmt::schema_generator::{SchemaGenerator, SchemaGeneratorConfig};
use std::fs;
use std::path::PathBuf;
use tempfile::TempDir;

use crate::fixtures::init_test_schemas::create_comprehensive_schema;
use crate::helpers::docker::with_docker_cleanup;
use crate::helpers::harness::with_test_db;

/// The test database itself as the shadow, cleaned before each use.
fn same_database(url: &str) -> ShadowDatabase {
    ShadowDatabase::Url {
        url: url.to_string(),
        reset: ShadowResetMode::Clean,
    }
}

// Integration tests for the init command end-to-end workflow
// These tests validate the complete init process including:
// - Project structure creation
// - Configuration file generation
// - Schema import from various sources
// - Co-located file organization
// - Database catalog loading and validation
// - Context-aware object management

/// Helper to create default InitOptions for testing
fn test_init_options(project_dir: PathBuf) -> InitOptions {
    let dir_defaults = Directories::default();
    InitOptions {
        project_dir,
        dev_database_url: "postgres://localhost/test".to_string(),
        shadow_config: ShadowDatabaseInput::Auto,
        shadow_pg_version: None,
        detected_pg_version: None,
        schema_dir: PathBuf::from("schema"),
        migrations_dir: dir_defaults.migrations,
        baselines_dir: dir_defaults.baselines,
        import_source: None,
        object_config: ObjectManagementConfig::default(),
        baseline_config: BaselineCreationConfig::default(),
        tracking_table: pgmt::config::types::TrackingTable::default(),
        roles_file: None,
        objects: Default::default(),
        substrate_exclusions: Vec::new(),
    }
}

#[tokio::test]
async fn test_init_workflow_minimal_setup() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test_minimal".to_string();

    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    assert!(project_path.exists());
    assert!(project_path.join("schema").exists());
    assert!(project_path.join("schema/tables").exists());
    assert!(project_path.join("schema/views").exists());
    assert!(project_path.join("schema/functions").exists());
    assert!(project_path.join("migrations").exists());
    assert!(project_path.join("schema_baselines").exists());

    let config_path = project_path.join("pgmt.yaml");
    assert!(config_path.exists());

    let config_content = fs::read_to_string(config_path)?;
    assert!(config_content.contains("dev_url: postgres://localhost/test_minimal"));
    assert!(config_content.contains("auto: true"));
    assert!(config_content.contains("schema_dir: schema"));
    // Toggle fields (comments, grants, triggers, extensions) are no longer written to config
    // Schema files are now the source of truth for object management

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_custom_configuration() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://user:pass@localhost:5432/custom_db".to_string();
    options.shadow_config =
        ShadowDatabaseInput::Manual("postgres://localhost/custom_shadow".to_string());
    options.schema_dir = PathBuf::from("db_schema");
    options.object_config = ObjectManagementConfig {
        comments: false,
        grants: true,
        triggers: false,
        extensions: true,
    };

    // Execute the init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Verify custom schema directory structure
    assert!(project_path.join("db_schema").exists());
    assert!(project_path.join("db_schema/tables").exists());
    assert!(project_path.join("db_schema/views").exists());
    assert!(project_path.join("db_schema/functions").exists());

    // Verify custom configuration
    let config_content = fs::read_to_string(project_path.join("pgmt.yaml"))?;
    assert!(config_content.contains("dev_url: postgres://user:pass@localhost:5432/custom_db"));
    assert!(config_content.contains("auto: false"));
    assert!(config_content.contains("url: postgres://localhost/custom_shadow"));
    assert!(config_content.contains("schema_dir: db_schema"));
    // Toggle fields are no longer written to config file
    // ObjectManagementConfig is only used during init import phase

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_with_sql_file_import() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    // Create a test SQL file to import
    let sql_file = temp_dir.path().join("existing_schema.sql");
    let sql_content = r#"
-- Sample SQL file for import testing
CREATE SCHEMA app;

CREATE TYPE app.priority AS ENUM ('low', 'medium', 'high');

CREATE TABLE app.users (
    id SERIAL PRIMARY KEY,
    email TEXT UNIQUE NOT NULL,
    priority app.priority DEFAULT 'medium'
);

CREATE VIEW app.active_users AS
SELECT id, email FROM app.users WHERE priority != 'low';

CREATE FUNCTION app.get_user_count()
RETURNS INTEGER AS $$
    SELECT COUNT(*) FROM app.users;
$$ LANGUAGE SQL;

CREATE INDEX idx_users_email ON app.users (email);

COMMENT ON TABLE app.users IS 'User accounts table';
COMMENT ON COLUMN app.users.email IS 'User email address';
"#;
    fs::write(&sql_file, sql_content)?;

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test_import".to_string();
    options.import_source = Some(ImportSource::SqlFile(sql_file));

    // Execute init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // For this test, we verify the structure was created
    // The actual SQL import would require database connectivity
    // which is tested separately in database integration tests

    // Verify basic structure
    assert!(project_path.join("schema").exists());
    assert!(project_path.join("pgmt.yaml").exists());

    // Verify import source was properly configured
    // (The actual import logic would be tested with a real database)

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_with_directory_import() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    // Create a test directory structure to import
    let import_dir = temp_dir.path().join("existing_migrations");
    fs::create_dir_all(&import_dir)?;

    // Create some test SQL files in alphabetical order
    fs::write(
        import_dir.join("001_schemas.sql"),
        "CREATE SCHEMA auth;\nCREATE SCHEMA billing;",
    )?;
    fs::write(
        import_dir.join("002_types.sql"),
        "CREATE TYPE auth.role AS ENUM ('user', 'admin');",
    )?;
    fs::write(
        import_dir.join("003_tables.sql"),
        "CREATE TABLE auth.users (id SERIAL, role auth.role);",
    )?;
    fs::write(
        import_dir.join("004_indexes.sql"),
        "CREATE INDEX idx_users_role ON auth.users (role);",
    )?;

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test_dir_import".to_string();
    options.import_source = Some(ImportSource::Directory(import_dir.clone()));

    // Execute init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Test the enhanced SQL file discovery functionality
    let discovered_files = pgmt::db::sql_executor::discover_sql_files_ordered(&import_dir)?;
    assert_eq!(discovered_files.len(), 4);

    // Verify files are in alphabetical order
    let file_names: Vec<String> = discovered_files
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().to_string())
        .collect();

    assert_eq!(
        file_names,
        vec![
            "001_schemas.sql",
            "002_types.sql",
            "003_tables.sql",
            "004_indexes.sql"
        ]
    );

    // Verify project structure was created
    assert!(project_path.join("schema").exists());
    assert!(project_path.join("pgmt.yaml").exists());

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_with_prisma_style_migrations() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    // Create Prisma-style migration directory structure
    let prisma_migrations = temp_dir.path().join("prisma/migrations");

    let migration1 = prisma_migrations.join("20231201120000_init");
    let migration2 = prisma_migrations.join("20231201130000_add_users");
    let migration3 = prisma_migrations.join("20231201140000_add_indexes");

    fs::create_dir_all(&migration1)?;
    fs::create_dir_all(&migration2)?;
    fs::create_dir_all(&migration3)?;

    fs::write(migration1.join("migration.sql"), "CREATE SCHEMA app;")?;
    fs::write(
        migration2.join("migration.sql"),
        "CREATE TABLE app.users (id SERIAL PRIMARY KEY, email TEXT);",
    )?;
    fs::write(
        migration3.join("migration.sql"),
        "CREATE INDEX idx_users_email ON app.users (email);",
    )?;

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test_prisma_import".to_string();
    options.import_source = Some(ImportSource::Directory(prisma_migrations.clone()));

    // Execute init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Test enhanced discovery with Prisma structure
    let discovered_files = pgmt::db::sql_executor::discover_sql_files_ordered(&prisma_migrations)?;
    assert_eq!(discovered_files.len(), 3);

    // Verify chronological ordering by timestamp
    let file_paths: Vec<String> = discovered_files
        .iter()
        .map(|p| p.to_string_lossy().to_string())
        .collect();

    assert!(file_paths[0].contains("20231201120000_init"));
    assert!(file_paths[1].contains("20231201130000_add_users"));
    assert!(file_paths[2].contains("20231201140000_add_indexes"));

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_with_mixed_migration_structure() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    // Create complex mixed migration structure
    let migrations_dir = temp_dir.path().join("db/migrations");
    fs::create_dir_all(&migrations_dir)?;

    // Direct SQL files
    fs::write(
        migrations_dir.join("V1__initial_schema.sql"),
        "CREATE SCHEMA app;",
    )?;
    fs::write(
        migrations_dir.join("V4__final_changes.sql"),
        "ALTER TABLE app.users ADD COLUMN created_at TIMESTAMP;",
    )?;

    // Timestamped directories (Prisma-style)
    let migration2 = migrations_dir.join("20231201130000_add_users");
    fs::create_dir_all(&migration2)?;
    fs::write(
        migration2.join("migration.sql"),
        "CREATE TABLE app.users (id SERIAL PRIMARY KEY);",
    )?;

    // Rails-style directory
    let migration3 = migrations_dir.join("003_add_indexes");
    fs::create_dir_all(&migration3)?;
    fs::write(
        migration3.join("up.sql"),
        "CREATE INDEX idx_users_id ON app.users (id);",
    )?;
    fs::write(migration3.join("down.sql"), "DROP INDEX idx_users_id;")?;

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test_mixed_import".to_string();
    options.import_source = Some(ImportSource::Directory(migrations_dir.clone()));

    // Execute init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Test discovery of mixed structure
    let discovered_files = pgmt::db::sql_executor::discover_sql_files_ordered(&migrations_dir)?;
    assert_eq!(discovered_files.len(), 5); // V1, V4, migration.sql, up.sql, down.sql

    let file_names: Vec<String> = discovered_files
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().to_string())
        .collect();

    assert!(file_names.contains(&"V1__initial_schema.sql".to_string()));
    assert!(file_names.contains(&"V4__final_changes.sql".to_string()));
    assert!(file_names.contains(&"migration.sql".to_string()));
    assert!(file_names.contains(&"up.sql".to_string()));
    assert!(file_names.contains(&"down.sql".to_string()));

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_with_empty_migration_directory() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    // Create empty migration directory
    let empty_migrations = temp_dir.path().join("empty_migrations");
    fs::create_dir_all(&empty_migrations)?;

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test_empty_import".to_string();
    options.import_source = Some(ImportSource::Directory(empty_migrations.clone()));

    // Execute init workflow - should succeed even with empty directory
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Test discovery with empty directory (should warn but not fail)
    let discovered_files = pgmt::db::sql_executor::discover_sql_files_ordered(&empty_migrations)?;
    assert_eq!(discovered_files.len(), 0);

    // Project should still be created successfully
    assert!(project_path.join("schema").exists());
    assert!(project_path.join("pgmt.yaml").exists());

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_preserves_existing_gitignore() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();
    fs::create_dir_all(&project_path)?;

    // Pre-create a .gitignore with existing content
    let existing_gitignore_content =
        "# Existing project gitignore\n*.log\ntarget/\nnode_modules/\n";
    fs::write(project_path.join(".gitignore"), existing_gitignore_content)?;

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test_preserve".to_string();

    // Execute init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Verify that existing .gitignore was preserved
    let final_gitignore_content = fs::read_to_string(project_path.join(".gitignore"))?;
    assert_eq!(final_gitignore_content, existing_gitignore_content);

    // Verify other directories were still created
    assert!(project_path.join("schema").exists());
    assert!(project_path.join("migrations").exists());
    assert!(project_path.join("pgmt.yaml").exists());

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_nested_project_directory() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir
        .path()
        .join("level1")
        .join("level2")
        .join("my_project");

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test_nested".to_string();
    options.schema_dir = PathBuf::from("db_structure");

    // Execute init workflow - should create nested directories
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Verify nested structure was created
    assert!(project_path.exists());
    assert!(project_path.join("db_structure").exists());
    assert!(project_path.join("db_structure/tables").exists());
    assert!(project_path.join("db_structure/views").exists());
    assert!(project_path.join("db_structure/functions").exists());
    assert!(project_path.join("migrations").exists());
    assert!(project_path.join("schema_baselines").exists());
    assert!(project_path.join("pgmt.yaml").exists());

    Ok(())
}

#[tokio::test]
async fn test_init_workflow_error_handling() -> Result<()> {
    // Test error handling for various invalid scenarios

    // Test 1: Invalid project directory (read-only parent)
    if cfg!(unix) {
        let temp_dir = TempDir::new()?;
        let readonly_dir = temp_dir.path().join("readonly");
        fs::create_dir_all(&readonly_dir)?;

        // Make directory read-only
        let mut perms = fs::metadata(&readonly_dir)?.permissions();
        perms.set_readonly(true);
        fs::set_permissions(&readonly_dir, perms)?;

        let invalid_project = readonly_dir.join("should_fail");
        let mut options = test_init_options(invalid_project);
        options.dev_database_url = "postgres://localhost/test".to_string();

        // This should fail gracefully
        let result = pgmt::commands::init::project::create_project_structure(&options);
        assert!(result.is_err());
    }

    // Test 2: Invalid import source (non-existent file)
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().join("test_project");
    let non_existent_file = temp_dir.path().join("does_not_exist.sql");

    let mut options = test_init_options(project_path.clone());
    options.dev_database_url = "postgres://localhost/test".to_string();
    options.import_source = Some(ImportSource::SqlFile(non_existent_file));

    // Project structure creation should still work
    let result = pgmt::commands::init::project::create_project_structure(&options);
    assert!(result.is_ok());

    // But importing the non-existent file would fail in the import step
    // (This would be caught in the actual import logic)

    Ok(())
}

// ============================================================================
// Database Integration Tests
// ============================================================================
// The following tests require a live PostgreSQL database and test:
// - Catalog loading from database
// - Schema generation from catalog
// - Object counting for context-aware prompts
// - Dependency tracking
// ============================================================================

#[tokio::test]
async fn test_init_catalog_loading_for_validation() -> Result<()> {
    with_test_db(async |db| {
        // Create a simple, valid schema
        db.execute(
            r#"
            CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                created_at TIMESTAMP DEFAULT NOW()
            );

            CREATE INDEX idx_users_email ON users (email);

            CREATE VIEW active_users AS
            SELECT id, email FROM users WHERE email IS NOT NULL;

            COMMENT ON TABLE users IS 'User accounts';
            "#,
        )
        .await;

        // TEST: Catalog loading works correctly for init validation
        let catalog = pgmt::catalog::Catalog::load_unfiltered(db.pool()).await?;

        // Verify catalog has expected objects for validation
        assert_eq!(catalog.tables.len(), 1, "Should have 1 table");
        assert_eq!(catalog.indexes.len(), 1, "Should have 1 index");
        assert_eq!(catalog.views.len(), 1, "Should have 1 view");

        // Verify comment was captured
        let users_table = catalog.tables.iter().find(|t| t.name == "users");
        assert!(users_table.is_some(), "users table should exist");
        assert_eq!(
            users_table.unwrap().comment.as_deref(),
            Some("User accounts"),
            "Table comment should be captured"
        );

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_init_schema_generation_from_catalog() -> Result<()> {
    with_test_db(async |db| {
        // Create schema with multiple object types
        db.execute(
            r#"
            CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

            CREATE TABLE users (
                id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                email TEXT UNIQUE NOT NULL
            );

            CREATE TABLE posts (
                id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                user_id UUID REFERENCES users(id),
                title TEXT NOT NULL
            );

            CREATE INDEX idx_posts_user_id ON posts (user_id);

            CREATE VIEW user_post_count AS
            SELECT u.id, u.email, COUNT(p.id) as post_count
            FROM users u
            LEFT JOIN posts p ON p.user_id = u.id
            GROUP BY u.id, u.email;
            "#,
        )
        .await;

        // Load catalog
        let catalog = pgmt::catalog::Catalog::load_unfiltered(db.pool()).await?;

        // TEST: Schema generator can create files from catalog
        let temp_dir = TempDir::new()?;
        let schema_path = temp_dir.path().join("schema");

        let generator = pgmt::schema_generator::SchemaGenerator::new(
            catalog,
            schema_path.clone(),
            pgmt::schema_generator::SchemaGeneratorConfig {
                include_comments: true,
                include_grants: true,
                include_triggers: true,
                include_extensions: true,
            },
        );

        generator.generate_files()?;

        // Verify schema files were generated
        // Extensions are written to a single file, not a directory
        assert!(
            schema_path.join("extensions.sql").exists(),
            "extensions.sql file should exist"
        );
        assert!(
            schema_path.join("tables").exists(),
            "Tables directory should exist"
        );
        assert!(
            schema_path.join("views").exists(),
            "Views directory should exist"
        );

        // Verify extensions.sql has content
        let extensions_content = std::fs::read_to_string(schema_path.join("extensions.sql"))?;
        assert!(
            extensions_content.contains("uuid-ossp"),
            "extensions.sql should contain uuid-ossp"
        );

        let table_files: Vec<_> = std::fs::read_dir(schema_path.join("tables"))?
            .filter_map(|e| e.ok())
            .collect();
        assert_eq!(table_files.len(), 2, "Should have 2 table files");

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_init_object_counting_for_context_prompts() -> Result<()> {
    with_test_db(async |db| {
        // Create database with various object types for counting
        db.execute(
            r#"
            CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
            CREATE EXTENSION IF NOT EXISTS "pgcrypto";

            CREATE TABLE users (id SERIAL PRIMARY KEY, email TEXT);
            CREATE TABLE posts (id SERIAL PRIMARY KEY, user_id INT);
            CREATE TABLE comments (id SERIAL PRIMARY KEY, post_id INT);

            COMMENT ON TABLE users IS 'User accounts';
            COMMENT ON TABLE posts IS 'User posts';

            CREATE OR REPLACE FUNCTION trigger_set_timestamp()
            RETURNS TRIGGER AS $$
            BEGIN
                NEW.updated_at = NOW();
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;

            ALTER TABLE users ADD COLUMN updated_at TIMESTAMP;

            CREATE TRIGGER update_timestamp
            BEFORE UPDATE ON users
            FOR EACH ROW
            EXECUTE FUNCTION trigger_set_timestamp();

            GRANT SELECT ON users TO PUBLIC;
            GRANT INSERT ON posts TO PUBLIC;
            "#,
        )
        .await;

        // Load catalog
        let catalog = pgmt::catalog::Catalog::load_unfiltered(db.pool()).await?;

        // TEST: Verify object counts for context-aware prompts
        assert_eq!(catalog.tables.len(), 3, "Should have 3 tables");
        assert!(
            catalog.extensions.len() >= 2,
            "Should have at least 2 extensions"
        );

        // Count commentable objects (for context-aware prompt)
        let comment_count = catalog
            .tables
            .iter()
            .filter(|t| t.comment.is_some())
            .count();
        assert_eq!(comment_count, 2, "Should have 2 tables with comments");

        // Verify triggers exist (for context-aware prompt)
        assert!(
            !catalog.triggers.is_empty(),
            "Should have at least 1 trigger"
        );

        // Verify functions exist
        assert!(
            !catalog.functions.is_empty(),
            "Should have at least 1 function (trigger_set_timestamp)"
        );

        // Verify grants exist (for context-aware prompt)
        assert!(catalog.grants.len() >= 2, "Should have at least 2 grants");

        // TEST: These counts would be shown in context-aware prompts like:
        // - Comments (3 commentable objects)
        // - Grants (2+ permissions)
        // - Triggers (1+ triggers)
        // - Extensions (2+ extensions)

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_init_handles_complex_dependencies() -> Result<()> {
    with_test_db(async |db| {
        // Create schema with dependencies that need proper ordering
        db.execute(
            r#"
            -- Extension first
            CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

            -- Custom type
            CREATE TYPE priority AS ENUM ('low', 'medium', 'high');

            -- Table using custom type
            CREATE TABLE tasks (
                id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                title TEXT NOT NULL,
                priority priority DEFAULT 'medium'
            );

            -- View depending on table
            CREATE VIEW high_priority_tasks AS
            SELECT id, title FROM tasks WHERE priority = 'high';

            -- Function depending on table
            CREATE FUNCTION count_high_priority_tasks()
            RETURNS INTEGER AS $$
                SELECT COUNT(*)::INTEGER FROM high_priority_tasks;
            $$ LANGUAGE SQL;
            "#,
        )
        .await;

        // Load catalog
        let catalog = pgmt::catalog::Catalog::load_unfiltered(db.pool()).await?;

        // TEST: Verify dependency tracking
        assert!(!catalog.extensions.is_empty(), "Should have extension");
        assert_eq!(catalog.types.len(), 1, "Should have 1 custom type");
        assert_eq!(catalog.tables.len(), 1, "Should have 1 table");
        assert_eq!(catalog.views.len(), 1, "Should have 1 view");
        assert!(
            !catalog.functions.is_empty(),
            "Should have at least 1 function"
        );

        // Verify the custom type is captured
        let priority_type = catalog.types.iter().find(|t| t.name == "priority");
        assert!(priority_type.is_some(), "priority type should exist");

        // TEST: When generating schema files, these dependencies should be
        // properly ordered: extension → type → table → view → function

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_init_empty_database_has_no_objects() -> Result<()> {
    with_test_db(async |db| {
        // TEST: Empty database (only system objects)
        let catalog = pgmt::catalog::Catalog::load_unfiltered(db.pool()).await?;

        // Verify empty catalog (system objects are filtered out)
        assert_eq!(catalog.tables.len(), 0, "Should have no user tables");
        assert_eq!(catalog.views.len(), 0, "Should have no user views");
        assert_eq!(catalog.types.len(), 0, "Should have no user types");
        assert_eq!(catalog.triggers.len(), 0, "Should have no user triggers");
        assert_eq!(catalog.grants.len(), 0, "Should have no user grants");

        // This represents a new project scenario where no baseline is needed

        Ok(())
    })
    .await
}

/// Test that SQL file import applies roles.sql before the schema file
/// This ensures GRANT statements in the schema don't fail due to missing roles
#[tokio::test]
async fn test_init_sql_file_import_with_roles() -> Result<()> {
    use pgmt::commands::init::import::import_schema;

    let temp_dir = TempDir::new()?;

    // Create a roles.sql file with a unique role name
    // Uses DO block for idempotency (same pattern as other tests)
    let roles_file = temp_dir.path().join("roles.sql");
    fs::write(
        &roles_file,
        r#"-- Roles for import test
DO $$ BEGIN CREATE ROLE import_test_role; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;"#,
    )?;

    // Create a schema.sql file with a table and GRANT to that role
    let schema_file = temp_dir.path().join("schema.sql");
    fs::write(
        &schema_file,
        r#"-- Schema with grants that require roles.sql
CREATE TABLE import_test_items (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL
);

GRANT SELECT ON import_test_items TO import_test_role;
"#,
    )?;

    // Import the schema with the roles file
    // This should apply roles.sql BEFORE schema.sql, allowing the GRANT to succeed
    let catalog = with_docker_cleanup(import_schema(
        ImportSource::SqlFile(schema_file),
        &ShadowDatabase::Auto,
        Some(roles_file.as_path()),
        &pgmt::config::types::Objects::default(),
    ))
    .await?;

    // Verify the import succeeded and catalog contains expected objects
    assert_eq!(catalog.tables.len(), 1, "Should have 1 table");
    assert_eq!(
        catalog.tables[0].name, "import_test_items",
        "Table should be import_test_items"
    );

    // Verify the grant was captured (this proves the role existed when GRANT ran)
    assert!(
        !catalog.grants.is_empty(),
        "Should have grants (proves roles.sql was applied first)"
    );
    let has_import_test_grant = catalog.grants.iter().any(|g| {
        matches!(&g.grantee, pgmt::catalog::grant::GranteeType::Role(name) if name == "import_test_role")
    });
    assert!(
        has_import_test_grant,
        "Should have grant to import_test_role"
    );

    Ok(())
}

/// Test that custom migrations_dir and baselines_dir are correctly persisted to config
#[tokio::test]
async fn test_init_workflow_custom_directories() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    let mut options = test_init_options(project_path.clone());
    options.migrations_dir = "db/migrations".to_string();
    options.baselines_dir = "db/baselines".to_string();
    options.schema_dir = PathBuf::from("db/schema");

    // Execute init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Verify custom directories were created
    assert!(
        project_path.join("db/migrations").exists(),
        "Custom migrations_dir should be created"
    );
    assert!(
        project_path.join("db/baselines").exists(),
        "Custom baselines_dir should be created"
    );
    assert!(
        project_path.join("db/schema").exists(),
        "Custom schema_dir should be created"
    );
    assert!(
        project_path.join("db/schema/tables").exists(),
        "Schema subdirectories should be created"
    );

    // Verify config contains custom directory paths
    let config_content = fs::read_to_string(project_path.join("pgmt.yaml"))?;
    assert!(
        config_content.contains("migrations_dir: db/migrations"),
        "Config should contain custom migrations_dir"
    );
    assert!(
        config_content.contains("baselines_dir: db/baselines"),
        "Config should contain custom baselines_dir"
    );
    assert!(
        config_content.contains("schema_dir: db/schema"),
        "Config should contain custom schema_dir"
    );

    Ok(())
}

/// Test that detected PostgreSQL version is persisted in config
#[tokio::test]
async fn test_init_workflow_detected_pg_version() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    let mut options = test_init_options(project_path.clone());
    options.detected_pg_version = Some("15.4".to_string());

    // Execute init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Verify config contains detected version (should be converted to major version)
    let config_content = fs::read_to_string(project_path.join("pgmt.yaml"))?;
    let parsed: pgmt::config::types::ConfigInput = serde_norway::from_str(&config_content)?;
    let docker = parsed
        .databases
        .and_then(|d| d.shadow)
        .and_then(|s| s.docker)
        .expect("shadow.docker should be present");
    assert_eq!(
        docker.version.as_deref(),
        Some("15"),
        "Config should contain detected pg version (major only): {}",
        config_content
    );
    // Should not have auto: true when version is detected
    assert!(
        !config_content.contains("auto: true"),
        "Config should not have auto: true when version is detected"
    );

    Ok(())
}

/// Test that schema generation includes REVOKE statements when default privileges are revoked
/// This tests the full init workflow: DB with revoked defaults → schema files with REVOKE
/// Also verifies that explicit grants to other roles are preserved alongside the REVOKE
#[tokio::test]
async fn test_init_schema_generation_includes_revoke_for_revoked_defaults() -> Result<()> {
    with_test_db(async |db| {
        // Create a role, a function, revoke PUBLIC EXECUTE, and grant to the role
        db.execute(
            r#"
            DO $$ BEGIN CREATE ROLE app_executor; EXCEPTION WHEN duplicate_object THEN NULL; END $$;

            CREATE FUNCTION revoked_public_func()
            RETURNS INT AS $$ SELECT 42; $$ LANGUAGE SQL;

            -- Revoke the default PUBLIC EXECUTE privilege
            REVOKE EXECUTE ON FUNCTION revoked_public_func() FROM PUBLIC;

            -- Grant EXECUTE to a specific role
            GRANT EXECUTE ON FUNCTION revoked_public_func() TO app_executor;
            "#,
        )
        .await;

        // Load catalog from the database
        let catalog = pgmt::catalog::Catalog::load_unfiltered(db.pool()).await?;

        // Generate schema files
        let temp_dir = TempDir::new()?;
        let schema_path = temp_dir.path().join("schema");

        let generator = pgmt::schema_generator::SchemaGenerator::new(
            catalog,
            schema_path.clone(),
            pgmt::schema_generator::SchemaGeneratorConfig {
                include_comments: true,
                include_grants: true,
                include_triggers: true,
                include_extensions: true,
            },
        );

        generator.generate_files()?;

        // Find the function file and check its contents
        let function_file = schema_path.join("functions/revoked_public_func.sql");
        assert!(
            function_file.exists(),
            "Function file should exist at {:?}",
            function_file
        );

        let function_content = std::fs::read_to_string(&function_file)?;

        // Verify all 3 statements are present:
        // 1. CREATE FUNCTION
        assert!(
            function_content.contains("CREATE FUNCTION")
                || function_content.contains("CREATE OR REPLACE FUNCTION"),
            "Function file should contain CREATE FUNCTION.\nActual content:\n{}",
            function_content
        );

        // 2. REVOKE EXECUTE FROM PUBLIC (because default was revoked)
        assert!(
            function_content.contains("REVOKE")
                && function_content.contains("EXECUTE")
                && function_content.contains("PUBLIC"),
            "Function file should contain REVOKE EXECUTE ... FROM PUBLIC statement.\nActual content:\n{}",
            function_content
        );

        // 3. GRANT EXECUTE TO app_executor
        assert!(
            function_content.contains("GRANT")
                && function_content.contains("EXECUTE")
                && function_content.contains("app_executor"),
            "Function file should contain GRANT EXECUTE ... TO app_executor statement.\nActual content:\n{}",
            function_content
        );

        // Verify ordering: CREATE FUNCTION must come before REVOKE and GRANT
        let create_pos = function_content
            .find("CREATE")
            .expect("CREATE not found");
        let revoke_pos = function_content
            .find("REVOKE")
            .expect("REVOKE not found");
        let grant_pos = function_content
            .find("GRANT EXECUTE")
            .expect("GRANT not found");

        assert!(
            create_pos < revoke_pos,
            "CREATE FUNCTION should come before REVOKE.\nActual content:\n{}",
            function_content
        );
        assert!(
            create_pos < grant_pos,
            "CREATE FUNCTION should come before GRANT.\nActual content:\n{}",
            function_content
        );

        Ok(())
    })
    .await
}

/// Test that explicit shadow_pg_version takes precedence over detected_pg_version
#[tokio::test]
async fn test_init_workflow_explicit_pg_version_precedence() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let project_path = temp_dir.path().to_path_buf();

    let mut options = test_init_options(project_path.clone());
    options.shadow_pg_version = Some("16".to_string()); // Explicit CLI arg
    options.detected_pg_version = Some("15.4".to_string()); // From dev DB

    // Execute init workflow
    pgmt::commands::init::project::create_project_structure(&options)?;
    pgmt::commands::init::project::generate_config_file(&options, None, &options.project_dir)?;

    // Verify config uses explicit version (16), not detected (15)
    let config_content = fs::read_to_string(project_path.join("pgmt.yaml"))?;
    let parsed: pgmt::config::types::ConfigInput = serde_norway::from_str(&config_content)?;
    let docker = parsed
        .databases
        .and_then(|d| d.shadow)
        .and_then(|s| s.docker)
        .expect("shadow.docker should be present");
    assert_eq!(
        docker.version.as_deref(),
        Some("16"),
        "Config should use explicit version (16), not detected (15): {}",
        config_content
    );

    Ok(())
}

/// Test comprehensive schema import covering ALL pgmt-supported object types
/// This test verifies that init can properly import and generate schema files for
/// object types not typically tested together: domains, composite types, procedures,
/// aggregates, policies, exclusion constraints, generated columns, and GIN indexes.
#[tokio::test]
async fn test_init_comprehensive_schema_import() -> Result<()> {
    with_test_db(async |db| {
        // Create database with ALL pgmt-supported object types
        let schema_sql = create_comprehensive_schema();
        db.execute(&schema_sql).await;

        // Load catalog
        let catalog = pgmt::catalog::Catalog::load_unfiltered(db.pool()).await?;

        // Verify comprehensive coverage
        assert!(
            !catalog.extensions.is_empty(),
            "Should have extensions (uuid-ossp, pgcrypto, btree_gist)"
        );
        assert!(!catalog.schemas.is_empty(), "Should have custom schemas");
        assert!(
            !catalog.types.is_empty(),
            "Should have custom types (enums)"
        );
        assert!(!catalog.domains.is_empty(), "Should have domains");
        assert!(!catalog.tables.is_empty(), "Should have tables");
        assert!(!catalog.views.is_empty(), "Should have views");
        assert!(
            !catalog.functions.is_empty(),
            "Should have functions/procedures"
        );
        assert!(!catalog.sequences.is_empty(), "Should have sequences");
        assert!(
            !catalog.indexes.is_empty(),
            "Should have indexes (including GIN)"
        );
        assert!(
            !catalog.constraints.is_empty(),
            "Should have constraints (including exclusion)"
        );
        assert!(!catalog.triggers.is_empty(), "Should have triggers");
        assert!(!catalog.grants.is_empty(), "Should have grants");

        // TEST: Generate schema files from catalog
        let temp_dir = TempDir::new()?;
        let schema_path = temp_dir.path().join("schema");

        let generator = pgmt::schema_generator::SchemaGenerator::new(
            catalog,
            schema_path.clone(),
            pgmt::schema_generator::SchemaGeneratorConfig {
                include_comments: true,
                include_grants: true,
                include_triggers: true,
                include_extensions: true,
            },
        );

        generator.generate_files()?;

        // Verify directories for previously untested object types were created
        let auth_schema_dir = schema_path.join("auth");
        let billing_schema_dir = schema_path.join("billing");
        let analytics_schema_dir = schema_path.join("analytics");

        // Verify domains directory exists (not tested in other init tests)
        assert!(
            auth_schema_dir.join("domains").exists() || billing_schema_dir.join("domains").exists(),
            "Should have domains/ directory for domain types"
        );

        // Verify types directory has content (composite types + enums)
        assert!(
            auth_schema_dir.join("types").exists(),
            "Should have types/ directory"
        );

        // Verify functions directory (includes procedures)
        assert!(
            auth_schema_dir.join("functions").exists()
                || billing_schema_dir.join("functions").exists()
                || analytics_schema_dir.join("functions").exists(),
            "Should have functions/ directory with functions and procedures"
        );

        // Verify tables directory has content (with policies, exclusion constraints, generated columns)
        assert!(
            auth_schema_dir.join("tables").exists()
                && billing_schema_dir.join("tables").exists()
                && analytics_schema_dir.join("tables").exists(),
            "Should have tables/ directories in all schemas"
        );

        // Read a table file to verify it contains indexes (including GIN), constraints, etc.
        let users_table = std::fs::read_to_string(auth_schema_dir.join("tables/users.sql"))?;
        assert!(
            users_table.contains("CREATE TABLE"),
            "Table file should contain CREATE TABLE"
        );

        // Read invoices table to verify generated column and exclusion constraint
        let invoices_table =
            std::fs::read_to_string(billing_schema_dir.join("tables/invoices.sql"))?;
        assert!(
            invoices_table.contains("GENERATED ALWAYS AS"),
            "Should have generated column in invoices table"
        );

        // Verify extensions file exists
        assert!(
            schema_path.join("extensions.sql").exists(),
            "Should have extensions.sql file"
        );

        let extensions_content = std::fs::read_to_string(schema_path.join("extensions.sql"))?;
        assert!(
            extensions_content.contains("uuid-ossp"),
            "extensions.sql should contain uuid-ossp"
        );
        assert!(
            extensions_content.contains("pgcrypto"),
            "extensions.sql should contain pgcrypto"
        );
        assert!(
            extensions_content.contains("btree_gist"),
            "extensions.sql should contain btree_gist (required for exclusion constraints)"
        );

        Ok(())
    })
    .await
}

/// What belongs to an object is written to its file, and the files build the
/// same schema again.
#[tokio::test]
async fn test_generated_files_keep_each_object_together() -> Result<()> {
    with_test_db(async |db| {
        for sql in [
            "CREATE SCHEMA app",
            "CREATE TYPE app.status AS ENUM ('on', 'off')",
            "CREATE TYPE app.span AS RANGE (subtype = int)",
            "CREATE DOMAIN app.amount AS int CHECK (VALUE > 0)",
            "CREATE TABLE app.t (id serial PRIMARY KEY, s app.status, a app.amount)",
            "CREATE INDEX t_s ON app.t (s)",
            "CREATE VIEW app.v AS SELECT id, s FROM app.t",
            "CREATE FUNCTION app.f(x int) RETURNS int LANGUAGE sql AS 'SELECT x'",
            "CREATE SEQUENCE app.counter",
            "GRANT USAGE ON TYPE app.status TO pg_monitor",
            "GRANT USAGE ON DOMAIN app.amount TO pg_monitor",
            "GRANT SELECT (id) ON app.v TO pg_monitor",
            "GRANT SELECT (s) ON app.t TO pg_monitor",
            "GRANT EXECUTE ON FUNCTION app.f(int) TO pg_monitor",
            "GRANT USAGE ON SEQUENCE app.counter TO pg_monitor",
            "GRANT USAGE ON SEQUENCE app.t_id_seq TO pg_monitor",
            "COMMENT ON TYPE app.status IS 'a status'",
            "COMMENT ON COLUMN app.v.id IS 'the id'",
            "COMMENT ON INDEX app.t_s IS 'an index'",
        ] {
            db.execute(sql).await;
        }
        let catalog = Catalog::load_unfiltered(db.pool()).await?;

        let dir = TempDir::new()?;
        SchemaGenerator::new(
            catalog.clone(),
            dir.path().to_path_buf(),
            SchemaGeneratorConfig::default(),
        )
        .generate_files()?;

        let expected = [
            (
                "app/types/status.sql",
                vec!["GRANT USAGE ON TYPE", "COMMENT ON TYPE"],
            ),
            ("app/types/span.sql", vec!["AS RANGE"]),
            ("app/domains/amount.sql", vec!["GRANT USAGE ON DOMAIN"]),
            ("app/views/v.sql", vec!["GRANT SELECT", "COMMENT ON COLUMN"]),
            ("app/functions/f.sql", vec!["GRANT EXECUTE"]),
            ("app/sequences/counter.sql", vec!["GRANT USAGE ON SEQUENCE"]),
            (
                "app/tables/t.sql",
                vec![
                    "GRANT SELECT",
                    "GRANT USAGE ON SEQUENCE",
                    "COMMENT ON INDEX",
                ],
            ),
            ("schemas.sql", vec!["CREATE SCHEMA"]),
        ];
        let mut files = Vec::new();
        let mut directories = vec![dir.path().to_path_buf()];
        while let Some(directory) = directories.pop() {
            for entry in fs::read_dir(directory)? {
                let path = entry?.path();
                if path.is_dir() {
                    directories.push(path);
                } else {
                    let relative = path.strip_prefix(dir.path())?;
                    files.push(relative.to_string_lossy().to_string());
                }
            }
        }
        files.sort();
        let mut expected_files: Vec<_> = expected.iter().map(|(f, _)| f.to_string()).collect();
        expected_files.sort();
        assert_eq!(files, expected_files);
        for (file, statements) in expected {
            let content = fs::read_to_string(dir.path().join(file))?;
            for statement in statements {
                assert!(
                    content.contains(statement),
                    "{file} lacks {statement}: {content}"
                );
            }
        }

        let schema_dir = dir.path();
        let rebuilt = same_database(&db.url())
            .with_fresh(&Objects::default(), None, |pool| async move {
                SchemaProcessor::new(pool)
                    .process_schema_directory(schema_dir)
                    .await
            })
            .await?;
        let steps = pgmt::diff::plan(&catalog, &rebuilt.catalog)?;
        assert!(
            steps.is_empty(),
            "the files differ from the schema: {steps:#?}"
        );
        Ok(())
    })
    .await
}

/// Custom shadow images (postgis/postgis, supabase/postgres) preinstall
/// extensions and schemas via init scripts, so the "fresh" shadow is not
/// empty. The import must perform the same scoped clean as `pgmt apply`, or
/// an unmodified pg_dump (plain `CREATE SCHEMA topology;`) fails with
/// "schema already exists".
#[tokio::test]
async fn test_sql_file_import_cleans_preinstalled_shadow_state() -> Result<()> {
    with_test_db(async |db| {
        // Simulate image-preinstalled state (postgis creates topology/tiger
        // schemas in POSTGRES_DB before pgmt ever connects).
        db.execute("CREATE SCHEMA topology").await;
        db.execute("CREATE TABLE topology.leftover (id int)").await;

        let temp_dir = TempDir::new()?;
        let dump = temp_dir.path().join("dump.sql");
        fs::write(
            &dump,
            "CREATE SCHEMA topology;\nCREATE TABLE topology.t (id int);\n",
        )?;

        let catalog = pgmt::commands::init::import::import_from_sql_files(
            &[dump],
            &same_database(&db.url()),
            None,
            &pgmt::config::types::Objects::default(),
        )
        .await
        .expect("unmodified dump should apply after the managed schemas are cleaned");

        assert!(
            catalog
                .tables
                .iter()
                .any(|t| t.schema == "topology" && t.name == "t"),
            "imported table should be in the catalog"
        );
        assert!(
            !catalog.tables.iter().any(|t| t.name == "leftover"),
            "preinstalled state should have been cleaned before import"
        );

        Ok(())
    })
    .await
}

/// The import clean is scoped by the objects config: non-managed schemas
/// (platform substrate like Supabase's auth/storage, provided by the shadow
/// image) must survive so imported schemas can reference them.
#[tokio::test]
async fn test_sql_file_import_preserves_unmanaged_schemas() -> Result<()> {
    with_test_db(async |db| {
        // Platform substrate provided by the shadow image.
        db.execute("CREATE SCHEMA platform").await;
        db.execute("CREATE TABLE platform.users (id int PRIMARY KEY)")
            .await;

        let temp_dir = TempDir::new()?;
        let dump = temp_dir.path().join("dump.sql");
        fs::write(
            &dump,
            "CREATE TABLE public.profiles (user_id int REFERENCES platform.users (id));\n",
        )?;

        // Manage only public, as the Supabase guide prescribes.
        let objects = pgmt::config::types::Objects {
            allow_extra_partitions: vec![],
            include: pgmt::config::types::ObjectInclude {
                schemas: vec!["public".to_string()],
                tables: vec![],
            },
            exclude: Default::default(),
        };

        let catalog = pgmt::commands::init::import::import_from_sql_files(
            &[dump],
            &same_database(&db.url()),
            None,
            &objects,
        )
        .await
        .expect("import referencing a preserved platform schema should succeed");

        assert!(
            catalog
                .tables
                .iter()
                .any(|t| t.schema == "public" && t.name == "profiles"),
            "imported table referencing the platform schema should be in the catalog"
        );

        Ok(())
    })
    .await
}

/// Substrate detection: schemas present on a fresh shadow before the user's
/// schema is applied (image-provided), never `public` or system schemas.
#[tokio::test]
async fn test_fetch_substrate_schemas() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE SCHEMA tiger").await;
        db.execute("CREATE SCHEMA topology").await;

        let substrate = pgmt::commands::init::commands::fetch_substrate_schemas(db.pool())
            .await
            .unwrap();

        assert_eq!(substrate, vec!["tiger".to_string(), "topology".to_string()]);

        Ok(())
    })
    .await
}

/// What is on a view is written to the view's file, as a table's is to the
/// table's, and the files work when they are applied.
#[tokio::test]
async fn test_generated_files_have_what_is_on_a_view_or_partitioned_table() -> Result<()> {
    with_test_db(async |db| {
        for statement in [
            "CREATE TABLE orders (id int PRIMARY KEY, total int)",
            "CREATE MATERIALIZED VIEW totals AS SELECT id, total FROM orders",
            "CREATE UNIQUE INDEX totals_id ON totals (id)",
            "GRANT SELECT ON totals TO test_app_user",
            "CREATE VIEW writable AS SELECT id FROM orders",
            "CREATE FUNCTION add_order() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
            "CREATE TRIGGER add INSTEAD OF INSERT ON writable FOR EACH ROW EXECUTE FUNCTION add_order()",
            "CREATE TABLE events (id int) PARTITION BY RANGE (id)",
            "CREATE TABLE events_low PARTITION OF events FOR VALUES FROM (0) TO (10) PARTITION BY LIST (id)",
            "CREATE TABLE events_low_1 PARTITION OF events_low FOR VALUES IN (1)",
            "CREATE INDEX low_id ON events_low_1 (id)",
        ] {
            db.execute(statement).await;
        }
        let catalog = pgmt::catalog::Catalog::load_unfiltered(db.pool()).await?;
        let temp_dir = TempDir::new()?;
        let schema_path = temp_dir.path().join("schema");
        pgmt::schema_generator::SchemaGenerator::new(
            catalog,
            schema_path.clone(),
            pgmt::schema_generator::SchemaGeneratorConfig {
                include_comments: true,
                include_grants: true,
                include_triggers: true,
                include_extensions: true,
            },
        )
        .generate_files()?;

        let read = |file: &str| std::fs::read_to_string(schema_path.join(file));
        let totals = read("views/totals.sql")?;
        for part in [
            "-- require: tables/orders.sql",
            "CREATE MATERIALIZED VIEW",
            "CREATE UNIQUE INDEX",
            "GRANT SELECT",
        ] {
            assert!(totals.contains(part), "no {part} in:\n{totals}");
        }
        let writable = read("views/writable.sql")?;
        assert!(writable.contains("CREATE TRIGGER"), "{writable}");
        let tables: Vec<_> = std::fs::read_dir(schema_path.join("tables"))?
            .map(|entry| entry.map(|e| e.file_name().into_string().unwrap()))
            .collect::<std::io::Result<_>>()?;
        let tables: std::collections::BTreeSet<String> = tables.into_iter().collect();
        assert_eq!(
            tables.iter().collect::<Vec<_>>(),
            ["events.sql", "orders.sql"]
        );
        let events = read("tables/events.sql")?;
        assert_eq!(events.matches("PARTITION OF").count(), 2, "{events}");
        assert!(events.contains("CREATE INDEX"), "{events}");
        Ok(())
    })
    .await
}
