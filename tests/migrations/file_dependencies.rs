//! Tests for file dependency augmentation in migration scenarios

use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::file_dependencies::FileDependencyAugmentation;
use pgmt::catalog::id::DbObjectId;
use pgmt::diff::operations::MigrationStep;

#[tokio::test]
async fn test_file_dependency_augmentation_in_migration_flow() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    // Create schema with file dependencies that PostgreSQL might miss
    let schema_setup = vec![
        "CREATE SCHEMA app",
        "CREATE TYPE app.priority AS ENUM ('low', 'medium', 'high')",
        "CREATE TABLE app.users (id SERIAL PRIMARY KEY, name VARCHAR(100))",
    ];

    let initial_only = vec![
        // Initial state has only basic tables
    ];

    let target_only = vec![
        // Add a table that uses the enum - creating an implicit dependency
        "CREATE TABLE app.tasks (id SERIAL, priority app.priority, assigned_to INTEGER)",
        "CREATE VIEW app.user_tasks AS SELECT u.name, t.priority FROM app.users u JOIN app.tasks t ON u.id = t.assigned_to",
    ];

    let _steps = helper
        .run_migration_test(
            &schema_setup,
            &initial_only,
            &target_only,
            |steps, final_catalog| {
                assert!(!steps.is_empty());

                // Check that we have creation steps for the new objects
                let has_table_create = steps
                    .iter()
                    .any(|step| matches!(step, pgmt::diff::operations::MigrationStep::Table(_)));
                let has_view_create = steps
                    .iter()
                    .any(|step| matches!(step, pgmt::diff::operations::MigrationStep::View(_)));

                assert!(has_table_create, "Should have table creation step");
                assert!(has_view_create, "Should have view creation step");

                // Verify final catalog has the expected objects
                let has_tasks_table = final_catalog.tables.iter().any(|t| t.name == "tasks");
                let has_user_tasks_view =
                    final_catalog.views.iter().any(|v| v.name == "user_tasks");

                assert!(has_tasks_table, "Final catalog should contain tasks table");
                assert!(
                    has_user_tasks_view,
                    "Final catalog should contain user_tasks view"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// A `-- require:` header can make a sequence depend on a function. Recreating
/// the function must leave the sequence alone, or it would start over.
#[tokio::test]
async fn test_recreating_a_required_function_keeps_the_sequence() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let (initial_db, target_db) = helper.setup_migration_test().await;
    for (db, returns) in [(&initial_db, "integer"), (&target_db, "bigint")] {
        db.execute("CREATE SCHEMA app").await;
        db.execute(&format!(
            "CREATE FUNCTION app.f() RETURNS {returns} LANGUAGE sql AS 'SELECT 1'"
        ))
        .await;
        db.execute("CREATE SEQUENCE app.ticket").await;
    }

    let mut edges = FileDependencyAugmentation::new();
    edges.add_dependency(
        DbObjectId::Sequence {
            schema: "app".to_string(),
            name: "ticket".to_string(),
        },
        DbObjectId::Function {
            schema: "app".to_string(),
            name: "f".to_string(),
            arguments: String::new(),
        },
    );
    let old = Catalog::load_unfiltered(initial_db.pool())
        .await?
        .with_file_dependencies_augmented(edges.clone());
    let new = Catalog::load_unfiltered(target_db.pool())
        .await?
        .with_file_dependencies_augmented(edges);

    let steps = helper.run_migration_pipeline(&old, &new).await?;
    assert!(!steps.is_empty(), "the function changes");
    assert!(
        !steps
            .iter()
            .any(|step| matches!(step, MigrationStep::Sequence(_))),
        "the sequence is untouched: {steps:?}"
    );

    initial_db.cleanup().await;
    target_db.cleanup().await;
    Ok(())
}

// Integration test with schema_ops temporarily disabled due to TestDatabase URL access complexity
// The core functionality is tested in tests/catalog/file_dependencies.rs
