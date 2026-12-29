use crate::helpers::dependencies::uses;
use crate::helpers::harness::with_test_db;
use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::diff::operations::{
    CollationOperation, CommentOperation, MigrationStep, SchemaOperation, SqlRenderer,
    TableOperation, TypeOperation, ViewOperation,
};
use pgmt::diff::plan;

#[tokio::test]
async fn test_create_view_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        &[
            "CREATE SCHEMA test_schema",
            "CREATE TABLE test_schema.users (id INTEGER, name TEXT, email TEXT)",
        ],
        &[],
        &["CREATE VIEW test_schema.active_users AS SELECT id, name FROM test_schema.users WHERE name IS NOT NULL"],
        |steps, final_catalog| {
            assert!(!steps.is_empty());
            let create_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::View(ViewOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "active_users")
            }).expect("Should have CreateView step");

            match create_step {
                MigrationStep::View(ViewOperation::Create { schema, name, definition, .. }) => {
                    assert_eq!(schema, "test_schema");
                    assert_eq!(name, "active_users");
                    assert!(definition.contains("SELECT"));
                    assert!(definition.contains("test_schema.users"));
                }
                _ => panic!("Expected CreateView step"),
            }

            assert_eq!(final_catalog.tables.len(), 1);
            assert_eq!(final_catalog.views.len(), 1);

            let created_view = &final_catalog.views[0];
            assert_eq!(created_view.name, "active_users");
            assert_eq!(created_view.schema, "test_schema");
            assert_eq!(created_view.columns.len(), 2);
            assert_eq!(created_view.columns[0].name, "id");
            assert_eq!(created_view.columns[1].name, "name");

            let depends_on_users = uses(&created_view.depends_on).iter().any(|dep| {
                matches!(&dep.object, pgmt::catalog::id::DbObjectId::Table { schema, name }
                    if schema == "test_schema" && name == "users")
            });
            assert!(depends_on_users);

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_view_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TABLE test_schema.users (id INTEGER, name TEXT)",
            ],
            // Initial DB only: has the view
            &["CREATE VIEW test_schema.old_view AS SELECT * FROM test_schema.users"],
            // Target DB only: nothing extra (view is missing)
            &[],
            // Verification closure
            |steps, final_catalog| {
                // Should have DROP VIEW step
                assert!(!steps.is_empty());
                assert!(
                    steps.iter().any(|s| {
                        matches!(s, MigrationStep::View(ViewOperation::Drop { schema, name })
                    if schema == "test_schema" && name == "old_view")
                    }),
                    "Should have DropView step"
                );

                // Verify final state exactly
                assert_eq!(final_catalog.tables.len(), 1); // Table should remain
                assert_eq!(final_catalog.views.len(), 0); // View should be gone

                // Table should be unchanged
                let remaining_table = &final_catalog.tables[0];
                assert_eq!(remaining_table.schema, "test_schema");
                assert_eq!(remaining_table.name, "users");
                assert_eq!(remaining_table.columns.len(), 2);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_view_column_change_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema and table
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TABLE test_schema.users (id INTEGER, name TEXT, email TEXT)",
            ],
            // Initial DB only: view with 2 columns
            &["CREATE VIEW test_schema.user_info AS SELECT id, name FROM test_schema.users"],
            // Target DB only: view with 3 columns (column change triggers drop+create)
            &["CREATE VIEW test_schema.user_info AS SELECT id, name, email FROM test_schema.users"],
            // Verification closure
            |steps, final_catalog| {
                // Should have DROP VIEW + CREATE VIEW (column change requires drop+create)
                assert!(steps.len() >= 2);

                let drop_step_pos = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::View(ViewOperation::Drop { schema, name })
                    if schema == "test_schema" && name == "user_info")
                    })
                    .expect("Should have DropView step");

                let create_step_pos = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::View(ViewOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "user_info")
                    })
                    .expect("Should have CreateView step");

                // Drop should come before create
                assert!(drop_step_pos < create_step_pos);

                // Verify final state exactly
                assert_eq!(final_catalog.tables.len(), 1);
                assert_eq!(final_catalog.views.len(), 1);

                let final_view = &final_catalog.views[0];
                assert_eq!(final_view.schema, "test_schema");
                assert_eq!(final_view.name, "user_info");
                assert_eq!(final_view.columns.len(), 3); // Now has 3 columns
                assert_eq!(final_view.columns[0].name, "id");
                assert_eq!(final_view.columns[1].name, "name");
                assert_eq!(final_view.columns[2].name, "email");

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_table_column_type_change_cascades_to_view() -> Result<()> {
    with_test_db(async |initial_db| {
        with_test_db(async |target_db| {
            // Initial state: table with SMALLINT, view depending on it
            initial_db.execute("CREATE SCHEMA test_schema").await;
            initial_db
                .execute("CREATE TABLE test_schema.users (id INTEGER, count SMALLINT)")
                .await;
            initial_db.execute("CREATE VIEW test_schema.user_stats AS SELECT id, count FROM test_schema.users WHERE count > 0").await;

            // Target state: table column type changed to BIGINT, view updated accordingly
            target_db.execute("CREATE SCHEMA test_schema").await;
            target_db
                .execute("CREATE TABLE test_schema.users (id INTEGER, count BIGINT)")
                .await;
            target_db.execute("CREATE VIEW test_schema.user_stats AS SELECT id, count FROM test_schema.users WHERE count > 0").await;

            // Load catalogs
            let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

            // Generate migration steps using full pipeline - cascade should handle view dependency
            let steps = plan(&initial_catalog, &target_catalog)?;

            // Should have multiple steps in correct order due to cascading
            assert!(steps.len() >= 3);

            // Find positions of key steps
            let drop_view_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Drop { schema, name })
                    if schema == "test_schema" && name == "user_stats")
                })
                .expect("Should have DropView step");

            let alter_table_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Table(TableOperation::Alter { schema, name, .. })
                    if schema == "test_schema" && name == "users")
                })
                .expect("Should have AlterTable step");

            let create_view_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "user_stats")
                })
                .expect("Should have CreateView step");

            // Verify correct dependency ordering
            assert!(
                drop_view_pos < alter_table_pos,
                "View should be dropped before table is altered"
            );
            assert!(
                alter_table_pos < create_view_pos,
                "Table should be altered before view is recreated"
            );

            // Apply migration
            for step in &steps {
                let sql_list = step.to_sql();
                for rendered in sql_list {
                    initial_db.execute(&rendered.sql).await;
                }
            }

            // Verify final state exactly
            let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            assert_eq!(final_catalog.tables.len(), 1);
            assert_eq!(final_catalog.views.len(), 1);

            // Verify table column type changed
            let final_table = &final_catalog.tables[0];
            assert_eq!(final_table.schema, "test_schema");
            assert_eq!(final_table.name, "users");
            assert_eq!(final_table.columns.len(), 2);

            let count_column = final_table
                .columns
                .iter()
                .find(|c| c.name == "count")
                .unwrap();
            assert_eq!(count_column.data_type, "bigint");

            // Verify view was recreated correctly
            let final_view = &final_catalog.views[0];
            assert_eq!(final_view.schema, "test_schema");
            assert_eq!(final_view.name, "user_stats");
            assert_eq!(final_view.columns.len(), 2);

            // View should still depend on the table
            let depends_on_users = uses(&final_view.depends_on).iter().any(|dep| {
                matches!(&dep.object, pgmt::catalog::id::DbObjectId::Table { schema, name }
                    if schema == "test_schema" && name == "users")
            });
            assert!(depends_on_users);

            Ok(())
        }).await
    }).await
}

#[tokio::test]
async fn test_view_dependency_chain() -> Result<()> {
    with_test_db(async |initial_db| {
        with_test_db(async |target_db| {
            // Initial state: table -> view1 -> view2 dependency chain
            initial_db.execute("CREATE SCHEMA test_schema").await;
            initial_db
                .execute("CREATE TABLE test_schema.orders (id INTEGER, total DECIMAL(10,2), status TEXT)")
                .await;
            initial_db.execute("CREATE VIEW test_schema.active_orders AS SELECT id, total FROM test_schema.orders WHERE status = 'active'").await;
            initial_db.execute("CREATE VIEW test_schema.high_value_orders AS SELECT id, total FROM test_schema.active_orders WHERE total > 100").await;

            // Target state: remove middle view (should cascade to dependent view)
            target_db.execute("CREATE SCHEMA test_schema").await;
            target_db
                .execute("CREATE TABLE test_schema.orders (id INTEGER, total DECIMAL(10,2), status TEXT)")
                .await;
            // Note: only high_value_orders is removed, active_orders remains

            // Load catalogs
            let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

            // Generate migration steps using full pipeline
            let steps = plan(&initial_catalog, &target_catalog)?;

            // Should have DROP VIEW steps for both views that were removed
            assert!(!steps.is_empty());

            let drop_high_value = steps.iter().any(|s| {
                matches!(s, MigrationStep::View(ViewOperation::Drop { schema, name })
                    if schema == "test_schema" && name == "high_value_orders")
            });
            assert!(drop_high_value);

            let drop_active = steps.iter().any(|s| {
                matches!(s, MigrationStep::View(ViewOperation::Drop { schema, name })
                    if schema == "test_schema" && name == "active_orders")
            });
            assert!(drop_active);

            // Apply migration
            for step in &steps {
                let sql_list = step.to_sql();
                for rendered in sql_list {
                    initial_db.execute(&rendered.sql).await;
                }
            }

            // Verify final state exactly
            let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            assert_eq!(final_catalog.tables.len(), 1);
            assert_eq!(final_catalog.views.len(), 0); // Both views should be gone

            // Table should remain unchanged
            let remaining_table = &final_catalog.tables[0];
            assert_eq!(remaining_table.schema, "test_schema");
            assert_eq!(remaining_table.name, "orders");
            assert_eq!(remaining_table.columns.len(), 3);

            Ok(())
        }).await
    }).await
}

#[tokio::test]
async fn test_cross_schema_view_dependencies() -> Result<()> {
    with_test_db(async |initial_db| {
        with_test_db(async |target_db| {
            // Initial state: table in inventory schema only
            initial_db.execute("CREATE SCHEMA inventory").await;
            initial_db
                .execute("CREATE TABLE inventory.items (id INTEGER, name TEXT, quantity INTEGER)")
                .await;

            // Target state: add reporting schema with view that depends on inventory table
            target_db.execute("CREATE SCHEMA inventory").await;
            target_db.execute("CREATE SCHEMA reporting").await;
            target_db
                .execute("CREATE TABLE inventory.items (id INTEGER, name TEXT, quantity INTEGER)")
                .await;
            target_db.execute("CREATE VIEW reporting.low_stock AS SELECT id, name FROM inventory.items WHERE quantity < 10").await;

            // Load catalogs
            let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

            // Generate migration steps using full pipeline
            let steps = plan(&initial_catalog, &target_catalog)?;

            // Should have CREATE SCHEMA and CREATE VIEW steps
            assert!(!steps.is_empty());

            let create_schema = steps.iter().any(|s| {
                matches!(s, MigrationStep::Schema(SchemaOperation::Create { name })
                    if name == "reporting")
            });
            assert!(create_schema);

            let create_view = steps.iter().any(|s| {
                matches!(s, MigrationStep::View(ViewOperation::Create { schema, name, .. })
                    if schema == "reporting" && name == "low_stock")
            });
            assert!(create_view);

            // Verify ordering: schema creation should come before view creation
            let create_schema_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Schema(SchemaOperation::Create { name })
                    if name == "reporting")
                })
                .expect("Should have CreateSchema step");

            let create_view_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Create { schema, name, .. })
                    if schema == "reporting" && name == "low_stock")
                })
                .expect("Should have CreateView step");

            assert!(
                create_schema_pos < create_view_pos,
                "Schema should be created before view"
            );

            // Apply migration
            for step in &steps {
                let sql_list = step.to_sql();
                for rendered in sql_list {
                    initial_db.execute(&rendered.sql).await;
                }
            }

            // Verify final state exactly
            let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            assert!(final_catalog.schemas.len() >= 2);
            assert_eq!(final_catalog.tables.len(), 1);
            assert_eq!(final_catalog.views.len(), 1);

            // Verify schemas
            let schema_names: Vec<&str> = final_catalog
                .schemas
                .iter()
                .map(|s| s.name.as_str())
                .collect();
            assert!(schema_names.contains(&"inventory"));
            assert!(schema_names.contains(&"reporting"));

            // Verify view in reporting schema
            let low_stock_view = &final_catalog.views[0];
            assert_eq!(low_stock_view.schema, "reporting");
            assert_eq!(low_stock_view.name, "low_stock");
            assert_eq!(low_stock_view.columns.len(), 2);
            assert_eq!(low_stock_view.columns[0].name, "id");
            assert_eq!(low_stock_view.columns[1].name, "name");

            // Should depend on the table in the other schema
            let depends_on_items = uses(&low_stock_view.depends_on).iter().any(|dep| {
                matches!(&dep.object, pgmt::catalog::id::DbObjectId::Table { schema, name }
                    if schema == "inventory" && name == "items")
            });
            assert!(depends_on_items);

            Ok(())
        }).await
    }).await
}

#[tokio::test]
async fn test_view_with_custom_type_dependency() -> Result<()> {
    with_test_db(async |initial_db| {
        with_test_db(async |target_db| {
            // Initial state: just schema
            initial_db.execute("CREATE SCHEMA test_schema").await;

            // Target state: custom type, table using it, and view using the table
            target_db.execute("CREATE SCHEMA test_schema").await;
            target_db
                .execute("CREATE TYPE test_schema.status_type AS ENUM ('pending', 'active', 'inactive')")
                .await;
            target_db.execute("CREATE TABLE test_schema.accounts (id INTEGER, name TEXT, status test_schema.status_type)").await;
            target_db.execute("CREATE VIEW test_schema.active_accounts AS SELECT id, name FROM test_schema.accounts WHERE status = 'active'").await;

            // Load catalogs
            let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

            // Generate migration steps using full pipeline
            let steps = plan(&initial_catalog, &target_catalog)?;

            // Should have CREATE TYPE, CREATE TABLE, CREATE VIEW in dependency order
            assert!(steps.len() >= 3);

            let create_type_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "status_type")
                })
                .expect("Should have CreateType step");

            let create_table_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Table(TableOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "accounts")
                })
                .expect("Should have CreateTable step");

            let create_view_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "active_accounts")
                })
                .expect("Should have CreateView step");

            // Verify dependency ordering
            assert!(
                create_type_pos < create_table_pos,
                "Type should be created before table"
            );
            assert!(
                create_table_pos < create_view_pos,
                "Table should be created before view"
            );

            // Apply migration
            for step in &steps {
                let sql_list = step.to_sql();
                for rendered in sql_list {
                    initial_db.execute(&rendered.sql).await;
                }
            }

            // Verify final state exactly
            let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            assert_eq!(final_catalog.types.len(), 1);
            assert_eq!(final_catalog.tables.len(), 1);
            assert_eq!(final_catalog.views.len(), 1);

            // Verify custom type
            let active_type = &final_catalog.types[0];
            assert_eq!(active_type.schema, "test_schema");
            assert_eq!(active_type.name, "status_type");

            // Verify table uses custom type
            let accounts_table = &final_catalog.tables[0];
            assert_eq!(accounts_table.schema, "test_schema");
            assert_eq!(accounts_table.name, "accounts");
            assert_eq!(accounts_table.columns.len(), 3);

            let status_column = accounts_table
                .columns
                .iter()
                .find(|c| c.name == "status")
                .unwrap();
            assert_eq!(status_column.data_type, "\"test_schema\".\"status_type\"");

            // Verify view depends on table
            let active_accounts = &final_catalog.views[0];
            assert_eq!(active_accounts.schema, "test_schema");
            assert_eq!(active_accounts.name, "active_accounts");
            assert_eq!(active_accounts.columns.len(), 2);
            assert_eq!(active_accounts.columns[0].name, "id");
            assert_eq!(active_accounts.columns[1].name, "name");

            let depends_on_accounts = uses(&active_accounts.depends_on).iter().any(|dep| {
                matches!(&dep.object, pgmt::catalog::id::DbObjectId::Table { schema, name }
                    if schema == "test_schema" && name == "accounts")
            });
            assert!(depends_on_accounts);

            Ok(())
        }).await
    }).await
}

#[tokio::test]
async fn test_view_comment_migration() -> Result<()> {
    with_test_db(async |initial_db| {
        with_test_db(async |target_db| {
            // Initial state: view without comment
            initial_db.execute("CREATE SCHEMA test_schema").await;
            initial_db
                .execute("CREATE TABLE test_schema.users (id INTEGER, name TEXT)")
                .await;
            initial_db
                .execute("CREATE VIEW test_schema.user_summary AS SELECT id, name FROM test_schema.users")
                .await;

            // Target state: view with comment
            target_db.execute("CREATE SCHEMA test_schema").await;
            target_db
                .execute("CREATE TABLE test_schema.users (id INTEGER, name TEXT)")
                .await;
            target_db
                .execute("CREATE VIEW test_schema.user_summary AS SELECT id, name FROM test_schema.users")
                .await;
            target_db
                .execute("COMMENT ON VIEW test_schema.user_summary IS 'Summary view of user information'")
                .await;

            // Load catalogs
            let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

            // Generate migration steps using full pipeline
            let steps = plan(&initial_catalog, &target_catalog)?;

            // Should have SET VIEW COMMENT step
            assert!(!steps.is_empty());
            let comment_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::Comment(CommentOperation::Set { target, comment })
                    if target.schema() == "test_schema" && target.name() == "user_summary" && comment == "Summary view of user information")
            }).expect("Should have SetViewComment step");

            match comment_step {
                MigrationStep::Comment(CommentOperation::Set { target, comment }) => {
                    assert_eq!(target.schema(), "test_schema");
                    assert_eq!(target.name(), "user_summary");
                    assert_eq!(comment, "Summary view of user information");
                }
                _ => panic!("Expected SetViewComment step"),
            }

            // Apply migration
            for step in &steps {
                let sql_list = step.to_sql();
                for rendered in sql_list {
                    initial_db.execute(&rendered.sql).await;
                }
            }

            // Verify final state
            let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            assert_eq!(final_catalog.views.len(), 1);

            let commented_view = &final_catalog.views[0];
            assert_eq!(commented_view.schema, "test_schema");
            assert_eq!(commented_view.name, "user_summary");
            assert_eq!(
                commented_view.comment,
                Some("Summary view of user information".to_string())
            );

            Ok(())
        }).await
    }).await
}

#[tokio::test]
async fn test_drop_view_comment_migration() -> Result<()> {
    with_test_db(async |initial_db| {
        with_test_db(async |target_db| {
            // Initial state: view with comment
            initial_db.execute("CREATE SCHEMA test_schema").await;
            initial_db
                .execute("CREATE TABLE test_schema.users (id INTEGER, name TEXT)")
                .await;
            initial_db
                .execute("CREATE VIEW test_schema.user_summary AS SELECT id, name FROM test_schema.users")
                .await;
            initial_db
                .execute("COMMENT ON VIEW test_schema.user_summary IS 'Summary view of user information'")
                .await;

            // Target state: view without comment
            target_db.execute("CREATE SCHEMA test_schema").await;
            target_db
                .execute("CREATE TABLE test_schema.users (id INTEGER, name TEXT)")
                .await;
            target_db
                .execute("CREATE VIEW test_schema.user_summary AS SELECT id, name FROM test_schema.users")
                .await;

            // Load catalogs
            let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

            // Generate migration steps using full pipeline
            let steps = plan(&initial_catalog, &target_catalog)?;

            // Should have DROP VIEW COMMENT step
            assert!(!steps.is_empty());
            let comment_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::Comment(CommentOperation::Drop { target })
                    if target.schema() == "test_schema" && target.name() == "user_summary")
            }).expect("Should have DropViewComment step");

            match comment_step {
                MigrationStep::Comment(CommentOperation::Drop { target }) => {
                    assert_eq!(target.schema(), "test_schema");
                    assert_eq!(target.name(), "user_summary");
                }
                _ => panic!("Expected DropViewComment step"),
            }

            // Apply migration
            for step in &steps {
                let sql_list = step.to_sql();
                for rendered in sql_list {
                    initial_db.execute(&rendered.sql).await;
                }
            }

            // Verify final state
            let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            assert_eq!(final_catalog.views.len(), 1);

            let uncommented_view = &final_catalog.views[0];
            assert_eq!(uncommented_view.schema, "test_schema");
            assert_eq!(uncommented_view.name, "user_summary");
            assert_eq!(uncommented_view.comment, None);

            Ok(())
        }).await
    }).await
}

#[tokio::test]
async fn test_enable_security_invoker() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    // security_invoker option requires PostgreSQL 15+
    if helper.pg_major_version().await < 15 {
        return Ok(());
    }

    helper
        .run_migration_test(
            &["CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT)"],
            &["CREATE VIEW user_view AS SELECT id, name FROM users"],
            &["CREATE VIEW user_view WITH (security_invoker = true) AS SELECT id, name FROM users"],
            |steps, _final_catalog| {
                assert!(!steps.is_empty());

                // Should have a SetOption step for security_invoker
                let set_option_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::View(ViewOperation::SetOption { option, .. })
                    if *option == pgmt::diff::operations::ViewOption::SecurityInvoker(true))
                    })
                    .expect("Should have SetOption step for security_invoker");

                let sql = set_option_step.to_sql();
                assert!(sql[0].sql.contains("ALTER VIEW"));
                assert!(sql[0].sql.contains("SET (security_invoker = true)"));

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_disable_security_invoker() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    // security_invoker option requires PostgreSQL 15+
    if helper.pg_major_version().await < 15 {
        return Ok(());
    }

    helper
        .run_migration_test(
            &["CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT)"],
            &["CREATE VIEW user_view WITH (security_invoker = true) AS SELECT id, name FROM users"],
            &["CREATE VIEW user_view AS SELECT id, name FROM users"],
            |steps, _final_catalog| {
                assert!(!steps.is_empty());

                // Should have a SetOption step to disable security_invoker
                let set_option_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::View(ViewOperation::SetOption { option, .. })
                    if *option == pgmt::diff::operations::ViewOption::SecurityInvoker(false))
                    })
                    .expect("Should have SetOption step to disable security_invoker");

                let sql = set_option_step.to_sql();
                assert!(sql[0].sql.contains("ALTER VIEW"));
                assert!(sql[0].sql.contains("RESET (security_invoker)"));

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_enable_security_barrier() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        &[
            "CREATE TABLE sensitive_data (id SERIAL PRIMARY KEY, user_id INT, data TEXT)",
        ],
        &["CREATE VIEW user_data AS SELECT id, data FROM sensitive_data WHERE user_id = current_setting('app.user_id')::INT"],
        &["CREATE VIEW user_data WITH (security_barrier = true) AS SELECT id, data FROM sensitive_data WHERE user_id = current_setting('app.user_id')::INT"],
        |steps, _final_catalog| {
            assert!(!steps.is_empty());

            // Should have a SetOption step for security_barrier
            let set_option_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::View(ViewOperation::SetOption { option, .. })
                    if *option == pgmt::diff::operations::ViewOption::SecurityBarrier(true))
            }).expect("Should have SetOption step for security_barrier");

            let sql = set_option_step.to_sql();
            assert!(sql[0].sql.contains("ALTER VIEW"));
            assert!(sql[0].sql.contains("SET (security_barrier = true)"));

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_replace_view_preserves_security_invoker() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    // security_invoker option requires PostgreSQL 15+
    if helper.pg_major_version().await < 15 {
        return Ok(());
    }

    helper.run_migration_test(
        &[
            "CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT, active BOOLEAN DEFAULT true)",
        ],
        &["CREATE VIEW user_view WITH (security_invoker = true) AS SELECT id, name FROM users"],
        &["CREATE VIEW user_view WITH (security_invoker = true) AS SELECT id, name FROM users WHERE active"],
        |steps, _final_catalog| {
            assert!(!steps.is_empty());

            // Should have a Replace step with security_invoker in the SQL
            let replace_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::View(ViewOperation::Replace { .. }))
            }).expect("Should have Replace step");

            let sql = replace_step.to_sql();
            assert!(sql[0].sql.contains("CREATE OR REPLACE VIEW"));
            assert!(sql[0].sql.contains("security_invoker = true"), "Replace should include security_invoker in WITH clause");

            // Should NOT have a separate SetOption step
            let has_set_option = steps.iter().any(|s| {
                matches!(s, MigrationStep::View(ViewOperation::SetOption { .. }))
            });
            assert!(!has_set_option, "Should not need a separate SetOption step");

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_disable_security_barrier() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        &[
            "CREATE TABLE sensitive_data (id SERIAL PRIMARY KEY, user_id INT, data TEXT)",
        ],
        &["CREATE VIEW user_data WITH (security_barrier = true) AS SELECT id, data FROM sensitive_data WHERE user_id = current_setting('app.user_id')::INT"],
        &["CREATE VIEW user_data AS SELECT id, data FROM sensitive_data WHERE user_id = current_setting('app.user_id')::INT"],
        |steps, _final_catalog| {
            assert!(!steps.is_empty());

            // Should have a SetOption step to disable security_barrier
            let set_option_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::View(ViewOperation::SetOption { option, .. })
                    if *option == pgmt::diff::operations::ViewOption::SecurityBarrier(false))
            }).expect("Should have SetOption step to disable security_barrier");

            let sql = set_option_step.to_sql();
            assert!(sql[0].sql.contains("ALTER VIEW"));
            assert!(sql[0].sql.contains("RESET (security_barrier)"));

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_view_column_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TABLE test_schema.users (id INTEGER, name TEXT)",
                "CREATE VIEW test_schema.user_summary AS SELECT id, name FROM test_schema.users",
            ],
            // Initial DB only: nothing extra (no column comment)
            &[],
            // Target DB only: add column comment on the view
            &["COMMENT ON COLUMN test_schema.user_summary.name IS 'Full name of the user'"],
            |steps, final_catalog| {
                // Migration should produce SQL that sets the column comment on the view
                let all_sql: Vec<String> = steps
                    .iter()
                    .flat_map(|s| s.to_sql())
                    .map(|r| r.sql)
                    .collect();
                let has_column_comment = all_sql.iter().any(|sql| {
                    sql.contains("COMMENT ON COLUMN")
                        && sql.contains("user_summary")
                        && sql.contains("\"name\"")
                        && sql.contains("Full name of the user")
                });
                assert!(
                    has_column_comment,
                    "Expected COMMENT ON COLUMN for view column, got: {:?}",
                    all_sql
                );

                // After applying the migration to a fresh DB, the view's column should have the comment
                let view = final_catalog
                    .views
                    .iter()
                    .find(|v| v.schema == "test_schema" && v.name == "user_summary")
                    .expect("user_summary view should exist");
                let name_col = view
                    .columns
                    .iter()
                    .find(|c| c.name == "name")
                    .expect("name column should exist on view");
                assert_eq!(
                    name_col.comment,
                    Some("Full name of the user".to_string()),
                    "View column comment should round-trip through introspection"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_view_column_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TABLE test_schema.users (id INTEGER, name TEXT)",
                "CREATE VIEW test_schema.user_summary AS SELECT id, name FROM test_schema.users",
            ],
            // Initial DB only: has the column comment
            &["COMMENT ON COLUMN test_schema.user_summary.name IS 'Full name of the user'"],
            // Target DB only: no column comment
            &[],
            |steps, final_catalog| {
                // Migration should produce SQL that drops the column comment on the view
                let all_sql: Vec<String> = steps
                    .iter()
                    .flat_map(|s| s.to_sql())
                    .map(|r| r.sql)
                    .collect();
                let has_drop_comment = all_sql.iter().any(|sql| {
                    sql.contains("COMMENT ON COLUMN")
                        && sql.contains("user_summary")
                        && sql.contains("\"name\"")
                        && sql.contains("NULL")
                });
                assert!(
                    has_drop_comment,
                    "Expected COMMENT ON COLUMN ... IS NULL for view column drop, got: {:?}",
                    all_sql
                );

                // Final state: comment should be gone
                let view = final_catalog
                    .views
                    .iter()
                    .find(|v| v.schema == "test_schema" && v.name == "user_summary")
                    .expect("user_summary view should exist");
                let name_col = view
                    .columns
                    .iter()
                    .find(|c| c.name == "name")
                    .expect("name column should exist on view");
                assert_eq!(name_col.comment, None);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_create_view_with_column_comments_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TABLE test_schema.users (id INTEGER, name TEXT)",
            ],
            &[],
            &[
                "CREATE VIEW test_schema.user_summary AS SELECT id, name FROM test_schema.users",
                "COMMENT ON COLUMN test_schema.user_summary.id IS 'View id column'",
                "COMMENT ON COLUMN test_schema.user_summary.name IS 'View name column'",
            ],
            |_steps, final_catalog| {
                let view = final_catalog
                    .views
                    .iter()
                    .find(|v| v.schema == "test_schema" && v.name == "user_summary")
                    .expect("user_summary view should exist");
                let id_col = view.columns.iter().find(|c| c.name == "id").unwrap();
                let name_col = view.columns.iter().find(|c| c.name == "name").unwrap();
                assert_eq!(id_col.comment, Some("View id column".to_string()));
                assert_eq!(name_col.comment, Some("View name column".to_string()));
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// A view whose body uses a custom collation must be created after the
/// collation: the plan orders CREATE COLLATION before CREATE VIEW, applies to
/// a fresh database, and the round-tripped view keeps the dependency.
#[tokio::test]
async fn test_view_using_collation_orders_collation_first() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &[],
            &[
                "CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
                "CREATE TABLE people (id INTEGER, name TEXT)",
                "CREATE VIEW sorted_people AS SELECT id, name FROM people ORDER BY name COLLATE case_insensitive",
            ],
            |steps, final_catalog| -> Result<()> {
                let collation_idx = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::Collation(CollationOperation::Create { .. }))
                    })
                    .expect("plan should create the collation");
                let view_idx = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::View(ViewOperation::Create { name, .. })
                            if name == "sorted_people")
                    })
                    .expect("plan should create the view");
                assert!(
                    collation_idx < view_idx,
                    "CREATE COLLATION must come before the view that uses it"
                );

                // The fresh-database apply inside run_migration_test proves the
                // plan is complete; verify the round-tripped state too.
                assert_eq!(final_catalog.collations.len(), 1);
                let view = final_catalog
                    .views
                    .iter()
                    .find(|v| v.name == "sorted_people")
                    .expect("view should round-trip");
                assert!(
                    uses(&view.depends_on).iter().any(|d| matches!(
                        &d.object,
                        pgmt::catalog::id::DbObjectId::Collation { name, .. }
                            if name == "case_insensitive"
                    )),
                    "round-tripped view keeps its collation dependency"
                );
                Ok(())
            },
        )
        .await?;
    Ok(())
}

/// Changing a collation's attributes forces a drop/recreate of the collation;
/// a view referencing it in its body must cascade through the recreate:
/// drop view -> drop collation -> create collation -> create view, the plan
/// applies cleanly, and a re-diff is empty.
#[tokio::test]
async fn test_collation_change_cascades_dependent_view() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let (initial_db, target_db) = helper.setup_migration_test().await;

    initial_db
        .execute("CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
        .await;
    initial_db
        .execute("CREATE TABLE people (id INTEGER, name TEXT)")
        .await;
    initial_db
        .execute(
            "CREATE VIEW sorted_people AS SELECT id, name FROM people ORDER BY name COLLATE ci",
        )
        .await;

    target_db
        .execute("CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = true)")
        .await;
    target_db
        .execute("CREATE TABLE people (id INTEGER, name TEXT)")
        .await;
    target_db
        .execute(
            "CREATE VIEW sorted_people AS SELECT id, name FROM people ORDER BY name COLLATE ci",
        )
        .await;

    let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
    let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;
    let steps = helper
        .run_migration_pipeline(&initial_catalog, &target_catalog)
        .await?;

    let drop_view = steps
        .iter()
        .position(|s| {
            matches!(s, MigrationStep::View(ViewOperation::Drop { name, .. }) if name == "sorted_people")
        })
        .expect("dependent view must be dropped");
    let drop_collation = steps
        .iter()
        .position(|s| {
            matches!(s, MigrationStep::Collation(CollationOperation::Drop { name, .. }) if name == "ci")
        })
        .expect("collation must be dropped");
    let create_collation = steps
        .iter()
        .position(|s| {
            matches!(s, MigrationStep::Collation(CollationOperation::Create { collation }) if collation.name == "ci")
        })
        .expect("collation must be recreated");
    let create_view = steps
        .iter()
        .position(|s| {
            matches!(s, MigrationStep::View(ViewOperation::Create { name, .. }) if name == "sorted_people")
        })
        .expect("view must be recreated");
    assert!(
        drop_view < drop_collation,
        "dependent view must be dropped before the collation"
    );
    assert!(
        drop_collation < create_collation,
        "collation drop must precede its recreate"
    );
    assert!(
        create_collation < create_view,
        "view must be recreated after the collation"
    );

    // Apply to the real initial database, then re-diff: must be empty.
    helper.execute_migration(&initial_db, &steps).await?;
    let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
    assert!(final_catalog.collations[0].deterministic);
    let rediff = helper
        .run_migration_pipeline(&final_catalog, &target_catalog)
        .await?;
    assert!(
        rediff.is_empty(),
        "re-diff after applying the cascade must be empty, got: {rediff:?}"
    );

    initial_db.cleanup().await;
    target_db.cleanup().await;
    Ok(())
}

/// An untyped NULL in a later UNION arm renders as `SELECT NULL::text` with no
/// alias, since column names in non-first set-operation arms are invisible.
/// Re-parsing names that column `text`, so it re-renders as
/// `SELECT NULL::text AS text`. Once applied, the view must not be replaced by
/// every later plan.
#[tokio::test]
async fn test_view_with_coerced_union_arm_converges() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &[],
            &["CREATE VIEW public.test AS SELECT * FROM (SELECT NULL UNION ALL SELECT NULL) s"],
            |steps, final_catalog| {
                assert!(steps.iter().any(|s| matches!(
                    s,
                    MigrationStep::View(ViewOperation::Create { name, .. }) if name == "test"
                )));
                assert_eq!(final_catalog.views.len(), 1);
                Ok(())
            },
        )
        .await?;

    Ok(())
}
