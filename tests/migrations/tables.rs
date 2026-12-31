use crate::helpers::constraints::primary_key;
use crate::helpers::dependencies::uses;
use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::id::DbObjectId;
use pgmt::diff::operations::{
    ColumnAction, CommentOperation, MigrationStep, SqlRenderer, TableOperation, TypeOperation,
    ViewOperation,
};

#[tokio::test]
async fn test_create_table_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &["CREATE SCHEMA test_schema"],
            &[],
            &["CREATE TABLE test_schema.users (
             id INTEGER PRIMARY KEY,
             name TEXT NOT NULL,
             email TEXT
         )"],
            |steps, final_catalog| {
                assert!(!steps.is_empty());
                let create_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::Table(TableOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "users")
            }).expect("Should have CreateTable step");

                match create_step {
                    MigrationStep::Table(TableOperation::Create {
                        schema,
                        name,
                        columns,
                        constraints,
                        ..
                    }) => {
                        assert_eq!(schema, "test_schema");
                        assert_eq!(name, "users");
                        assert_eq!(columns.len(), 3);
                        assert_eq!(columns[0].name, "id");
                        assert_eq!(columns[1].name, "name");
                        assert_eq!(columns[2].name, "email");
                        assert_eq!(constraints.len(), 1);
                        assert!(constraints[0].is_primary_key());
                    }
                    _ => panic!("Expected CreateTable step"),
                }

                assert_eq!(final_catalog.tables.len(), 1);
                let created_table = &final_catalog.tables[0];
                assert_eq!(created_table.name, "users");
                assert_eq!(created_table.schema, "test_schema");
                assert_eq!(created_table.columns.len(), 3);

                assert_eq!(created_table.columns[0].name, "id");
                assert_eq!(created_table.columns[0].data_type, "integer");
                assert!(created_table.columns[0].not_null);

                assert_eq!(created_table.columns[1].name, "name");
                assert_eq!(created_table.columns[1].data_type, "text");
                assert!(created_table.columns[1].not_null);

                assert_eq!(created_table.columns[2].name, "email");
                assert_eq!(created_table.columns[2].data_type, "text");
                assert!(!created_table.columns[2].not_null);

                let (_, key) = primary_key(final_catalog, "users").unwrap();
                assert_eq!(key.columns, vec!["id"]);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_table_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &["CREATE SCHEMA test_schema"],
            &["CREATE TABLE test_schema.old_table (id INT)"],
            &[],
            |steps, final_catalog| {
                assert!(!steps.is_empty());
                assert!(
                    steps.iter().any(|s| {
                        matches!(s, MigrationStep::Table(TableOperation::Drop { schema, name })
                    if schema == "test_schema" && name == "old_table")
                    }),
                    "Should have DropTable step"
                );

                // Verify final state - table completely removed
                assert!(final_catalog.tables.is_empty());

                // Verify schema still exists but table is gone
                assert!(!final_catalog.schemas.is_empty());
                let test_schema = final_catalog
                    .schemas
                    .iter()
                    .find(|s| s.name == "test_schema")
                    .expect("Should have test_schema");
                assert_eq!(test_schema.name, "test_schema");

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_add_column_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &["CREATE SCHEMA test_schema"],
            &["CREATE TABLE test_schema.users (id INTEGER)"],
            &["CREATE TABLE test_schema.users (id INTEGER, name TEXT)"],
            |steps, final_catalog| {
                assert!(!steps.is_empty());
                let alter_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Table(TableOperation::Alter { schema, name, .. })
                    if schema == "test_schema" && name == "users")
                    })
                    .expect("Should have AlterTable step");

                match alter_step {
                    MigrationStep::Table(TableOperation::Alter {
                        schema,
                        name,
                        actions,
                    }) => {
                        assert_eq!(schema, "test_schema");
                        assert_eq!(name, "users");
                        assert_eq!(actions.len(), 1);
                        match &actions[0] {
                            ColumnAction::Add { column } => {
                                assert_eq!(column.name, "name");
                                assert_eq!(column.data_type, "text");
                            }
                            _ => panic!("Expected AddColumn action"),
                        }
                    }
                    _ => panic!("Expected AlterTable step"),
                }

                assert_eq!(final_catalog.tables.len(), 1);
                let final_table = &final_catalog.tables[0];
                assert_eq!(final_table.schema, "test_schema");
                assert_eq!(final_table.name, "users");
                assert_eq!(final_table.columns.len(), 2);

                assert_eq!(final_table.columns[0].name, "id");
                assert_eq!(final_table.columns[0].data_type, "integer");
                assert!(!final_table.columns[0].not_null); // No PK constraint in this test

                assert_eq!(final_table.columns[1].name, "name");
                assert_eq!(final_table.columns[1].data_type, "text");
                assert!(!final_table.columns[1].not_null);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// A column whose default changes from one value to another gets a SET
/// DEFAULT, or every target would keep the old default.
#[tokio::test]
async fn test_change_column_default_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &["CREATE SCHEMA test_schema"],
            &["CREATE TABLE test_schema.users (status TEXT DEFAULT 'new')"],
            &["CREATE TABLE test_schema.users (status TEXT DEFAULT 'active')"],
            |steps, final_catalog| {
                let actions: Vec<&ColumnAction> = steps
                    .iter()
                    .flat_map(|s| match s {
                        MigrationStep::Table(TableOperation::Alter { actions, .. }) => {
                            actions.iter().collect()
                        }
                        _ => Vec::new(),
                    })
                    .collect();
                assert!(
                    matches!(actions.as_slice(), [ColumnAction::SetDefault { name, default }]
                        if name == "status" && default == "'active'::text"),
                    "expected one SET DEFAULT, got {actions:?}"
                );

                let column = &final_catalog.tables[0].columns[0];
                assert_eq!(column.default.as_deref(), Some("'active'::text"));

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_table_with_dependent_view_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        &["CREATE SCHEMA test_schema"],
        &[
            "CREATE TABLE test_schema.users (id INTEGER, count SMALLINT)",
            "CREATE VIEW test_schema.user_stats AS SELECT id, count FROM test_schema.users WHERE count > 0"
        ],
        &[
            "CREATE TABLE test_schema.users (id INTEGER, count BIGINT)",
            "CREATE VIEW test_schema.user_stats AS SELECT id, count FROM test_schema.users WHERE count > 0"
        ],
        |steps, final_catalog| {
            // Should have: Drop view → Alter table → Recreate view
            assert!(steps.len() >= 3);

            let drop_view_pos = steps.iter().position(|s| {
                matches!(s, MigrationStep::View(ViewOperation::Drop { schema, name })
                    if schema == "test_schema" && name == "user_stats")
            }).expect("Should have DropView step");

            let alter_table_pos = steps.iter().position(|s| {
                matches!(s, MigrationStep::Table(TableOperation::Alter { schema, name, .. })
                    if schema == "test_schema" && name == "users")
            }).expect("Should have AlterTable step");

            let create_view_pos = steps.iter().position(|s| {
                matches!(s, MigrationStep::View(ViewOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "user_stats")
            }).expect("Should have CreateView step");

            assert!(drop_view_pos < alter_table_pos, "View should be dropped before table is altered");
            assert!(alter_table_pos < create_view_pos, "Table should be altered before view is recreated");

            assert_eq!(final_catalog.tables.len(), 1);
            assert_eq!(final_catalog.views.len(), 1);

            let final_table = &final_catalog.tables[0];
            assert_eq!(final_table.schema, "test_schema");
            assert_eq!(final_table.name, "users");
            assert_eq!(final_table.columns.len(), 2);

            assert_eq!(final_table.columns[0].name, "id");
            assert_eq!(final_table.columns[0].data_type, "integer");

            let count_column = final_table.columns.iter().find(|c| c.name == "count").unwrap();
            assert_eq!(count_column.data_type, "bigint"); // Type successfully changed

            let final_view = &final_catalog.views[0];
            assert_eq!(final_view.schema, "test_schema");
            assert_eq!(final_view.name, "user_stats");
            assert_eq!(final_view.columns.len(), 2);

            // Verify view dependencies are still tracked
            let depends_on_users = uses(&final_view.depends_on).iter().any(|dep| {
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
async fn test_table_with_custom_type_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema
            &["CREATE SCHEMA test_schema"],
            // Initial DB only: custom type with 2 values + table
            &[
                "CREATE TYPE test_schema.status_type AS ENUM ('pending', 'active')",
                "CREATE TABLE test_schema.orders (id INTEGER, status test_schema.status_type)",
            ],
            // Target DB only: custom type with 3 values + table (enum value added)
            &[
                "CREATE TYPE test_schema.status_type AS ENUM ('pending', 'active', 'completed')",
                "CREATE TABLE test_schema.orders (id INTEGER, status test_schema.status_type)",
            ],
            // Verification closure
            |steps, final_catalog| {
                // Should have ALTER TYPE step to add enum value
                assert!(!steps.is_empty());
                let alter_type_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Type(TypeOperation::AddValue { schema, name, .. })
                    if schema == "test_schema" && name == "status_type")
                    })
                    .expect("Should have AddValue step");

                // Verify the ALTER TYPE step details
                match alter_type_step {
                    MigrationStep::Type(TypeOperation::AddValue {
                        schema,
                        name,
                        value,
                        ..
                    }) => {
                        assert_eq!(schema, "test_schema");
                        assert_eq!(name, "status_type");
                        assert_eq!(value, "completed");
                    }
                    _ => panic!("Expected AddValue step"),
                }

                // Verify final state exactly
                assert_eq!(final_catalog.types.len(), 1);
                assert_eq!(final_catalog.tables.len(), 1);

                // Verify custom type was modified correctly
                let final_type = &final_catalog.types[0];
                assert_eq!(final_type.schema, "test_schema");
                assert_eq!(final_type.name, "status_type");
                if matches!(final_type.kind, pgmt::catalog::custom_type::TypeKind::Enum) {
                    assert_eq!(final_type.enum_values.len(), 3);
                    let enum_names: Vec<&str> = final_type
                        .enum_values
                        .iter()
                        .map(|e| e.name.as_str())
                        .collect();
                    assert!(enum_names.contains(&"pending"));
                    assert!(enum_names.contains(&"active"));
                    assert!(enum_names.contains(&"completed"));
                } else {
                    panic!("Expected enum type");
                }

                // Verify table still uses the custom type
                let final_table = &final_catalog.tables[0];
                assert_eq!(final_table.schema, "test_schema");
                assert_eq!(final_table.name, "orders");
                assert_eq!(final_table.columns.len(), 2);

                assert_eq!(final_table.columns[0].name, "id");
                assert_eq!(final_table.columns[0].data_type, "integer");

                assert_eq!(final_table.columns[1].name, "status");
                assert_eq!(
                    final_table.columns[1].data_type,
                    "\"test_schema\".\"status_type\""
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_cross_schema_table_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: multiple schemas
            &["CREATE SCHEMA inventory", "CREATE SCHEMA sales"],
            // Initial DB only: table in inventory schema
            &["CREATE TABLE inventory.products (id INTEGER, name TEXT)"],
            // Target DB only: same table + new table in sales schema
            &[
                "CREATE TABLE inventory.products (id INTEGER, name TEXT)",
                "CREATE TABLE sales.orders (id INTEGER, product_id INTEGER)",
            ],
            // Verification closure
            |steps, final_catalog| {
                // Should have CREATE TABLE step for orders
                assert!(!steps.is_empty());
                assert!(steps.iter().any(|s| {
                matches!(s, MigrationStep::Table(TableOperation::Create { schema, name, .. })
                    if schema == "sales" && name == "orders")
            }), "Should have CreateTable step for orders");

                // Verify final state exactly
                assert!(final_catalog.schemas.len() >= 2);
                assert_eq!(final_catalog.tables.len(), 2);

                // Verify both schemas exist
                let schema_names: Vec<&str> = final_catalog
                    .schemas
                    .iter()
                    .map(|s| s.name.as_str())
                    .collect();
                assert!(schema_names.contains(&"inventory"));
                assert!(schema_names.contains(&"sales"));

                // Verify original table still exists unchanged
                let products_table = final_catalog
                    .tables
                    .iter()
                    .find(|t| t.schema == "inventory" && t.name == "products")
                    .expect("Should have products table");
                assert_eq!(products_table.columns.len(), 2);
                assert_eq!(products_table.columns[0].name, "id");
                assert_eq!(products_table.columns[1].name, "name");

                // Verify new table was created correctly
                let orders_table = final_catalog
                    .tables
                    .iter()
                    .find(|t| t.schema == "sales" && t.name == "orders")
                    .expect("Should have orders table");
                assert_eq!(orders_table.columns.len(), 2);
                assert_eq!(orders_table.columns[0].name, "id");
                assert_eq!(orders_table.columns[0].data_type, "integer");
                assert_eq!(orders_table.columns[1].name, "product_id");
                assert_eq!(orders_table.columns[1].data_type, "integer");

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_table_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema and table
        &[
            "CREATE SCHEMA test_schema",
            "CREATE TABLE test_schema.users (id INTEGER, name TEXT)",
        ],
        // Initial DB only: nothing extra (no comment)
        &[],
        // Target DB only: add comment
        &["COMMENT ON TABLE test_schema.users IS 'User information table'"],
        // Verification closure
        |steps, final_catalog| {
            // Should have SET TABLE COMMENT step
            assert!(!steps.is_empty());
            let comment_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::Comment(CommentOperation::Set { target, comment })
                    if target.schema() == "test_schema" && target.name() == "users" && comment == "User information table")
            }).expect("Should have SetTableComment step");

            match comment_step {
                MigrationStep::Comment(CommentOperation::Set { target, comment }) => {
                    assert_eq!(target.schema(), "test_schema");
                    assert_eq!(target.name(), "users");
                    assert_eq!(comment, "User information table");
                }
                _ => panic!("Expected SetTableComment step"),
            }

            // Verify final state has comment
            let table = &final_catalog.tables[0];
            assert_eq!(table.comment, Some("User information table".to_string()));

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_column_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema and table
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TABLE test_schema.users (id INTEGER, name TEXT)",
            ],
            // Initial DB only: nothing extra (no comment)
            &[],
            // Target DB only: add column comment
            &["COMMENT ON COLUMN test_schema.users.name IS 'Full name of the user'"],
            // Verification closure
            |steps, final_catalog| {
                // Should have a SET COLUMN COMMENT step targeting the column
                assert!(!steps.is_empty());
                let comment_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Comment(CommentOperation::Set { target, .. })
                            if target.column_name() == Some("name"))
                    })
                    .expect("Should have a SET COLUMN COMMENT step");

                match comment_step {
                    MigrationStep::Comment(CommentOperation::Set { target, comment }) => {
                        assert_eq!(target.column_name(), Some("name"));
                        assert_eq!(comment, "Full name of the user");
                    }
                    _ => panic!("Expected column comment step"),
                }

                // Verify final state has comment
                let table = &final_catalog.tables[0];
                let name_column = table.columns.iter().find(|c| c.name == "name").unwrap();
                assert_eq!(
                    name_column.comment,
                    Some("Full name of the user".to_string())
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema and table
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TABLE test_schema.users (id INTEGER, name TEXT)",
            ],
            // Initial DB only: has comments
            &[
                "COMMENT ON TABLE test_schema.users IS 'User information table'",
                "COMMENT ON COLUMN test_schema.users.name IS 'Full name of the user'",
            ],
            // Target DB only: nothing extra (no comments)
            &[],
            // Verification closure
            |steps, final_catalog| {
                // Should have both DROP TABLE COMMENT and DROP COLUMN COMMENT steps
                assert!(!steps.is_empty());

                let table_comment_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Comment(CommentOperation::Drop { target })
                    if target.schema() == "test_schema" && target.name() == "users")
                    })
                    .expect("Should have DropTableComment step");

                // Verify the table comment step details
                match table_comment_step {
                    MigrationStep::Comment(CommentOperation::Drop { target }) => {
                        assert_eq!(target.schema(), "test_schema");
                        assert_eq!(target.name(), "users");
                    }
                    _ => panic!("Expected DropTableComment step"),
                }

                let column_comment_drop = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Comment(CommentOperation::Drop { target })
                    if target.column_name() == Some("name"))
                    })
                    .expect("Should have a DROP COLUMN COMMENT step");

                match column_comment_drop {
                    MigrationStep::Comment(CommentOperation::Drop { target }) => {
                        assert_eq!(target.column_name(), Some("name"));
                    }
                    _ => panic!("Expected column comment drop step"),
                }

                // Verify final state has no comments
                let table = &final_catalog.tables[0];
                assert_eq!(table.comment, None);
                let name_column = table.columns.iter().find(|c| c.name == "name").unwrap();
                assert_eq!(name_column.comment, None);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_create_table_with_column_comments_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: just the schema
            &["CREATE SCHEMA test_schema"],
            // Initial DB only: nothing extra
            &[],
            // Target DB only: create table with column comments
            &[
                "CREATE TABLE test_schema.users (id INTEGER, name TEXT)",
                "COMMENT ON COLUMN test_schema.users.id IS 'Primary key'",
                "COMMENT ON COLUMN test_schema.users.name IS 'User full name'",
            ],
            // Verification closure
            |steps, final_catalog| {
                // Verify we have a CREATE TABLE step
                assert!(steps.iter().any(|s| {
                matches!(s, MigrationStep::Table(TableOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "users")
            }), "Should have CreateTable step");

                // Column comments are emitted as flat comment steps targeting columns.
                let column_comment_count = steps
                    .iter()
                    .filter(|s| {
                        matches!(s, MigrationStep::Comment(CommentOperation::Set { target, .. })
                        if target.column_name().is_some())
                    })
                    .count();

                assert_eq!(
                    column_comment_count, 2,
                    "Expected 2 column comment steps (one for 'id', one for 'name'), but found {}",
                    column_comment_count
                );

                // Verify final catalog has the comments
                let table = &final_catalog.tables[0];
                let id_column = table.columns.iter().find(|c| c.name == "id").unwrap();
                let name_column = table.columns.iter().find(|c| c.name == "name").unwrap();

                assert_eq!(id_column.comment, Some("Primary key".to_string()));
                assert_eq!(name_column.comment, Some("User full name".to_string()));

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_create_table_with_generated_columns_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: just the schema
        &["CREATE SCHEMA test_schema"],
        // Initial DB only: nothing extra
        &[],
        // Target DB only: create table with generated column
        &[
            "CREATE TABLE test_schema.users (id INTEGER, first_name TEXT, last_name TEXT, full_name TEXT GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED)",
        ],
        // Verification closure
        |steps, final_catalog| {
            // Verify we have a CREATE TABLE step
            let create_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::Table(TableOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "users")
            }).expect("Should have CreateTable step");

            // The generated column should be included in the CREATE TABLE step, not as separate ALTER TABLE
            match create_step {
                MigrationStep::Table(TableOperation::Create { columns, .. }) => {
                    let full_name_col = columns.iter().find(|c| c.name == "full_name").unwrap();
                    assert!(full_name_col.generated.is_some(),
                        "Expected full_name column to have generated expression in CREATE TABLE step");
                    // PostgreSQL normalizes the expression format, so just check it contains the key parts
                    let generated_expr = &full_name_col.generated.as_ref().unwrap().expression;
                    assert!(generated_expr.contains("first_name"), "Generated expression should contain 'first_name'");
                    assert!(generated_expr.contains("last_name"), "Generated expression should contain 'last_name'");
                    assert!(generated_expr.contains("||"), "Generated expression should contain concatenation operator");
                }
                _ => panic!("Expected CreateTable step"),
            }

            // There should NOT be any ALTER TABLE steps for generated columns on a newly created table
            let generated_alter_steps: Vec<_> = steps.iter().filter(|s| {
                match s {
                    MigrationStep::Table(TableOperation::Alter { schema, name, actions })
                        if schema == "test_schema" && name == "users" => {
                        actions.iter().any(|action| {
                            // Check for any action that might be related to generated columns
                            // This could be an AddColumn with generated expression or similar
                            matches!(action, ColumnAction::Add { column } if column.generated.is_some())
                        })
                    }
                    _ => false
                }
            }).collect();

            assert!(generated_alter_steps.is_empty(),
                "Expected NO ALTER TABLE steps for generated columns on newly created table, but found {} steps",
                generated_alter_steps.len());

            // Verify final catalog has the generated column
            let table = &final_catalog.tables[0];
            let full_name_column = table.columns.iter().find(|c| c.name == "full_name").unwrap();
            assert!(full_name_column.generated.is_some());
            let final_generated_expr = &full_name_column.generated.as_ref().unwrap().expression;
            assert!(final_generated_expr.contains("first_name"), "Final catalog generated expression should contain 'first_name'");
            assert!(final_generated_expr.contains("last_name"), "Final catalog generated expression should contain 'last_name'");
            assert!(final_generated_expr.contains("||"), "Final catalog generated expression should contain concatenation operator");

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_primary_key_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: table with primary key
            &["CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT NOT NULL)"],
            // Initial DB only: nothing extra (no comment)
            &[],
            // Target DB only: add primary key comment
            &["COMMENT ON CONSTRAINT users_pkey ON users IS 'Primary key for users table'"],
            // Verification closure
            |steps, final_catalog| {
                // Verify migration steps
                assert!(!steps.is_empty());
                let _comment_step = steps
                    .iter()
                    .find(|s| matches!(s, MigrationStep::Comment(_)))
                    .expect("Should have primary key comment step");

                // Verify final state
                let (pk, _) = primary_key(final_catalog, "users").unwrap();
                assert_eq!(pk.comment, Some("Primary key for users table".to_string()));

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_primary_key_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: table with primary key
            &["CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT NOT NULL)"],
            // Initial DB only: has primary key comment
            &["COMMENT ON CONSTRAINT users_pkey ON users IS 'Primary key for users table'"],
            // Target DB only: nothing extra (no comment)
            &[],
            // Verification closure
            |steps, final_catalog| {
                // Verify migration steps
                assert!(!steps.is_empty());
                let _comment_step = steps
                    .iter()
                    .find(|s| matches!(s, MigrationStep::Comment(_)))
                    .expect("Should have primary key comment drop step");

                // Verify final state
                let (pk, _) = primary_key(final_catalog, "users").unwrap();
                assert_eq!(pk.comment, None);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_primary_key_change_with_dropped_pk_column() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &["CREATE TABLE test (
                source uuid NOT NULL,
                metadata_id uuid NOT NULL,
                alternate_name text NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (source, alternate_name),
                UNIQUE (metadata_id, alternate_name)
            )"],
            &["CREATE TABLE test (
                source uuid NOT NULL,
                target uuid NOT NULL,
                alternate_names text[] NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (source, target)
            )"],
            |_steps, final_catalog| {
                let table = final_catalog
                    .tables
                    .iter()
                    .find(|t| t.name == "test")
                    .expect("Table should exist");

                let (_, key) = primary_key(final_catalog, "test")
                    .expect("Table should still have a primary key");
                assert_eq!(key.columns, vec!["source", "target"]);

                let column_names: Vec<&str> =
                    table.columns.iter().map(|c| c.name.as_str()).collect();
                assert!(column_names.contains(&"target"));
                assert!(column_names.contains(&"alternate_names"));
                assert!(!column_names.contains(&"metadata_id"));
                assert!(!column_names.contains(&"alternate_name"));

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_primary_key_comment_ordering() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: empty
            &[],
            // Initial DB only: nothing
            &[],
            // Target DB only: table with PK and comment
            &[
                "CREATE TABLE work_orders (id SERIAL PRIMARY KEY, description TEXT)",
                "COMMENT ON CONSTRAINT work_orders_pkey ON work_orders IS '@omit'",
            ],
            // Verification closure
            |steps, final_catalog| {
                // Find the CREATE TABLE step
                let table_step_index = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::Table(TableOperation::Create { .. }))
                            && matches!(s.id(), DbObjectId::Table { name, .. } if name == "work_orders")
                    })
                    .expect("Should have CREATE TABLE step");

                // Find the COMMENT step
                let comment_step_index = steps
                    .iter()
                    .position(|s| {
                        matches!(
                            s,
                            MigrationStep::Comment(_)
                        )
                    })
                    .expect("Should have primary key comment step");

                // Verify CREATE TABLE comes before COMMENT
                assert!(
                    table_step_index < comment_step_index,
                    "CREATE TABLE (step {}) must come before COMMENT ON CONSTRAINT (step {})",
                    table_step_index,
                    comment_step_index
                );

                // Verify final state
                let (pk, _) = primary_key(final_catalog, "work_orders").unwrap();
                assert_eq!(pk.comment, Some("@omit".to_string()));

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Identity columns must round-trip: GENERATED ... AS IDENTITY is part of the
/// column, and the identity-owned sequence is internal — emitting it as a
/// standalone sequence (or dropping the identity clause) produces schemas
/// whose inserts fail with NOT NULL violations.
#[tokio::test]
async fn test_create_table_with_identity_columns() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &[],
            &["CREATE TABLE rental (
                 rental_id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                 log_id bigint GENERATED ALWAYS AS IDENTITY,
                 legacy_id serial,
                 note text
             )"],
            |steps, final_catalog| {
                use pgmt::catalog::table::IdentityKind;

                let create_step =
                    steps
                        .iter()
                        .find_map(|s| match s {
                            MigrationStep::Table(TableOperation::Create {
                                columns, name, ..
                            }) if name == "rental" => Some(columns),
                            _ => None,
                        })
                        .expect("Should have CreateTable step");
                assert_eq!(
                    create_step[0].identity.as_ref().map(|i| i.kind),
                    Some(IdentityKind::ByDefault),
                    "rental_id should be GENERATED BY DEFAULT AS IDENTITY"
                );
                assert_eq!(
                    create_step[1].identity.as_ref().map(|i| i.kind),
                    Some(IdentityKind::Always)
                );
                assert_eq!(
                    create_step[2].identity.as_ref().map(|i| i.kind),
                    None,
                    "serial is not identity"
                );

                let table = &final_catalog.tables[0];
                assert_eq!(
                    table.columns[0].identity.as_ref().map(|i| i.kind),
                    Some(IdentityKind::ByDefault)
                );
                assert_eq!(table.columns[0].default, None, "identity has no DEFAULT");
                assert_eq!(
                    table.columns[1].identity.as_ref().map(|i| i.kind),
                    Some(IdentityKind::Always)
                );
                assert_eq!(table.columns[2].identity.as_ref().map(|i| i.kind), None);
                assert!(
                    table.columns[2]
                        .default
                        .as_deref()
                        .is_some_and(|d| d.contains("nextval")),
                    "serial keeps its nextval default"
                );

                // Identity-owned sequences are internal to the column; only the
                // serial's sequence is a standalone catalog object.
                assert_eq!(
                    final_catalog
                        .sequences
                        .iter()
                        .map(|s| s.name.as_str())
                        .collect::<Vec<_>>(),
                    vec!["rental_legacy_id_seq"],
                    "identity sequences must not appear as standalone objects"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_add_identity_to_existing_column() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &["CREATE TABLE items (id bigint NOT NULL)"],
            &["CREATE TABLE items (id bigint GENERATED BY DEFAULT AS IDENTITY)"],
            |steps, final_catalog| {
                use pgmt::catalog::table::IdentityKind;

                assert!(
                    steps.iter().any(|s| matches!(
                        s,
                        MigrationStep::Table(TableOperation::Alter { actions, .. })
                            if actions.iter().any(|a| matches!(
                                a,
                                ColumnAction::AddIdentity { name, identity }
                                    if name == "id" && identity.kind == IdentityKind::ByDefault
                            ))
                    )),
                    "Should have AddIdentity action, got: {:?}",
                    steps
                );

                assert_eq!(
                    final_catalog.tables[0].columns[0]
                        .identity
                        .as_ref()
                        .map(|i| i.kind),
                    Some(IdentityKind::ByDefault)
                );
                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_identity_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &["CREATE TABLE items (id bigint GENERATED ALWAYS AS IDENTITY)"],
            &["CREATE TABLE items (id bigint NOT NULL)"],
            |steps, final_catalog| {
                assert!(
                    steps.iter().any(|s| matches!(
                        s,
                        MigrationStep::Table(TableOperation::Alter { actions, .. })
                            if actions.iter().any(|a| matches!(
                                a,
                                ColumnAction::DropIdentity { name } if name == "id"
                            ))
                    )),
                    "Should have DropIdentity action, got: {:?}",
                    steps
                );

                assert_eq!(
                    final_catalog.tables[0].columns[0]
                        .identity
                        .as_ref()
                        .map(|i| i.kind),
                    None
                );
                assert!(
                    final_catalog.tables[0].columns[0].not_null,
                    "column stays NOT NULL after identity is dropped"
                );
                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_change_identity_kind_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &["CREATE TABLE items (id bigint GENERATED ALWAYS AS IDENTITY)"],
            &["CREATE TABLE items (id bigint GENERATED BY DEFAULT AS IDENTITY)"],
            |steps, final_catalog| {
                use pgmt::catalog::table::IdentityKind;

                assert!(
                    steps.iter().any(|s| matches!(
                        s,
                        MigrationStep::Table(TableOperation::Alter { actions, .. })
                            if actions.iter().any(|a| matches!(
                                a,
                                ColumnAction::SetIdentityKind { name, kind }
                                    if name == "id" && *kind == IdentityKind::ByDefault
                            ))
                    )),
                    "Should have SetIdentityKind action, got: {:?}",
                    steps
                );

                assert_eq!(
                    final_catalog.tables[0].columns[0]
                        .identity
                        .as_ref()
                        .map(|i| i.kind),
                    Some(IdentityKind::ByDefault)
                );
                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// PostgreSQL converts these only if asked to, and not their defaults.
#[tokio::test]
async fn test_change_type_with_a_cast() -> Result<()> {
    let status = "CREATE TYPE status AS ENUM ('draft', 'live')";
    let old = "CREATE TABLE t (
        plain text NOT NULL, status text NOT NULL DEFAULT 'draft', checked text, partial text,
        number text COLLATE \"C\", list text[], price int, short text, whole int,
        CONSTRAINT known CHECK (checked IN ('draft', 'live')))";
    let new = "CREATE TABLE t (
        plain status, status status NOT NULL DEFAULT 'live', checked status, partial status,
        number int DEFAULT 0, list int[], price bigint DEFAULT 1, short varchar(5), whole whole,
        CONSTRAINT known CHECK (checked IN ('draft', 'live')))";
    let whole = "CREATE DOMAIN whole AS int";
    let index = "CREATE INDEX live ON t (partial) WHERE partial = 'live'";
    let view = "CREATE VIEW v AS SELECT status FROM t WHERE status = 'live'";
    for (old, new) in [
        (
            [status, whole, old, index, view],
            [status, whole, new, index, view],
        ),
        (
            [status, whole, new, index, view],
            [status, whole, old, index, view],
        ),
    ] {
        MigrationTestHelper::new()
            .await
            .run_migration_test(&[], &old, &new, |steps, _| {
                let sql: String = steps
                    .iter()
                    .flat_map(|s| s.to_sql())
                    .map(|r| r.sql)
                    .collect();
                for by_itself in ["price", "short", "whole"] {
                    let cast = format!("USING \"{by_itself}\"");
                    assert!(!sql.contains(&cast), "{sql}");
                }
                Ok(())
            })
            .await?;
    }
    Ok(())
}

/// An explicit cast cuts a value off at the length of its type, and a column
/// doesn't take one that is too long.
#[tokio::test]
async fn test_change_type_keeps_values_whole() -> Result<()> {
    let code = "CREATE DOMAIN code AS varchar(3)[]";
    for (new, fits, too_long) in [
        ("varchar(3)[]", "{abc}", "{abcdef}"),
        ("char(3)[]", "{abc}", "{abcdef}"),
        ("code", "{abc}", "{abcdef}"),
        ("bit(3)", "101", "10101"),
        ("bit varying(3)", "101", "10101"),
        ("bit(3)[]", "{101}", "{10101}"),
    ] {
        let new = format!("CREATE TABLE t (a {new})");
        for (value, is_stopped) in [(fits, false), (too_long, true)] {
            let insert = format!("INSERT INTO t VALUES ('{value}')");
            let result = MigrationTestHelper::new()
                .await
                .run_migration_test(
                    &[code],
                    &["CREATE TABLE t (a text)", &insert],
                    &[&new],
                    |_, _| Ok(()),
                )
                .await;
            assert_eq!(result.is_err(), is_stopped, "{value} in {new}: {result:?}");
        }
    }
    Ok(())
}

/// PostgreSQL has no cast between two enums, so the values go through their
/// labels, unless the user created a cast. The old enum can be dropped along with
/// the change, and so can a cast or a domain that uses it.
#[tokio::test]
async fn test_change_type_from_enum_to_enum() -> Result<()> {
    let from = "CREATE TYPE old AS ENUM ('a', 'b')";
    let to = "CREATE TYPE new AS ENUM ('b', 'a', 'c'); CREATE DOMAIN of_enum AS new";
    let cast = "CREATE FUNCTION convert(old) RETURNS new LANGUAGE sql IMMUTABLE
            AS $$ SELECT 'c'::new $$;
        CREATE CAST (old AS new) WITH FUNCTION convert(old)";
    let implicit = &format!("{cast} AS ASSIGNMENT");
    let of_old = "CREATE DOMAIN of_old AS old";
    let old = "CREATE TABLE t (one old DEFAULT 'a', list old[], domain old, same new);
        INSERT INTO t VALUES ('b', '{a,b}', 'a', 'c')";
    let new = "CREATE TABLE t (one new DEFAULT 'a', list new[], domain of_enum, same of_enum)";
    let old_with_domain = &old.replace("domain old", "domain of_old");
    let partitioned = |table: &str| {
        let table = table.replace("same new)", "same new) PARTITION BY LIST (same)");
        let table = table.replace("same of_enum)", "same of_enum) PARTITION BY LIST (same)");
        table.replacen(
            "PARTITION BY LIST (same)",
            "PARTITION BY LIST (same); CREATE TABLE p PARTITION OF t DEFAULT",
            1,
        )
    };
    let old_partitioned = &partitioned(old).replace("same new", "same of_enum");
    let new_partitioned = &partitioned(new);
    for (both, dropped, old, new, through_text) in [
        (vec![from, to], vec![], old, new, true),
        (vec![from, to, cast], vec![], old, new, false),
        (vec![to], vec![from], old, new, true),
        (vec![to], vec![from, cast], old, new, true),
        (vec![to], vec![from, implicit], old, new, true),
        (vec![from, to], vec![of_old], old_with_domain, new, true),
        (vec![to], vec![from, of_old], old_with_domain, new, true),
        (vec![to], vec![from], old_partitioned, new_partitioned, true),
    ] {
        let old: Vec<&str> = dropped.into_iter().chain([old]).collect();
        MigrationTestHelper::new()
            .await
            .run_migration_test(&both, &old, &[new], |steps, _| {
                let sql: String = steps
                    .iter()
                    .flat_map(|s| s.to_sql())
                    .map(|r| r.sql)
                    .collect();
                assert_eq!(sql.contains("::text"), through_text, "{sql}");
                assert!(!sql.contains(r#""same"::text"#), "{sql}");
                Ok(())
            })
            .await?;
    }
    Ok(())
}

/// PostgreSQL doesn't change the type of a column that a generated column reads,
/// or drop a function that one calls.
#[tokio::test]
async fn test_change_what_a_generated_column_uses() -> Result<()> {
    let double = |returns: &str| {
        format!(
            "CREATE FUNCTION double(bigint) RETURNS {returns} LANGUAGE sql IMMUTABLE
             AS 'SELECT ($1 * 2)::{returns}'"
        )
    };
    let table = |price: &str, rest: &str| {
        format!(
            "CREATE TABLE t (price {price}, id int, total bigint
             GENERATED ALWAYS AS (double(price::bigint)) STORED UNIQUE) {rest}"
        )
    };
    let rest = [
        "CREATE TABLE refs (total bigint REFERENCES t (total))",
        "CREATE INDEX total ON t (total)",
        "CREATE VIEW v AS SELECT total FROM t",
        "COMMENT ON COLUMN t.total IS 'twice the price'",
        "GRANT SELECT (total) ON t TO test_read_only",
    ];
    let schema = |returns: &str, price: &str| -> Vec<String> {
        let rest = rest.iter().map(ToString::to_string);
        [double(returns), table(price, "")]
            .into_iter()
            .chain(rest)
            .collect()
    };
    let old = schema("bigint", "int");
    let mut tripled = old.clone();
    tripled[1] = tripled[1].replace("(double(price::bigint))", "(double(price::bigint) + price)");
    for new in [
        schema("bigint", "bigint"),
        schema("integer", "int"),
        tripled,
    ] {
        let old: Vec<&str> = old.iter().map(String::as_str).collect();
        let new: Vec<&str> = new.iter().map(String::as_str).collect();
        MigrationTestHelper::new()
            .await
            .run_migration_test(&[], &old, &new, |_, _| Ok(()))
            .await?;
    }
    Ok(())
}
