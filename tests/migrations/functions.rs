use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::diff::operations::{
    CommentOperation, FunctionOperation, MigrationStep, OperationKind, SchemaOperation,
    SqlRenderer, TableOperation, TypeOperation, ViewOperation,
};

#[tokio::test]
async fn test_create_function_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema
        &["CREATE SCHEMA test_schema"],
        // Initial DB only: nothing extra (no function)
        &[],
        // Target DB only: add function
        &["CREATE OR REPLACE FUNCTION test_schema.add_numbers(a INTEGER, b INTEGER) RETURNS INTEGER AS $$ BEGIN RETURN a + b; END; $$ LANGUAGE plpgsql"],
        // Verification closure
        |steps, final_catalog| {
            // Should have CREATE FUNCTION step
            assert!(!steps.is_empty());
            let create_step = steps
                .iter()
                .find(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "add_numbers")
                })
                .expect("Should have CreateFunction step");

            match create_step {
                MigrationStep::Function(FunctionOperation::Create {
                    schema,
                    name,
                    definition,
                    ..
                }) => {
                    assert_eq!(schema, "test_schema");
                    assert_eq!(name, "add_numbers");
                    assert!(definition.contains("integer")); // PostgreSQL normalizes to lowercase
                    assert!(definition.contains("plpgsql"));
                }
                _ => panic!("Expected CreateFunction step"),
            }

            // Verify final state exactly
            assert_eq!(final_catalog.functions.len(), 1);

            let function = &final_catalog.functions[0];
            assert_eq!(function.schema, "test_schema");
            assert_eq!(function.name, "add_numbers");
            assert!(function.definition.contains("RETURNS integer"));

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_function_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema
        &["CREATE SCHEMA test_schema"],
        // Initial DB only: has function
        &["CREATE OR REPLACE FUNCTION test_schema.multiply_numbers(a INTEGER, b INTEGER) RETURNS INTEGER AS $$ BEGIN RETURN a * b; END; $$ LANGUAGE plpgsql"],
        // Target DB only: nothing extra (no function)
        &[],
        // Verification closure
        |steps, final_catalog| {
            // Should have DROP FUNCTION step
            assert!(!steps.is_empty());
            let drop_step = steps
                .iter()
                .find(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Drop { schema, name, .. })
                    if schema == "test_schema" && name == "multiply_numbers")
                })
                .expect("Should have DropFunction step");

            match drop_step {
                MigrationStep::Function(FunctionOperation::Drop {
                    schema,
                    name,
                    parameter_types,
                    ..
                }) => {
                    assert_eq!(schema, "test_schema");
                    assert_eq!(name, "multiply_numbers");
                    assert!(parameter_types.contains("integer"));
                }
                _ => panic!("Expected DropFunction step"),
            }

            // Verify final state exactly
            assert!(final_catalog.functions.is_empty());

            // Verify schema still exists but function is gone
            assert!(!final_catalog.schemas.is_empty());
            let test_schema = final_catalog
                .schemas
                .iter()
                .find(|s| s.name == "test_schema")
                .expect("Should have test_schema");
            assert_eq!(test_schema.name, "test_schema");

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_function_with_array_parameter() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema and custom type
        &[
            "CREATE TYPE item_status AS ENUM ('pending', 'active', 'completed')",
        ],
        // Initial DB only: function with array parameter
        &[
            "CREATE OR REPLACE FUNCTION process_items(statuses item_status[]) RETURNS INTEGER AS $$ BEGIN RETURN array_length(statuses, 1); END; $$ LANGUAGE plpgsql",
        ],
        // Target DB only: nothing extra (function removed)
        &[],
        // Verification closure
        |steps, final_catalog| {
            // Should have DROP FUNCTION step
            let drop_step = steps
                .iter()
                .find(|s| matches!(s, MigrationStep::Function(FunctionOperation::Drop { name, .. }) if name == "process_items"))
                .expect("Should have DROP FUNCTION step");

            match drop_step {
                MigrationStep::Function(FunctionOperation::Drop {
                    parameter_types, ..
                }) => {
                    // Critical: parameter_types should include array brackets
                    assert!(
                        parameter_types.contains("[]"),
                        "parameter_types should include array brackets, got: {}",
                        parameter_types
                    );
                    assert!(
                        parameter_types.contains("item_status"),
                        "parameter_types should include type name, got: {}",
                        parameter_types
                    );
                }
                _ => panic!("Expected DROP FUNCTION step"),
            }

            // Verify function is gone
            assert!(final_catalog.functions.is_empty());

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_function_with_mixed_case_custom_type() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: a custom type whose name requires quoting (mixed case)
        &[
            r#"CREATE TYPE "SubscriptionFrequency" AS ENUM ('monthly', 'yearly')"#,
        ],
        // Initial DB only: function taking the mixed-case type
        &[
            r#"CREATE OR REPLACE FUNCTION create_plan(freq "SubscriptionFrequency") RETURNS INTEGER AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql"#,
        ],
        // Target DB only: nothing extra (function removed)
        &[],
        |steps, final_catalog| {
            let drop_step = steps
                .iter()
                .find(|s| matches!(s, MigrationStep::Function(FunctionOperation::Drop { name, .. }) if name == "create_plan"))
                .expect("Should have DROP FUNCTION step");

            match drop_step {
                MigrationStep::Function(FunctionOperation::Drop {
                    parameter_types, ..
                }) => {
                    assert!(
                        parameter_types.contains("\"SubscriptionFrequency\""),
                        "parameter_types should quote the mixed-case type, got: {}",
                        parameter_types
                    );
                }
                _ => panic!("Expected DROP FUNCTION step"),
            }

            assert!(final_catalog.functions.is_empty());

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_replace_function_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema
        &["CREATE SCHEMA test_schema"],
        // Initial DB only: function with one implementation
        &["CREATE OR REPLACE FUNCTION test_schema.calculate(x INTEGER) RETURNS INTEGER AS $$ BEGIN RETURN x * 2; END; $$ LANGUAGE plpgsql"],
        // Target DB only: function with different implementation
        &["CREATE OR REPLACE FUNCTION test_schema.calculate(x INTEGER) RETURNS INTEGER AS $$ BEGIN RETURN x * 3; END; $$ LANGUAGE plpgsql"],
        // Verification closure
        |steps, final_catalog| {
            // Should have REPLACE FUNCTION step
            assert!(!steps.is_empty());
            let replace_step = steps
                .iter()
                .find(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Replace { schema, name, .. })
                    if schema == "test_schema" && name == "calculate")
                })
                .expect("Should have ReplaceFunction step");

            match replace_step {
                MigrationStep::Function(FunctionOperation::Replace {
                    schema,
                    name,
                    definition,
                    ..
                }) => {
                    assert_eq!(schema, "test_schema");
                    assert_eq!(name, "calculate");
                    assert!(definition.contains("x * 3"));
                }
                _ => panic!("Expected ReplaceFunction step"),
            }

            // Verify final state exactly
            assert_eq!(final_catalog.functions.len(), 1);

            let function = &final_catalog.functions[0];
            assert_eq!(function.schema, "test_schema");
            assert_eq!(function.name, "calculate");
            assert!(function.definition.contains("x * 3"));

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_function_dependency_on_custom_type() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: nothing (empty initial state)
        &[],
        // Initial DB only: nothing extra
        &[],
        // Target DB only: custom type and function that uses it
        &[
            "CREATE SCHEMA test_schema",
            "CREATE TYPE test_schema.priority AS ENUM ('low', 'medium', 'high')",
            "CREATE OR REPLACE FUNCTION test_schema.get_priority_level(p test_schema.priority) RETURNS TEXT AS $$ BEGIN RETURN p::text; END; $$ LANGUAGE plpgsql"
        ],
        // Verification closure
        |steps, final_catalog| {
            // Should have both CREATE SCHEMA, CREATE TYPE and CREATE FUNCTION steps
            let create_schema = steps.iter().any(|s| {
                matches!(s, MigrationStep::Schema(SchemaOperation::Create { name })
                    if name == "test_schema")
            });
            assert!(create_schema);

            let create_type = steps.iter().any(|s| {
                matches!(s, MigrationStep::Type(TypeOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "priority")
            });
            assert!(create_type);

            let create_function = steps.iter().any(|s| {
                matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "get_priority_level")
            });
            assert!(create_function);

            // Verify ordering: schema -> type -> function
            let create_schema_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Schema(SchemaOperation::Create { name })
                    if name == "test_schema")
                })
                .expect("Should have CreateSchema step");

            let create_type_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "priority")
                })
                .expect("Should have CreateType step");

            let create_function_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "get_priority_level")
                })
                .expect("Should have CreateFunction step");

            assert!(
                create_schema_pos < create_type_pos,
                "Schema should be created before type"
            );
            assert!(
                create_type_pos < create_function_pos,
                "Type should be created before function"
            );

            // Verify final state exactly
            assert_eq!(final_catalog.types.len(), 1);
            assert_eq!(final_catalog.functions.len(), 1);

            let function = &final_catalog.functions[0];
            assert_eq!(function.schema, "test_schema");
            assert_eq!(function.name, "get_priority_level");

            let custom_type = &final_catalog.types[0];
            assert_eq!(custom_type.schema, "test_schema");
            assert_eq!(custom_type.name, "priority");

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_function_dependency_on_table() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: nothing (empty initial state)
        &[],
        // Initial DB only: nothing extra
        &[],
        // Target DB only: table and function that operates on it
        &[
            "CREATE SCHEMA test_schema",
            "CREATE TABLE test_schema.users (id INTEGER, name TEXT, active BOOLEAN)",
            "CREATE OR REPLACE FUNCTION test_schema.count_active_users() RETURNS INTEGER AS $$ BEGIN RETURN (SELECT COUNT(*) FROM test_schema.users WHERE active = true); END; $$ LANGUAGE plpgsql"
        ],
        // Verification closure
        |steps, final_catalog| {
            // Should have both CREATE TABLE and CREATE FUNCTION steps
            let create_table = steps.iter().any(|s| {
                matches!(s, MigrationStep::Table(TableOperation::Create { schema, name, .. })
                    if schema == "test_schema" && name == "users")
            });
            assert!(create_table);

            let create_function = steps.iter().any(|s| {
                matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
            if schema == "test_schema" && name == "count_active_users")
            });
            assert!(create_function);

            // NOTE: Functions only track signature-level dependencies (parameter/return types)
            // PostgreSQL does NOT record table/view references in pg_depend for function bodies.
            // This is a fundamental PostgreSQL limitation that affects all procedural languages.
            // Workaround: Use file-based dependencies via `-- require:` comments in schema files.
            // For now, just verify that both steps exist

            // Verify final state exactly
            assert_eq!(final_catalog.tables.len(), 1);
            assert_eq!(final_catalog.functions.len(), 1);

            let function = &final_catalog.functions[0];
            assert_eq!(function.schema, "test_schema");
            assert_eq!(function.name, "count_active_users");

            let table = &final_catalog.tables[0];
            assert_eq!(table.schema, "test_schema");
            assert_eq!(table.name, "users");

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_cross_schema_function_dependencies() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: nothing (empty initial state)
        &[],
        // Initial DB only: nothing extra
        &[],
        // Target DB only: table in one schema, function in another that references it
        &[
            "CREATE SCHEMA data_schema",
            "CREATE SCHEMA api_schema",
            "CREATE TABLE data_schema.products (id INTEGER, name TEXT, price DECIMAL)",
            "CREATE OR REPLACE FUNCTION api_schema.get_product_count() RETURNS INTEGER AS $$ BEGIN RETURN (SELECT COUNT(*) FROM data_schema.products); END; $$ LANGUAGE plpgsql"
        ],
        // Verification closure
        |steps, final_catalog| {
            // Should have CREATE SCHEMA, CREATE TABLE and CREATE FUNCTION steps
            let create_data_schema = steps.iter().any(|s| {
                matches!(s, MigrationStep::Schema(SchemaOperation::Create { name })
            if name == "data_schema")
            });
            assert!(create_data_schema);

            let create_api_schema = steps.iter().any(|s| {
                matches!(s, MigrationStep::Schema(SchemaOperation::Create { name })
            if name == "api_schema")
            });
            assert!(create_api_schema);

            let create_table = steps.iter().any(|s| {
                matches!(s, MigrationStep::Table(TableOperation::Create { schema, name, .. })
            if schema == "data_schema" && name == "products")
            });
            assert!(create_table);

            let create_function = steps.iter().any(|s| {
                matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
            if schema == "api_schema" && name == "get_product_count")
            });
            assert!(create_function);

            // Verify ordering: schemas -> table -> function
            let create_data_schema_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Schema(SchemaOperation::Create { name })
            if name == "data_schema")
                })
                .expect("Should have CreateSchema step for data_schema");

            let create_api_schema_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Schema(SchemaOperation::Create { name })
            if name == "api_schema")
                })
                .expect("Should have CreateSchema step for api_schema");

            let create_table_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Table(TableOperation::Create { schema, name, .. })
            if schema == "data_schema" && name == "products")
                })
                .expect("Should have CreateTable step");

            let create_function_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
            if schema == "api_schema" && name == "get_product_count")
                })
                .expect("Should have CreateFunction step");

            assert!(
                create_data_schema_pos < create_table_pos,
                "Data schema should be created before table"
            );
            assert!(
                create_api_schema_pos < create_function_pos,
                "API schema should be created before function"
            );
            assert!(
                create_table_pos < create_function_pos,
                "Table should be created before function that references it"
            );

            // Verify final state exactly
            assert!(final_catalog.schemas.len() >= 2);
            assert_eq!(final_catalog.tables.len(), 1);
            assert_eq!(final_catalog.functions.len(), 1);

            // Verify both schemas exist
            let data_schema = final_catalog
                .schemas
                .iter()
                .find(|s| s.name == "data_schema")
                .expect("Should have data_schema");
            assert_eq!(data_schema.name, "data_schema");

            let api_schema = final_catalog
                .schemas
                .iter()
                .find(|s| s.name == "api_schema")
                .expect("Should have api_schema");
            assert_eq!(api_schema.name, "api_schema");

            // Verify table and function
            let table = &final_catalog.tables[0];
            assert_eq!(table.schema, "data_schema");
            assert_eq!(table.name, "products");

            let function = &final_catalog.functions[0];
            assert_eq!(function.schema, "api_schema");
            assert_eq!(function.name, "get_product_count");

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_function_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema and function
        &[
            "CREATE SCHEMA test_schema",
            "CREATE OR REPLACE FUNCTION test_schema.calculate_total(price DECIMAL, tax_rate DECIMAL) RETURNS DECIMAL AS $$ BEGIN RETURN price * (1 + tax_rate); END; $$ LANGUAGE plpgsql"
        ],
        // Initial DB only: nothing extra (no comment)
        &[],
        // Target DB only: add comment
        &["COMMENT ON FUNCTION test_schema.calculate_total(DECIMAL, DECIMAL) IS 'Calculates total price including tax'"],
        // Verification closure
        |steps, final_catalog| {
            // Should have SET FUNCTION COMMENT step
            assert!(!steps.is_empty());
            let comment_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::Comment(CommentOperation::Set { target, comment })
                    if target.schema() == "test_schema" && target.name() == "calculate_total" && comment == "Calculates total price including tax")
            }).expect("Should have SetFunctionComment step");

            match comment_step {
                MigrationStep::Comment(CommentOperation::Set { target, comment }) => {
                    assert_eq!(target.schema(), "test_schema");
                    assert_eq!(target.name(), "calculate_total");
                    assert_eq!(comment, "Calculates total price including tax");
                }
                _ => panic!("Expected SetFunctionComment step"),
            }

            // Verify final state
            assert_eq!(final_catalog.functions.len(), 1);

            let commented_function = &final_catalog.functions[0];
            assert_eq!(commented_function.schema, "test_schema");
            assert_eq!(commented_function.name, "calculate_total");
            assert_eq!(commented_function.comment, Some("Calculates total price including tax".to_string()));

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_procedure_comment_migration() -> Result<()> {
    // Regression: procedures must be commented with `COMMENT ON PROCEDURE`, not
    // `COMMENT ON FUNCTION` (PostgreSQL rejects the latter as "not a function").
    // Because the migration is applied to a fresh database, the wrong keyword
    // would fail at apply time.
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[
                "CREATE SCHEMA test_schema",
                "CREATE PROCEDURE test_schema.do_thing(x integer) LANGUAGE plpgsql AS $$ BEGIN END $$",
            ],
            // Initial DB only: no comment
            &[],
            // Target DB only: comment on the procedure
            &["COMMENT ON PROCEDURE test_schema.do_thing(integer) IS 'does a thing'"],
            |steps, final_catalog| {
                // The emitted comment step must render the PROCEDURE keyword.
                let comment_step = steps
                    .iter()
                    .find(|s| {
                        matches!(
                            s,
                            MigrationStep::Comment(CommentOperation::Set { target, .. }) if target.name() == "do_thing"
                        )
                    })
                    .expect("Should have a procedure comment step");

                let sql = comment_step.to_sql();
                assert!(
                    sql.iter().any(|r| r.sql.contains("COMMENT ON PROCEDURE")),
                    "expected COMMENT ON PROCEDURE, got: {:?}",
                    sql.iter().map(|r| &r.sql).collect::<Vec<_>>()
                );

                // Round-trip: comment present after applying to a fresh DB.
                let proc = final_catalog
                    .functions
                    .iter()
                    .find(|f| f.name == "do_thing")
                    .expect("procedure should exist after migration");
                assert_eq!(proc.comment, Some("does a thing".to_string()));

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_function_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema and function
        &[
            "CREATE SCHEMA test_schema",
            "CREATE OR REPLACE FUNCTION test_schema.calculate_total(price DECIMAL, tax_rate DECIMAL) RETURNS DECIMAL AS $$ BEGIN RETURN price * (1 + tax_rate); END; $$ LANGUAGE plpgsql"
        ],
        // Initial DB only: has comment
        &["COMMENT ON FUNCTION test_schema.calculate_total(DECIMAL, DECIMAL) IS 'Calculates total price including tax'"],
        // Target DB only: nothing extra (no comment)
        &[],
        // Verification closure
        |steps, final_catalog| {
            // Should have DROP FUNCTION COMMENT step
            assert!(!steps.is_empty());
            let comment_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::Comment(CommentOperation::Drop { target })
                    if target.schema() == "test_schema" && target.name() == "calculate_total")
            }).expect("Should have DropFunctionComment step");

            match comment_step {
                MigrationStep::Comment(CommentOperation::Drop { target }) => {
                    assert_eq!(target.schema(), "test_schema");
                    assert_eq!(target.name(), "calculate_total");
                }
                _ => panic!("Expected DropFunctionComment step"),
            }

            // Verify final state
            assert_eq!(final_catalog.functions.len(), 1);

            let uncommented_function = &final_catalog.functions[0];
            assert_eq!(uncommented_function.schema, "test_schema");
            assert_eq!(uncommented_function.name, "calculate_total");
            assert_eq!(uncommented_function.comment, None);

            Ok(())
        }
    ).await?;

    Ok(())
}

// Tests for overloaded functions (same name, different signatures)

#[tokio::test]
async fn test_overloaded_functions_all_preserved() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: nothing
        &[],
        // Initial DB only: nothing
        &[],
        // Target DB only: multiple overloaded functions
        &[
            "CREATE SCHEMA test_schema",
            // Overloaded function with no arguments
            "CREATE OR REPLACE FUNCTION test_schema.format_value() RETURNS TEXT AS $$ BEGIN RETURN 'default'; END; $$ LANGUAGE plpgsql",
            // Overloaded function with integer argument
            "CREATE OR REPLACE FUNCTION test_schema.format_value(val INTEGER) RETURNS TEXT AS $$ BEGIN RETURN val::text; END; $$ LANGUAGE plpgsql",
            // Overloaded function with text argument
            "CREATE OR REPLACE FUNCTION test_schema.format_value(val TEXT) RETURNS TEXT AS $$ BEGIN RETURN val; END; $$ LANGUAGE plpgsql",
            // Overloaded function with two arguments
            "CREATE OR REPLACE FUNCTION test_schema.format_value(val INTEGER, prefix TEXT) RETURNS TEXT AS $$ BEGIN RETURN prefix || val::text; END; $$ LANGUAGE plpgsql",
        ],
        |steps, final_catalog| {
            // Should have 4 CREATE FUNCTION steps for the overloaded functions
            let create_steps: Vec<_> = steps
                .iter()
                .filter(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
                        if schema == "test_schema" && name == "format_value")
                })
                .collect();

            assert_eq!(create_steps.len(), 4, "Should have 4 CreateFunction steps for overloaded functions");

            // Verify final state - all 4 overloaded functions should exist
            let format_value_functions: Vec<_> = final_catalog
                .functions
                .iter()
                .filter(|f| f.schema == "test_schema" && f.name == "format_value")
                .collect();

            assert_eq!(
                format_value_functions.len(),
                4,
                "All 4 overloaded functions should be preserved in catalog"
            );

            // Verify each overload has unique arguments
            let mut arguments: Vec<_> = format_value_functions.iter().map(|f| &f.arguments).collect();
            arguments.sort();
            assert_eq!(
                arguments.len(),
                4,
                "Should have 4 unique argument signatures"
            );

            // Verify the different argument patterns exist (order may vary)
            let has_no_args = format_value_functions.iter().any(|f| f.arguments.is_empty());
            let has_int_arg = format_value_functions.iter().any(|f| f.arguments == "val integer");
            let has_text_arg = format_value_functions.iter().any(|f| f.arguments == "val text");
            let has_two_args = format_value_functions.iter().any(|f| f.arguments == "val integer, prefix text");

            assert!(has_no_args, "Should have function with no arguments");
            assert!(has_int_arg, "Should have function with integer argument");
            assert!(has_text_arg, "Should have function with text argument");
            assert!(has_two_args, "Should have function with two arguments");

            Ok(())
        },
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_single_overload() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema and three overloads
        &[
            "CREATE SCHEMA test_schema",
            "CREATE OR REPLACE FUNCTION test_schema.convert(val INTEGER) RETURNS TEXT AS $$ BEGIN RETURN val::text; END; $$ LANGUAGE plpgsql",
            "CREATE OR REPLACE FUNCTION test_schema.convert(val DECIMAL) RETURNS TEXT AS $$ BEGIN RETURN val::text; END; $$ LANGUAGE plpgsql",
            "CREATE OR REPLACE FUNCTION test_schema.convert(val BOOLEAN) RETURNS TEXT AS $$ BEGIN RETURN val::text; END; $$ LANGUAGE plpgsql",
        ],
        // Initial DB only: nothing extra
        &[],
        // Target DB only: drop one overload (the BOOLEAN one)
        &["DROP FUNCTION test_schema.convert(BOOLEAN)"],
        |steps, final_catalog| {
            // Should have exactly 1 DROP FUNCTION step for the BOOLEAN overload
            let drop_steps: Vec<_> = steps
                .iter()
                .filter(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Drop { schema, name, .. })
                        if schema == "test_schema" && name == "convert")
                })
                .collect();

            assert_eq!(drop_steps.len(), 1, "Should have exactly 1 DropFunction step");

            // Verify the dropped function is the BOOLEAN overload
            match drop_steps[0] {
                MigrationStep::Function(FunctionOperation::Drop { parameter_types, .. }) => {
                    assert!(
                        parameter_types.contains("boolean"),
                        "Should drop the BOOLEAN overload, got: {}",
                        parameter_types
                    );
                }
                _ => panic!("Expected DropFunction step"),
            }

            // Verify final state - 2 overloads should remain
            let convert_functions: Vec<_> = final_catalog
                .functions
                .iter()
                .filter(|f| f.schema == "test_schema" && f.name == "convert")
                .collect();

            assert_eq!(
                convert_functions.len(),
                2,
                "Should have 2 remaining overloads"
            );

            // Verify BOOLEAN overload is gone
            let has_boolean = convert_functions.iter().any(|f| f.arguments.contains("boolean"));
            assert!(!has_boolean, "BOOLEAN overload should be dropped");

            // Verify other overloads still exist
            let has_integer = convert_functions.iter().any(|f| f.arguments.contains("integer"));
            let has_numeric = convert_functions.iter().any(|f| f.arguments.contains("numeric"));
            assert!(has_integer, "INTEGER overload should remain");
            assert!(has_numeric, "DECIMAL (numeric) overload should remain");

            Ok(())
        },
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn test_replace_single_overload() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema and two overloads
        &[
            "CREATE SCHEMA test_schema",
            "CREATE OR REPLACE FUNCTION test_schema.multiply(a INTEGER) RETURNS INTEGER AS $$ BEGIN RETURN a * 2; END; $$ LANGUAGE plpgsql",
            "CREATE OR REPLACE FUNCTION test_schema.multiply(a INTEGER, b INTEGER) RETURNS INTEGER AS $$ BEGIN RETURN a * b; END; $$ LANGUAGE plpgsql",
        ],
        // Initial DB only: nothing extra
        &[],
        // Target DB only: modify only the single-argument overload
        &[
            "CREATE OR REPLACE FUNCTION test_schema.multiply(a INTEGER) RETURNS INTEGER AS $$ BEGIN RETURN a * 10; END; $$ LANGUAGE plpgsql",
        ],
        |steps, final_catalog| {
            // Should have exactly 1 REPLACE FUNCTION step for the single-argument overload
            let replace_steps: Vec<_> = steps
                .iter()
                .filter(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Replace { schema, name, .. })
                        if schema == "test_schema" && name == "multiply")
                })
                .collect();

            assert_eq!(replace_steps.len(), 1, "Should have exactly 1 ReplaceFunction step");

            // Verify the replaced function contains the new implementation
            match replace_steps[0] {
                MigrationStep::Function(FunctionOperation::Replace { definition, arguments, .. }) => {
                    assert!(
                        definition.contains("a * 10"),
                        "Should have new implementation (a * 10)"
                    );
                    assert_eq!(arguments, "a integer", "Should be the single-argument overload");
                }
                _ => panic!("Expected ReplaceFunction step"),
            }

            // Verify final state - both overloads should exist
            let multiply_functions: Vec<_> = final_catalog
                .functions
                .iter()
                .filter(|f| f.schema == "test_schema" && f.name == "multiply")
                .collect();

            assert_eq!(
                multiply_functions.len(),
                2,
                "Both overloads should exist"
            );

            // Verify the single-argument overload was updated
            let single_arg = multiply_functions
                .iter()
                .find(|f| f.arguments == "a integer")
                .expect("Should have single-argument overload");
            assert!(
                single_arg.definition.contains("a * 10"),
                "Single-argument overload should have new implementation"
            );

            // Verify the two-argument overload is unchanged
            let two_args = multiply_functions
                .iter()
                .find(|f| f.arguments == "a integer, b integer")
                .expect("Should have two-argument overload");
            assert!(
                two_args.definition.contains("a * b"),
                "Two-argument overload should be unchanged"
            );

            Ok(())
        },
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn test_add_new_overload() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema and one function
        &[
            "CREATE SCHEMA test_schema",
            "CREATE OR REPLACE FUNCTION test_schema.parse_value(val TEXT) RETURNS TEXT AS $$ BEGIN RETURN val; END; $$ LANGUAGE plpgsql",
        ],
        // Initial DB only: nothing extra
        &[],
        // Target DB only: add a new overload
        &[
            "CREATE OR REPLACE FUNCTION test_schema.parse_value(val TEXT, default_val TEXT) RETURNS TEXT AS $$ BEGIN RETURN COALESCE(val, default_val); END; $$ LANGUAGE plpgsql",
        ],
        |steps, final_catalog| {
            // Should have exactly 1 CREATE FUNCTION step for the new overload
            let create_steps: Vec<_> = steps
                .iter()
                .filter(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
                        if schema == "test_schema" && name == "parse_value")
                })
                .collect();

            assert_eq!(create_steps.len(), 1, "Should have exactly 1 CreateFunction step for new overload");

            // Verify the created function has two arguments
            match create_steps[0] {
                MigrationStep::Function(FunctionOperation::Create { arguments, .. }) => {
                    assert!(
                        arguments.contains("default_val"),
                        "Should create the two-argument overload"
                    );
                }
                _ => panic!("Expected CreateFunction step"),
            }

            // Verify final state - both overloads should exist
            let parse_value_functions: Vec<_> = final_catalog
                .functions
                .iter()
                .filter(|f| f.schema == "test_schema" && f.name == "parse_value")
                .collect();

            assert_eq!(
                parse_value_functions.len(),
                2,
                "Both overloads should exist"
            );

            Ok(())
        },
    )
    .await?;

    Ok(())
}

/// A function that returns the table's row type depends on the type as a whole,
/// not on any column, so PostgreSQL retypes the column without touching it and
/// the plan leaves it alone.
#[tokio::test]
async fn test_row_type_function_survives_column_type_change() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema
            &["CREATE SCHEMA app"],
            // Initial DB: table and function that returns table composite type
            &[
                "CREATE TABLE app.users (id SERIAL PRIMARY KEY, tenant_id SMALLINT NOT NULL)",
                "CREATE OR REPLACE FUNCTION app.get_user(user_id INTEGER) RETURNS app.users AS $$ SELECT * FROM app.users WHERE id = user_id; $$ LANGUAGE sql",
            ],
            // Target DB: column type changed
            &[
                "CREATE TABLE app.users (id SERIAL PRIMARY KEY, tenant_id BIGINT NOT NULL)",
                "CREATE OR REPLACE FUNCTION app.get_user(user_id INTEGER) RETURNS app.users AS $$ SELECT * FROM app.users WHERE id = user_id; $$ LANGUAGE sql",
            ],
            |steps, _| {
                let has_alter_type = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Table(TableOperation::Alter { actions, .. })
                        if actions.iter().any(|a| matches!(a, pgmt::diff::operations::ColumnAction::AlterType { .. })))
                });
                assert!(has_alter_type, "Should have ALTER COLUMN TYPE");

                let touches_function = steps
                    .iter()
                    .any(|s| matches!(s, MigrationStep::Function(_)));
                assert!(
                    !touches_function,
                    "a function on the row type must not be dropped or recreated"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_no_function_cascade_without_column_type_change() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema
            &["CREATE SCHEMA app"],
            // Initial DB: table and function
            &[
                "CREATE TABLE app.users (id SERIAL PRIMARY KEY, name TEXT)",
                "CREATE OR REPLACE FUNCTION app.get_user(user_id INTEGER) RETURNS app.users AS $$ SELECT * FROM app.users WHERE id = user_id; $$ LANGUAGE sql",
            ],
            // Target DB: add a column (not type change)
            &[
                "CREATE TABLE app.users (id SERIAL PRIMARY KEY, name TEXT, email TEXT)",
                "CREATE OR REPLACE FUNCTION app.get_user(user_id INTEGER) RETURNS app.users AS $$ SELECT * FROM app.users WHERE id = user_id; $$ LANGUAGE sql",
            ],
            |steps, final_catalog| {
                // Should NOT cascade the function - only adding a column
                let drop_func = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Drop { schema, name, .. })
                        if schema == "app" && name == "get_user")
                });
                let create_func = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
                        if schema == "app" && name == "get_user")
                });

                assert!(!drop_func, "Should NOT drop function when only adding columns");
                assert!(!create_func, "Should NOT create function when only adding columns");

                // Verify function still exists
                assert!(
                    final_catalog
                        .functions
                        .iter()
                        .any(|f| f.name == "get_user"),
                    "Function should still exist"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Test that when a column is dropped and a BEGIN ATOMIC function depends on it,
/// the function is dropped first before the column can be dropped.
/// PostgreSQL 14+ requires this ordering due to column-level pg_depend entries.
#[tokio::test]
async fn test_begin_atomic_column_drop_cascade() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    // Skip if PostgreSQL < 14 (BEGIN ATOMIC not supported)
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }

    helper
        .run_migration_test(
            // Both DBs: schema
            &["CREATE SCHEMA app"],
            // Initial DB: table with column and BEGIN ATOMIC function using it
            &[
                "CREATE TABLE app.work_orders (id UUID PRIMARY KEY, assignee TEXT, notes TEXT)",
                "CREATE FUNCTION app.clear_assignee(p_id UUID) RETURNS void LANGUAGE sql BEGIN ATOMIC UPDATE app.work_orders SET assignee = NULL WHERE id = p_id; END",
            ],
            // Target DB: column dropped, function removed
            &[
                "CREATE TABLE app.work_orders (id UUID PRIMARY KEY, notes TEXT)",
            ],
            |steps, final_catalog| {
                // Should have DROP FUNCTION step
                let drop_func = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Drop { schema, name, .. })
                        if schema == "app" && name == "clear_assignee")
                });
                assert!(drop_func, "Should have DROP FUNCTION for clear_assignee");

                // Should have ALTER TABLE with DROP COLUMN
                let drop_column = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Table(TableOperation::Alter { actions, .. })
                        if actions.iter().any(|a| matches!(a, pgmt::diff::operations::ColumnAction::Drop { name } if name == "assignee")))
                });
                assert!(drop_column, "Should have DROP COLUMN assignee");

                // Verify ordering: DROP FUNCTION before DROP COLUMN
                let drop_func_pos = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::Function(FunctionOperation::Drop { schema, name, .. })
                            if schema == "app" && name == "clear_assignee")
                    });
                let drop_column_pos = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::Table(TableOperation::Alter { actions, .. })
                            if actions.iter().any(|a| matches!(a, pgmt::diff::operations::ColumnAction::Drop { name } if name == "assignee")))
                    });

                assert!(
                    drop_func_pos.unwrap() < drop_column_pos.unwrap(),
                    "DROP FUNCTION should come before DROP COLUMN (positions: func={:?}, col={:?})",
                    drop_func_pos,
                    drop_column_pos
                );

                // Verify final state: function gone, column gone
                assert!(
                    !final_catalog.functions.iter().any(|f| f.name == "clear_assignee"),
                    "Function should be dropped"
                );
                let table = final_catalog
                    .tables
                    .iter()
                    .find(|t| t.name == "work_orders")
                    .expect("Table should exist");
                assert!(
                    !table.columns.iter().any(|c| c.name == "assignee"),
                    "Column assignee should be dropped"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Test BEGIN ATOMIC function cascade when column is dropped but function is updated
/// to use different columns (function survives with different deps).
#[tokio::test]
async fn test_begin_atomic_function_updated_on_column_drop() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    // Skip if PostgreSQL < 14 (BEGIN ATOMIC not supported)
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }

    helper
        .run_migration_test(
            // Both DBs: schema
            &["CREATE SCHEMA app"],
            // Initial DB: table with column A, function using A
            &[
                "CREATE TABLE app.items (id SERIAL PRIMARY KEY, old_status TEXT, new_status TEXT)",
                "CREATE FUNCTION app.update_item(p_id INTEGER) RETURNS void LANGUAGE sql BEGIN ATOMIC UPDATE app.items SET old_status = 'archived' WHERE id = p_id; END",
            ],
            // Target DB: column A dropped, function updated to use column B
            &[
                "CREATE TABLE app.items (id SERIAL PRIMARY KEY, new_status TEXT)",
                "CREATE FUNCTION app.update_item(p_id INTEGER) RETURNS void LANGUAGE sql BEGIN ATOMIC UPDATE app.items SET new_status = 'active' WHERE id = p_id; END",
            ],
            |steps, final_catalog| {
                // Should cascade: DROP FUNCTION → DROP COLUMN → CREATE FUNCTION
                // Or: DROP FUNCTION → ALTER → CREATE FUNCTION (if implemented as replace split)

                let drop_func = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Drop { name, .. })
                        if name == "update_item")
                });
                let create_func = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { name, .. })
                        if name == "update_item")
                });

                assert!(drop_func, "Should have DROP FUNCTION");
                assert!(create_func, "Should have CREATE FUNCTION");

                // Verify final state: function exists with updated definition
                let func = final_catalog
                    .functions
                    .iter()
                    .find(|f| f.name == "update_item")
                    .expect("Function should exist");
                assert!(
                    func.definition.contains("new_status"),
                    "Function should use new_status column"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Test that cascade works when parameter NAME changes (but type stays same) along with column drop.
/// PostgreSQL considers functions with same parameter types but different names to be the same function.
/// The cascade lookup must use signature matching (types only), not the exact arguments string.
#[tokio::test]
async fn test_begin_atomic_cascade_with_parameter_name_change() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    // Skip if PostgreSQL < 14 (BEGIN ATOMIC not supported)
    if helper.pg_major_version().await < 14 {
        return Ok(());
    }

    helper
        .run_migration_test(
            // Both DBs: schema
            &["CREATE SCHEMA app"],
            // Initial DB: table with 'assignee' column, function with 'p_assignee' parameter
            &[
                "CREATE TABLE app.work_orders (id SERIAL PRIMARY KEY, action TEXT, assignee TEXT)",
                "CREATE FUNCTION app.create_work_order(p_action TEXT, p_assignee TEXT) RETURNS void LANGUAGE sql BEGIN ATOMIC INSERT INTO app.work_orders (action, assignee) VALUES (p_action, p_assignee); END",
            ],
            // Target DB: column renamed to 'assignee_member_id', parameter renamed to 'p_assignee_member_id'
            // Same parameter TYPES (TEXT), different NAMES
            &[
                "CREATE TABLE app.work_orders (id SERIAL PRIMARY KEY, action TEXT, assignee_member_id TEXT)",
                "CREATE FUNCTION app.create_work_order(p_action TEXT, p_assignee_member_id TEXT) RETURNS void LANGUAGE sql BEGIN ATOMIC INSERT INTO app.work_orders (action, assignee_member_id) VALUES (p_action, p_assignee_member_id); END",
            ],
            |steps, final_catalog| {
                // Should cascade with DROP + CREATE (not Replace)
                // because the old function depends on the 'assignee' column being dropped
                let drop_func = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Drop { name, .. })
                        if name == "create_work_order")
                });
                let create_func = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { name, .. })
                        if name == "create_work_order")
                });
                let replace_func = steps.iter().any(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Replace { name, .. })
                        if name == "create_work_order")
                });

                assert!(drop_func, "Should have DROP FUNCTION (cascade due to column drop)");
                assert!(create_func, "Should have CREATE FUNCTION (cascade recreation)");
                assert!(!replace_func, "Should NOT have REPLACE (should be filtered by cascade)");

                // Verify ordering: DROP FUNCTION before DROP COLUMN, CREATE FUNCTION after
                let drop_func_pos = steps.iter().position(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Drop { name, .. })
                        if name == "create_work_order")
                });
                let drop_column_pos = steps.iter().position(|s| {
                    matches!(s, MigrationStep::Table(TableOperation::Alter { actions, .. })
                        if actions.iter().any(|a| matches!(a, pgmt::diff::operations::ColumnAction::Drop { name } if name == "assignee")))
                });
                let create_func_pos = steps.iter().position(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { name, .. })
                        if name == "create_work_order")
                });

                if let (Some(drop_f), Some(drop_c), Some(create_f)) = (drop_func_pos, drop_column_pos, create_func_pos) {
                    assert!(
                        drop_f < drop_c,
                        "DROP FUNCTION should come before DROP COLUMN"
                    );
                    assert!(
                        drop_c < create_f,
                        "CREATE FUNCTION should come after DROP COLUMN"
                    );
                }

                // Verify final state
                let func = final_catalog
                    .functions
                    .iter()
                    .find(|f| f.name == "create_work_order")
                    .expect("Function should exist");
                assert!(
                    func.definition.contains("assignee_member_id"),
                    "Function should use new column name"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// When a function's signature changes (adding a parameter with DEFAULT), dependent views
/// must be cascaded even though the view text is unchanged. PostgreSQL resolves the call
/// to the new overload via the default, but the old overload can't be dropped while the
/// view still depends on it.
#[tokio::test]
async fn test_function_signature_change_cascades_to_view() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema and table
            &[
                "CREATE SCHEMA app",
                "CREATE TABLE app.users (id SERIAL PRIMARY KEY, name TEXT, score INTEGER)",
            ],
            // Initial DB: single-param function + view using it
            &[
                "CREATE FUNCTION app.calculate_score(user_id INTEGER) RETURNS INTEGER AS $$ SELECT score FROM app.users WHERE id = user_id; $$ LANGUAGE sql",
                "CREATE VIEW app.user_rankings AS SELECT id, name, app.calculate_score(id) as computed_score FROM app.users",
            ],
            // Target DB: function with added param (has DEFAULT) + same view text
            &[
                "CREATE FUNCTION app.calculate_score(user_id INTEGER, include_bonus BOOLEAN DEFAULT false) RETURNS INTEGER AS $$ SELECT score FROM app.users WHERE id = user_id; $$ LANGUAGE sql",
                "CREATE VIEW app.user_rankings AS SELECT id, name, app.calculate_score(id) as computed_score FROM app.users",
            ],
            |steps, final_catalog| {
                // Should cascade: DROP view → DROP function(integer) → CREATE function(integer, boolean) → CREATE view
                let drop_view = steps.iter().position(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Drop { schema, name })
                        if schema == "app" && name == "user_rankings")
                });
                let drop_func = steps.iter().position(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Drop { schema, name, .. })
                        if schema == "app" && name == "calculate_score")
                });
                let create_func = steps.iter().position(|s| {
                    matches!(s, MigrationStep::Function(FunctionOperation::Create { schema, name, .. })
                        if schema == "app" && name == "calculate_score")
                });
                let create_view = steps.iter().position(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Create { schema, name, .. })
                        if schema == "app" && name == "user_rankings")
                });

                assert!(drop_view.is_some(), "Should have DROP VIEW (cascade)");
                assert!(drop_func.is_some(), "Should have DROP FUNCTION (old signature)");
                assert!(create_func.is_some(), "Should have CREATE FUNCTION (new signature)");
                assert!(create_view.is_some(), "Should have CREATE VIEW (cascade recreation)");

                let (dv, df, cf, cv) = (
                    drop_view.unwrap(),
                    drop_func.unwrap(),
                    create_func.unwrap(),
                    create_view.unwrap(),
                );

                assert!(dv < df, "DROP VIEW should come before DROP FUNCTION");
                assert!(df < cf, "DROP FUNCTION should come before CREATE FUNCTION");
                assert!(cf < cv, "CREATE FUNCTION should come before CREATE VIEW");

                // Verify final state
                let func = final_catalog
                    .functions
                    .iter()
                    .find(|f| f.name == "calculate_score")
                    .expect("Function should exist");
                assert_eq!(func.parameters.len(), 2, "Function should have 2 parameters");

                let view = final_catalog
                    .views
                    .iter()
                    .find(|v| v.name == "user_rankings")
                    .expect("View should exist");
                assert_eq!(view.name, "user_rankings");

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Cascade should work transitively through view chains when a function signature changes.
/// Function → View A → View B: all must be dropped and recreated.
#[tokio::test]
async fn test_function_signature_change_cascades_through_view_chain() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema
            &["CREATE SCHEMA app"],
            // Initial DB: function + view1 (uses function) + view2 (uses view1)
            &[
                "CREATE FUNCTION app.get_status() RETURNS TEXT AS $$ SELECT 'active'; $$ LANGUAGE sql",
                "CREATE VIEW app.status_view AS SELECT app.get_status() as status",
                "CREATE VIEW app.status_summary AS SELECT status FROM app.status_view",
            ],
            // Target DB: function signature changes + same view texts
            &[
                "CREATE FUNCTION app.get_status(fallback TEXT DEFAULT 'unknown') RETURNS TEXT AS $$ SELECT 'active'; $$ LANGUAGE sql",
                "CREATE VIEW app.status_view AS SELECT app.get_status() as status",
                "CREATE VIEW app.status_summary AS SELECT status FROM app.status_view",
            ],
            |steps, final_catalog| {
                // Should cascade BOTH views
                let has_drop_view1 = steps.iter().any(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Drop { name, .. })
                        if name == "status_view")
                });
                let has_drop_view2 = steps.iter().any(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Drop { name, .. })
                        if name == "status_summary")
                });
                let has_create_view1 = steps.iter().any(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Create { name, .. })
                        if name == "status_view")
                });
                let has_create_view2 = steps.iter().any(|s| {
                    matches!(s, MigrationStep::View(ViewOperation::Create { name, .. })
                        if name == "status_summary")
                });

                assert!(has_drop_view1, "Should cascade DROP status_view");
                assert!(has_drop_view2, "Should cascade DROP status_summary (transitive)");
                assert!(has_create_view1, "Should cascade CREATE status_view");
                assert!(has_create_view2, "Should cascade CREATE status_summary");

                // Verify final state
                assert_eq!(
                    final_catalog.functions.iter().filter(|f| f.name == "get_status").count(),
                    1,
                    "Should have exactly one get_status function"
                );
                assert_eq!(
                    final_catalog.views.iter().filter(|v| v.name == "status_view" || v.name == "status_summary").count(),
                    2,
                    "Should have both views"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// PostgreSQL doesn't record that one of these calls another, and creates none
/// before the one it calls. Neither order by name would work.
#[tokio::test]
async fn test_functions_are_created_in_the_order_they_were_written() -> Result<()> {
    let functions = [
        "CREATE FUNCTION c() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION a() RETURNS int LANGUAGE sql AS 'SELECT c()'",
        "CREATE FUNCTION b() RETURNS int LANGUAGE sql AS 'SELECT a()'",
    ];
    let helper = MigrationTestHelper::new().await;
    for already_there in 0..functions.len() {
        helper
            .run_migration_test(&[], &functions[..already_there], &functions, |_, _| Ok(()))
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_changed_function_calls_a_new_one() -> Result<()> {
    MigrationTestHelper::new()
        .await
        .run_migration_test(
            &[],
            &["CREATE FUNCTION a() RETURNS int LANGUAGE sql AS 'SELECT 1'"],
            &[
                "CREATE FUNCTION b() RETURNS int LANGUAGE sql AS 'SELECT 1'",
                "CREATE FUNCTION a() RETURNS int LANGUAGE sql AS 'SELECT b()'",
            ],
            |_, _| Ok(()),
        )
        .await?;
    Ok(())
}

/// A dependency PostgreSQL does record goes first, whatever was created first.
#[tokio::test]
async fn test_dependency_outranks_the_order_of_creation() -> Result<()> {
    MigrationTestHelper::new()
        .await
        .run_migration_test(
            &[],
            &[],
            &[
                "CREATE TABLE t (id int)",
                "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
                "ALTER TABLE t ADD COLUMN n int DEFAULT f()",
            ],
            |_, _| Ok(()),
        )
        .await?;
    Ok(())
}

/// PostgreSQL can't replace a function with one that has fewer defaults.
#[tokio::test]
async fn test_removing_a_parameter_default_recreates_what_uses_the_function() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let function = |b: &str| {
        format!(
            "CREATE FUNCTION add(a int, b int{b}) RETURNS int LANGUAGE sql IMMUTABLE \
             AS 'SELECT a + b'"
        )
    };
    let view = "CREATE VIEW sums AS SELECT add(1, 2) AS sum";
    for (before, after, recreated) in [
        (" DEFAULT 5", "", true),
        ("", " DEFAULT 5", false),
        (" DEFAULT 5", " DEFAULT 6", false),
    ] {
        let steps = helper
            .run_migration_test(
                &[],
                &[&function(before), view, "COMMENT ON FUNCTION add IS 'adds'"],
                &[&function(after), view, "COMMENT ON FUNCTION add IS 'adds'"],
                |_, _| Ok(()),
            )
            .await?;
        let drops = |name: &str| {
            let mut drops = steps
                .iter()
                .filter(|step| step.operation_kind() == OperationKind::Drop);
            drops.any(|step| step.id().name() == name)
        };
        assert_eq!(drops("add"), recreated);
        assert_eq!(drops("sums"), recreated);
    }
    Ok(())
}
