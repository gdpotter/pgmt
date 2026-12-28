use crate::helpers::harness::with_test_db;
use crate::helpers::migration::MigrationTestHelper;

use anyhow::Result;

use crate::helpers::raw::load_converted;
use pgmt::catalog::Catalog;
use pgmt::catalog::collation::CollationRef;
use pgmt::catalog::custom_type::{CustomType, TypeKind};
use pgmt::catalog::raw::custom_type as raw_custom_type;
use pgmt::diff::custom_types::diff;
use pgmt::diff::operations::{
    CollationOperation, CommentOperation, MigrationStep, SqlRenderer, TableOperation, TypeOperation,
};
use pgmt::diff::plan;
use sqlx::postgres::PgConnection;

async fn fetch(conn: &mut PgConnection) -> Result<Vec<CustomType>> {
    load_converted(conn, raw_custom_type::load).await
}

#[tokio::test]
async fn test_create_enum_migration() -> Result<()> {
    with_test_db(async |source_db| {
        with_test_db(async |target_db| {
            // Create enum in source database
            source_db
                .execute("CREATE TYPE status AS ENUM ('active', 'inactive', 'pending')")
                .await;

            // Get types from source database
            let source_types = fetch(&mut *source_db.conn().await).await?;

            // Generate diff
            let steps = diff(None, source_types.first());
            assert_eq!(steps.len(), 1);

            // Verify the migration step
            match &steps[0] {
                MigrationStep::Type(TypeOperation::Create {
                    schema,
                    name,
                    kind,
                    definition,
                }) => {
                    assert_eq!(schema, "public");
                    assert_eq!(name, "status");
                    assert_eq!(kind, "ENUM");
                    assert_eq!(definition, "('active', 'inactive', 'pending')");
                }
                _ => panic!("Expected Type(Create) step"),
            }

            // Apply migration to target
            let sql_statements = steps[0].to_sql();
            assert_eq!(sql_statements.len(), 1);

            target_db.execute(&sql_statements[0].sql).await;

            // Verify final state
            let final_types = fetch(&mut *target_db.conn().await).await?;
            assert_eq!(final_types.len(), 1);

            let created_type = &final_types[0];
            assert_eq!(created_type.schema, "public");
            assert_eq!(created_type.name, "status");
            assert_eq!(created_type.kind, TypeKind::Enum);
            assert_eq!(created_type.enum_values.len(), 3);
            assert_eq!(created_type.enum_values[0].name, "active");
            assert_eq!(created_type.enum_values[1].name, "inactive");
            assert_eq!(created_type.enum_values[2].name, "pending");

            Ok(())
        })
        .await
    })
    .await
}

#[tokio::test]
async fn test_create_composite_migration() -> Result<()> {
    with_test_db(async |source_db| {
        with_test_db(async |target_db| {
            // Create composite type in source database
            source_db
                .execute(
                    "CREATE TYPE address AS (
                        street TEXT,
                        city TEXT,
                        postal_code VARCHAR(10)
                    )",
                )
                .await;

            // Generate and apply migration
            let source_types = fetch(&mut *source_db.conn().await).await?;
            let steps = diff(None, source_types.first());

            assert_eq!(steps.len(), 1);
            match &steps[0] {
                MigrationStep::Type(TypeOperation::Create {
                    schema,
                    name,
                    kind,
                    definition,
                }) => {
                    assert_eq!(schema, "public");
                    assert_eq!(name, "address");
                    assert_eq!(kind, "COMPOSITE");
                    assert_eq!(
                        definition,
                        r#"("street" text, "city" text, "postal_code" character varying(10))"#
                    );
                }
                _ => panic!("Expected CreateType step"),
            }

            let sql_statements = steps[0].to_sql();
            target_db.execute(&sql_statements[0].sql).await;

            // Verify final state
            let final_types = fetch(&mut *target_db.conn().await).await?;
            assert_eq!(final_types.len(), 1);

            let created_type = &final_types[0];
            assert_eq!(created_type.kind, TypeKind::Composite);
            assert_eq!(created_type.composite_attributes.len(), 3);
            assert_eq!(created_type.composite_attributes[0].name, "street");
            assert_eq!(created_type.composite_attributes[1].name, "city");
            assert_eq!(created_type.composite_attributes[2].name, "postal_code");

            Ok(())
        })
        .await
    })
    .await
}

#[tokio::test]
async fn test_drop_type_migration() -> Result<()> {
    with_test_db(async |target_db| {
        // Create type in target database that we'll drop
        target_db
            .execute("CREATE TYPE status AS ENUM ('active', 'inactive')")
            .await;

        // Verify type exists
        let target_types = fetch(&mut *target_db.conn().await).await?;
        assert_eq!(target_types.len(), 1);

        // Generate drop migration (source has no types, target has one)
        let steps = diff(target_types.first(), None);

        assert_eq!(steps.len(), 1);
        match &steps[0] {
            MigrationStep::Type(TypeOperation::Drop { schema, name }) => {
                assert_eq!(schema, "public");
                assert_eq!(name, "status");
            }
            _ => panic!("Expected DropType step"),
        }

        // Apply migration
        let sql_statements = steps[0].to_sql();
        target_db.execute(&sql_statements[0].sql).await;

        // Verify type was dropped
        let final_types = fetch(&mut *target_db.conn().await).await?;
        assert_eq!(final_types.len(), 0);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_add_enum_values_migration() -> Result<()> {
    with_test_db(async |source_db| {
        with_test_db(async |target_db| {
            // Create base enum in both databases
            let base_enum_sql = "CREATE TYPE priority AS ENUM ('low', 'medium', 'high')";
            source_db.execute(base_enum_sql).await;
            target_db.execute(base_enum_sql).await;

            // Add new values to source
            source_db
                .execute("ALTER TYPE priority ADD VALUE 'critical' AFTER 'high'")
                .await;
            source_db
                .execute("ALTER TYPE priority ADD VALUE 'urgent' AFTER 'critical'")
                .await;

            // Generate migration
            let source_types = fetch(&mut *source_db.conn().await).await?;
            let target_types = fetch(&mut *target_db.conn().await).await?;

            let steps = diff(target_types.first(), source_types.first());
            assert_eq!(steps.len(), 2); // Now generates separate steps for each value

            // Check first ADD VALUE step
            match &steps[0] {
                MigrationStep::Type(TypeOperation::AddValue {
                    schema,
                    name,
                    value,
                    after,
                }) => {
                    assert_eq!(schema, "public");
                    assert_eq!(name, "priority");
                    assert_eq!(value, "critical");
                    assert_eq!(after.as_deref(), Some("high"));
                }
                _ => panic!("Expected AddValue step for first value"),
            }

            // Check second ADD VALUE step
            match &steps[1] {
                MigrationStep::Type(TypeOperation::AddValue {
                    schema,
                    name,
                    value,
                    after,
                }) => {
                    assert_eq!(schema, "public");
                    assert_eq!(name, "priority");
                    assert_eq!(value, "urgent");
                    assert_eq!(after.as_deref(), Some("critical"));
                }
                _ => panic!("Expected AddValue step for second value"),
            }

            // Apply migration - all steps
            for step in &steps {
                let sql_statements = step.to_sql();
                for stmt in sql_statements {
                    target_db.execute(&stmt.sql).await;
                }
            }

            // Verify final state
            let final_types = fetch(&mut *target_db.conn().await).await?;
            assert_eq!(final_types.len(), 1);

            let updated_type = &final_types[0];
            assert_eq!(updated_type.enum_values.len(), 5);

            let value_names: Vec<&str> = updated_type
                .enum_values
                .iter()
                .map(|v| v.name.as_str())
                .collect();
            assert!(value_names.contains(&"low"));
            assert!(value_names.contains(&"medium"));
            assert!(value_names.contains(&"high"));
            assert!(value_names.contains(&"critical"));
            assert!(value_names.contains(&"urgent"));

            Ok(())
        })
        .await
    })
    .await
}

#[tokio::test]
async fn test_enum_drop_and_recreate_when_values_removed() -> Result<()> {
    with_test_db(async |source_db| {
        with_test_db(async |target_db| {
            // Create enum with more values in target
            target_db
                .execute("CREATE TYPE status AS ENUM ('draft', 'active', 'inactive', 'archived')")
                .await;

            // Create enum with fewer values in source (values removed)
            source_db
                .execute("CREATE TYPE status AS ENUM ('active', 'inactive')")
                .await;

            // Generate migration
            let source_types = fetch(&mut *source_db.conn().await).await?;
            let target_types = fetch(&mut *target_db.conn().await).await?;

            let steps = diff(target_types.first(), source_types.first());

            // Should be drop + recreate since values were removed
            assert_eq!(steps.len(), 2);

            match &steps[0] {
                MigrationStep::Type(TypeOperation::Drop { schema, name }) => {
                    assert_eq!(schema, "public");
                    assert_eq!(name, "status");
                }
                _ => panic!("Expected DropType step first"),
            }

            match &steps[1] {
                MigrationStep::Type(TypeOperation::Create {
                    schema,
                    name,
                    kind,
                    definition,
                }) => {
                    assert_eq!(schema, "public");
                    assert_eq!(name, "status");
                    assert_eq!(kind, "ENUM");
                    assert_eq!(definition, "('active', 'inactive')");
                }
                _ => panic!("Expected CreateType step second"),
            }

            // Apply migration
            for step in &steps {
                let sql_statements = step.to_sql();
                for stmt in sql_statements {
                    target_db.execute(&stmt.sql).await;
                }
            }

            // Verify final state
            let final_types = fetch(&mut *target_db.conn().await).await?;
            assert_eq!(final_types.len(), 1);

            let recreated_type = &final_types[0];
            assert_eq!(recreated_type.enum_values.len(), 2);
            assert_eq!(recreated_type.enum_values[0].name, "active");
            assert_eq!(recreated_type.enum_values[1].name, "inactive");

            Ok(())
        })
        .await
    })
    .await
}

#[tokio::test]
async fn test_composite_attributes_change_drop_recreate() -> Result<()> {
    with_test_db(async |source_db| {
        with_test_db(async |target_db| {
            // Create composite with 3 attributes in target
            target_db
                .execute(
                    "CREATE TYPE person AS (
                        first_name TEXT,
                        last_name TEXT,
                        age INTEGER
                    )",
                )
                .await;

            // Create composite with different attributes in source
            source_db
                .execute(
                    "CREATE TYPE person AS (
                        full_name TEXT,
                        birth_year INTEGER,
                        email TEXT
                    )",
                )
                .await;

            // Generate migration
            let source_types = fetch(&mut *source_db.conn().await).await?;
            let target_types = fetch(&mut *target_db.conn().await).await?;

            let steps = diff(target_types.first(), source_types.first());

            // Should be drop + recreate since attributes changed
            assert_eq!(steps.len(), 2);

            match &steps[0] {
                MigrationStep::Type(TypeOperation::Drop { .. }) => {}
                _ => panic!("Expected DropType step first"),
            }

            match &steps[1] {
                MigrationStep::Type(TypeOperation::Create {
                    schema,
                    name,
                    kind,
                    definition,
                }) => {
                    assert_eq!(schema, "public");
                    assert_eq!(name, "person");
                    assert_eq!(kind, "COMPOSITE");
                    assert_eq!(
                        definition,
                        r#"("full_name" text, "birth_year" integer, "email" text)"#
                    );
                }
                _ => panic!("Expected CreateType step second"),
            }

            // Apply migration
            for step in &steps {
                let sql_statements = step.to_sql();
                for stmt in sql_statements {
                    target_db.execute(&stmt.sql).await;
                }
            }

            // Verify final state
            let final_types = fetch(&mut *target_db.conn().await).await?;
            assert_eq!(final_types.len(), 1);

            let recreated_type = &final_types[0];
            assert_eq!(recreated_type.composite_attributes.len(), 3);
            assert_eq!(recreated_type.composite_attributes[0].name, "full_name");
            assert_eq!(recreated_type.composite_attributes[1].name, "birth_year");
            assert_eq!(recreated_type.composite_attributes[2].name, "email");

            Ok(())
        })
        .await
    })
    .await
}

#[tokio::test]
async fn test_multiple_schema_type_migrations() -> Result<()> {
    with_test_db(async |source_db| {
        with_test_db(async |target_db| {
            // Set up schemas
            for db in [&source_db, &target_db] {
                db.execute("CREATE SCHEMA app").await;
                db.execute("CREATE SCHEMA common").await;
            }

            // Create types in source across multiple schemas
            source_db
                .execute("CREATE TYPE public.user_status AS ENUM ('active', 'suspended')")
                .await;
            source_db
                .execute("CREATE TYPE app.product_type AS ENUM ('digital', 'physical')")
                .await;
            source_db
                .execute("CREATE TYPE common.coordinates AS (lat DECIMAL, lng DECIMAL)")
                .await;

            // Target has no types, so this should create all three
            let source_types = fetch(&mut *source_db.conn().await).await?;

            // Generate migrations for each type
            let mut all_steps = Vec::new();
            for source_type in &source_types {
                let steps = diff(None, Some(source_type));
                all_steps.extend(steps);
            }

            assert_eq!(all_steps.len(), 3);

            // Apply all migrations
            for step in &all_steps {
                let sql_statements = step.to_sql();
                for stmt in sql_statements {
                    target_db.execute(&stmt.sql).await;
                }
            }

            // Verify final state
            let final_types = fetch(&mut *target_db.conn().await).await?;
            assert_eq!(final_types.len(), 3);

            // Check that we have types in all schemas
            let schemas: std::collections::HashSet<&str> =
                final_types.iter().map(|t| t.schema.as_str()).collect();
            assert!(schemas.contains("public"));
            assert!(schemas.contains("app"));
            assert!(schemas.contains("common"));

            Ok(())
        })
        .await
    })
    .await
}

#[tokio::test]
async fn test_type_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper.run_migration_test(
        // Both DBs: schema and enum type
        &[
            "CREATE SCHEMA test_schema",
            "CREATE TYPE test_schema.priority AS ENUM ('low', 'medium', 'high')"
        ],
        // Initial DB only: nothing extra (no comment)
        &[],
        // Target DB only: add comment
        &["COMMENT ON TYPE test_schema.priority IS 'Priority levels for tasks'"],
        // Verification closure
        |steps, final_catalog| {
            // Should have SET TYPE COMMENT step
            assert!(!steps.is_empty());

            let comment_step = steps.iter().find(|s| {
                matches!(s, MigrationStep::Comment(CommentOperation::Set { target, comment })
                    if target.schema() == "test_schema" && target.name() == "priority" && comment == "Priority levels for tasks")
            }).expect("Should have SetTypeComment step");

            match comment_step {
                MigrationStep::Comment(CommentOperation::Set { target, comment }) => {
                    assert_eq!(target.schema(), "test_schema");
                    assert_eq!(target.name(), "priority");
                    assert_eq!(comment, "Priority levels for tasks");
                }
                _ => panic!("Expected SetTypeComment step"),
            }

            // Verify final state
            assert_eq!(final_catalog.types.len(), 1);

            let commented_type = &final_catalog.types[0];
            assert_eq!(commented_type.schema, "test_schema");
            assert_eq!(commented_type.name, "priority");
            assert_eq!(commented_type.comment, Some("Priority levels for tasks".to_string()));

            Ok(())
        }
    ).await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_type_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema and enum type
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TYPE test_schema.priority AS ENUM ('low', 'medium', 'high')",
            ],
            // Initial DB only: has comment
            &["COMMENT ON TYPE test_schema.priority IS 'Priority levels for tasks'"],
            // Target DB only: nothing extra (no comment)
            &[],
            // Verification closure
            |steps, final_catalog| {
                // Should have DROP TYPE COMMENT step
                assert!(!steps.is_empty());

                let comment_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Comment(CommentOperation::Drop { target })
                    if target.schema() == "test_schema" && target.name() == "priority")
                    })
                    .expect("Should have DropTypeComment step");

                match comment_step {
                    MigrationStep::Comment(CommentOperation::Drop { target }) => {
                        assert_eq!(target.schema(), "test_schema");
                        assert_eq!(target.name(), "priority");
                    }
                    _ => panic!("Expected DropTypeComment step"),
                }

                // Verify final state
                assert_eq!(final_catalog.types.len(), 1);

                let uncommented_type = &final_catalog.types[0];
                assert_eq!(uncommented_type.schema, "test_schema");
                assert_eq!(uncommented_type.name, "priority");
                assert_eq!(uncommented_type.comment, None);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_composite_type_cascades_to_dependent_composite_type() -> Result<()> {
    with_test_db(async |initial_db| {
        with_test_db(async |target_db| {
            // Initial state: field_value_input composite type, and actionable_field_input
            // that depends on it via an array reference
            initial_db
                .execute(
                    "CREATE TYPE field_value_input AS (
                        key TEXT,
                        value TEXT
                    )",
                )
                .await;
            initial_db
                .execute(
                    "CREATE TYPE actionable_field_input AS (
                        field_name TEXT,
                        values field_value_input[]
                    )",
                )
                .await;

            // Target state: field_value_input has an added attribute
            target_db
                .execute(
                    "CREATE TYPE field_value_input AS (
                        key TEXT,
                        value TEXT,
                        label TEXT
                    )",
                )
                .await;
            target_db
                .execute(
                    "CREATE TYPE actionable_field_input AS (
                        field_name TEXT,
                        values field_value_input[]
                    )",
                )
                .await;

            // Load catalogs
            let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

            // Run full migration pipeline
            let steps = plan(&initial_catalog, &target_catalog)?;

            // Should have DROP + CREATE for both types (4 steps minimum)
            assert!(
                steps.len() >= 4,
                "Expected at least 4 steps (drop+create for each type), got {}",
                steps.len()
            );

            // Find positions of key steps
            let drop_dependent_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Drop { name, .. })
                    if name == "actionable_field_input")
                })
                .expect("Should have DROP for dependent type actionable_field_input");

            let drop_base_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Drop { name, .. })
                    if name == "field_value_input")
                })
                .expect("Should have DROP for base type field_value_input");

            let create_base_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Create { name, .. })
                    if name == "field_value_input")
                })
                .expect("Should have CREATE for base type field_value_input");

            let create_dependent_pos = steps
                .iter()
                .position(|s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Create { name, .. })
                    if name == "actionable_field_input")
                })
                .expect("Should have CREATE for dependent type actionable_field_input");

            // Verify correct ordering:
            // 1. Drop dependent first
            // 2. Drop base
            // 3. Create base
            // 4. Create dependent last
            assert!(
                drop_dependent_pos < drop_base_pos,
                "Dependent type should be dropped before base type"
            );
            assert!(
                drop_base_pos < create_base_pos,
                "Base type should be dropped before being recreated"
            );
            assert!(
                create_base_pos < create_dependent_pos,
                "Base type should be created before dependent type"
            );

            // Apply migration to initial DB
            for step in &steps {
                let sql_list = step.to_sql();
                for rendered in sql_list {
                    initial_db.execute(&rendered.sql).await;
                }
            }

            // Verify final state
            let final_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            assert_eq!(final_catalog.types.len(), 2);

            let base_type = final_catalog
                .types
                .iter()
                .find(|t| t.name == "field_value_input")
                .expect("field_value_input should exist");
            assert_eq!(base_type.composite_attributes.len(), 3);
            assert_eq!(base_type.composite_attributes[2].name, "label");

            let dependent_type = final_catalog
                .types
                .iter()
                .find(|t| t.name == "actionable_field_input")
                .expect("actionable_field_input should exist");
            assert_eq!(dependent_type.composite_attributes.len(), 2);

            Ok(())
        })
        .await
    })
    .await
}

#[tokio::test]
async fn test_composite_attribute_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TYPE test_schema.address AS (street TEXT, city TEXT, postal_code TEXT)",
            ],
            // Initial DB only: nothing
            &[],
            // Target DB only: add comment on composite attribute
            &["COMMENT ON COLUMN test_schema.address.street IS 'Street line of the address'"],
            |steps, final_catalog| {
                let all_sql: Vec<String> = steps
                    .iter()
                    .flat_map(|s| s.to_sql())
                    .map(|r| r.sql)
                    .collect();
                let has_attr_comment = all_sql.iter().any(|sql| {
                    sql.contains("COMMENT ON COLUMN")
                        && sql.contains("address")
                        && sql.contains("\"street\"")
                        && sql.contains("Street line of the address")
                });
                assert!(
                    has_attr_comment,
                    "Expected COMMENT ON COLUMN for composite attribute, got: {:?}",
                    all_sql
                );

                let ty = final_catalog
                    .types
                    .iter()
                    .find(|t| t.schema == "test_schema" && t.name == "address")
                    .expect("address type should exist");
                let street = ty
                    .composite_attributes
                    .iter()
                    .find(|a| a.name == "street")
                    .expect("street attribute should exist");
                assert_eq!(
                    street.comment,
                    Some("Street line of the address".to_string()),
                    "Composite attribute comment should round-trip"
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

#[tokio::test]
async fn test_drop_composite_attribute_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[
                "CREATE SCHEMA test_schema",
                "CREATE TYPE test_schema.address AS (street TEXT, city TEXT, postal_code TEXT)",
            ],
            // Initial DB only: has comment
            &["COMMENT ON COLUMN test_schema.address.street IS 'Street line of the address'"],
            // Target DB only: no comment
            &[],
            |steps, final_catalog| {
                let all_sql: Vec<String> = steps
                    .iter()
                    .flat_map(|s| s.to_sql())
                    .map(|r| r.sql)
                    .collect();
                let has_drop_comment = all_sql.iter().any(|sql| {
                    sql.contains("COMMENT ON COLUMN")
                        && sql.contains("address")
                        && sql.contains("\"street\"")
                        && sql.contains("NULL")
                });
                assert!(
                    has_drop_comment,
                    "Expected COMMENT ON COLUMN ... IS NULL for composite attribute, got: {:?}",
                    all_sql
                );

                let ty = final_catalog
                    .types
                    .iter()
                    .find(|t| t.schema == "test_schema" && t.name == "address")
                    .expect("address type should exist");
                let street = ty
                    .composite_attributes
                    .iter()
                    .find(|a| a.name == "street")
                    .expect("street attribute should exist");
                assert_eq!(street.comment, None);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Index of the first step matching a predicate, for ordering assertions.
fn position(steps: &[MigrationStep], pred: impl Fn(&MigrationStep) -> bool) -> usize {
    steps
        .iter()
        .position(pred)
        .expect("expected step not found in plan")
}

/// A composite type with a collated attribute must round-trip: the COLLATE
/// clause used to be silently dropped from the desired state (attcollation was
/// never fetched), so the generated CREATE TYPE lost the collation. The plan
/// must also order CREATE COLLATION before the CREATE TYPE that uses it.
#[tokio::test]
async fn test_create_composite_with_collated_attribute_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[],
            &[],
            &[
                "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
                "CREATE TYPE tagged AS (label text COLLATE ci, note text)",
            ],
            |steps, final_catalog| -> Result<()> {
                let create_collation = position(steps, |s| {
                    matches!(s, MigrationStep::Collation(CollationOperation::Create { collation })
                        if collation.name == "ci")
                });
                let create_type = position(steps, |s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Create { name, .. })
                        if name == "tagged")
                });
                assert!(
                    create_collation < create_type,
                    "CREATE COLLATION must come before the composite type that uses it"
                );

                let sql = &steps[create_type].to_sql()[0].sql;
                assert!(
                    sql.contains(r#""label" text COLLATE "public"."ci""#),
                    "CREATE TYPE must include the COLLATE clause, got: {sql}"
                );

                let ty = final_catalog
                    .types
                    .iter()
                    .find(|t| t.name == "tagged")
                    .expect("tagged type should exist");
                assert_eq!(
                    ty.composite_attributes[0].collation,
                    Some(CollationRef {
                        schema: "public".to_string(),
                        name: "ci".to_string(),
                    })
                );
                assert_eq!(ty.composite_attributes[1].collation, None);

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Changing an attribute's collation is a structural change: the composite
/// type is drop/recreated (ALTER ATTRIBUTE ... TYPE would reset the collation
/// to the type default unless restated), and the result round-trips.
#[tokio::test]
async fn test_composite_attribute_collation_change_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &[
                "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
            ],
            &["CREATE TYPE tagged AS (label text)"],
            &["CREATE TYPE tagged AS (label text COLLATE ci)"],
            |steps, final_catalog| -> Result<()> {
                let drop_type = position(steps, |s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Drop { name, .. })
                        if name == "tagged")
                });
                let create_type = position(steps, |s| {
                    matches!(s, MigrationStep::Type(TypeOperation::Create { name, .. })
                        if name == "tagged")
                });
                assert!(
                    drop_type < create_type,
                    "collation change must drop/recreate the composite type"
                );

                let ty = final_catalog
                    .types
                    .iter()
                    .find(|t| t.name == "tagged")
                    .expect("tagged type should exist");
                assert_eq!(
                    ty.composite_attributes[0].collation,
                    Some(CollationRef {
                        schema: "public".to_string(),
                        name: "ci".to_string(),
                    })
                );

                Ok(())
            },
        )
        .await?;

    Ok(())
}

/// Changing a collation's attributes recreates the composite type using it,
/// but never the table whose column uses the type: that would discard the
/// table's rows. The table is kept, and PostgreSQL rejects the type's DROP
/// while the column uses it.
#[tokio::test]
async fn test_collation_change_recreates_composite_type_but_not_table() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let (initial_db, target_db) = helper.setup_migration_test().await;

    initial_db
        .execute("CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
        .await;
    initial_db
        .execute("CREATE TYPE tagged AS (label text COLLATE ci)")
        .await;
    initial_db
        .execute("CREATE TABLE items (id integer PRIMARY KEY, tag tagged)")
        .await;
    initial_db
        .execute("INSERT INTO items VALUES (1, ROW('a'))")
        .await;

    target_db
        .execute("CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level1', deterministic = false)")
        .await;
    target_db
        .execute("CREATE TYPE tagged AS (label text COLLATE ci)")
        .await;
    target_db
        .execute("CREATE TABLE items (id integer PRIMARY KEY, tag tagged)")
        .await;

    let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
    let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;
    let steps = helper
        .run_migration_pipeline(&initial_catalog, &target_catalog)
        .await?;

    assert!(
        !steps
            .iter()
            .any(|s| matches!(s, MigrationStep::Table(TableOperation::Drop { .. }))),
        "a kept table must never be recreated, got: {steps:#?}"
    );
    let drop_type = position(
        &steps,
        |s| matches!(s, MigrationStep::Type(TypeOperation::Drop { name, .. }) if name == "tagged"),
    );
    let drop_collation = position(
        &steps,
        |s| matches!(s, MigrationStep::Collation(CollationOperation::Drop { name, .. }) if name == "ci"),
    );
    assert!(drop_type < drop_collation, "type drops before collation");

    let error = helper
        .apply_error(&initial_db, &steps)
        .await
        .expect("dropping the type must fail while a column uses it");
    assert!(
        error.contains("because other objects depend on it"),
        "{error}"
    );
    let (rows,): (i64,) = sqlx::query_as("SELECT count(*) FROM items")
        .fetch_one(initial_db.pool())
        .await?;
    assert_eq!(rows, 1, "the table keeps its rows");

    initial_db.cleanup().await;
    target_db.cleanup().await;
    Ok(())
}

/// A new enum value is unusable until the transaction that added it commits,
/// so every step that uses it must land in a later section than the
/// `ADD VALUE`. The harness runs each section as one transaction, so a use
/// that the plan does not order after the value fails with "unsafe use of new
/// value".
#[tokio::test]
async fn test_uses_of_a_new_enum_value_run_after_it_commits() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    let schema = |value: &str| {
        [
            "CREATE TYPE mood AS ENUM ('ok', 'sad'".to_string()
                + if value == "happy" { ", 'happy')" } else { ")" },
            format!(
                "CREATE TABLE people (
                    name text,
                    mood mood DEFAULT '{value}',
                    CONSTRAINT not_that_mood CHECK (mood <> '{value}' OR name IS NOT NULL)
                )"
            ),
            format!("CREATE INDEX people_in_mood ON people (name) WHERE mood = '{value}'"),
            format!("CREATE VIEW moody_people AS SELECT name FROM people WHERE mood = '{value}'"),
            format!(
                "CREATE FUNCTION default_mood() RETURNS mood LANGUAGE sql AS $$ SELECT '{value}'::mood $$"
            ),
        ]
    };
    let initial = schema("ok");
    let target = schema("happy");
    let initial: Vec<&str> = initial.iter().map(String::as_str).collect();
    let target: Vec<&str> = target.iter().map(String::as_str).collect();

    helper
        .run_migration_test(&[], &initial, &target, |steps, _| {
            assert!(
                steps
                    .iter()
                    .any(|s| matches!(s, MigrationStep::Type(TypeOperation::AddValue { .. }))),
                "expected an ADD VALUE step"
            );
            Ok(())
        })
        .await?;

    Ok(())
}
