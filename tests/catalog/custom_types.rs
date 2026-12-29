use crate::helpers::harness::with_test_db;
use crate::helpers::raw::load_converted;
use pgmt::catalog::target::AttrTarget;

use anyhow::Result;
use pgmt::catalog::collation::CollationRef;
use pgmt::catalog::custom_type::{CustomType, RangeDefinition, TypeKind};
use pgmt::catalog::id::{DbObjectId, DependsOn};
use pgmt::catalog::identity::CatalogIdentity;
use pgmt::catalog::raw::custom_type as raw_custom_type;
use sqlx::postgres::PgConnection;

async fn fetch(conn: &mut PgConnection) -> Result<Vec<CustomType>> {
    load_converted(conn, raw_custom_type::load).await
}

#[tokio::test]
async fn test_fetch_enum_type() {
    with_test_db(async |db| {
        // Create an enum type
        db.execute("CREATE TYPE status AS ENUM ('active', 'inactive', 'pending')")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        assert_eq!(type_.schema, "public");
        assert_eq!(type_.name, "status");
        assert_eq!(type_.kind, TypeKind::Enum);
        assert_eq!(type_.enum_values.len(), 3);
        assert!(type_.composite_attributes.is_empty());

        // Check enum values in order
        assert_eq!(type_.enum_values[0].name, "active");
        assert_eq!(type_.enum_values[1].name, "inactive");
        assert_eq!(type_.enum_values[2].name, "pending");

        // Check dependencies
        assert_eq!(
            type_.depends_on,
            vec![AttrTarget::object(DbObjectId::Schema {
                name: "public".to_string()
            })]
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_composite_type() {
    with_test_db(async |db| {
        // Create a composite type
        db.execute(
            "CREATE TYPE address AS (
                street TEXT,
                city TEXT,
                postal_code VARCHAR(10),
                country TEXT
            )",
        )
        .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        assert_eq!(type_.schema, "public");
        assert_eq!(type_.name, "address");
        assert_eq!(type_.kind, TypeKind::Composite);
        assert!(type_.enum_values.is_empty());
        assert_eq!(type_.composite_attributes.len(), 4);

        // Check composite attributes in order
        assert_eq!(type_.composite_attributes[0].name, "street");
        assert_eq!(type_.composite_attributes[0].type_name, "text");

        assert_eq!(type_.composite_attributes[1].name, "city");
        assert_eq!(type_.composite_attributes[1].type_name, "text");

        assert_eq!(type_.composite_attributes[2].name, "postal_code");
        assert_eq!(
            type_.composite_attributes[2].type_name,
            "character varying(10)"
        );

        assert_eq!(type_.composite_attributes[3].name, "country");
        assert_eq!(type_.composite_attributes[3].type_name, "text");

        // Check dependencies
        assert_eq!(
            type_.depends_on,
            vec![AttrTarget::object(DbObjectId::Schema {
                name: "public".to_string()
            })]
        );
    })
    .await;
}

// Domain tests have been moved to tests/catalog/domains.rs

#[tokio::test]
async fn test_fetch_multiple_types_different_schemas() {
    with_test_db(async |db| {
        // Create schemas
        db.execute("CREATE SCHEMA app").await;
        db.execute("CREATE SCHEMA common").await;

        // Create types in different schemas
        db.execute("CREATE TYPE public.user_role AS ENUM ('admin', 'user', 'guest')")
            .await;

        db.execute("CREATE TYPE app.product_status AS ENUM ('draft', 'published', 'archived')")
            .await;

        db.execute(
            "CREATE TYPE common.coordinates AS (
                latitude DECIMAL(9,6),
                longitude DECIMAL(9,6)
            )",
        )
        .await;

        let mut types = fetch(&mut *db.conn().await).await.unwrap();
        types.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));

        assert_eq!(types.len(), 3);

        // Check app.product_status
        let app_type = types
            .iter()
            .find(|t| t.schema == "app" && t.name == "product_status")
            .unwrap();
        assert_eq!(app_type.kind, TypeKind::Enum);
        assert_eq!(app_type.enum_values.len(), 3);
        assert_eq!(
            app_type.depends_on,
            vec![AttrTarget::object(DbObjectId::Schema {
                name: "app".to_string()
            })]
        );

        // Check common.coordinates
        let common_type = types
            .iter()
            .find(|t| t.schema == "common" && t.name == "coordinates")
            .unwrap();
        assert_eq!(common_type.kind, TypeKind::Composite);
        assert_eq!(common_type.composite_attributes.len(), 2);

        // Check public.user_role
        let public_type = types
            .iter()
            .find(|t| t.schema == "public" && t.name == "user_role")
            .unwrap();
        assert_eq!(public_type.kind, TypeKind::Enum);
        assert_eq!(public_type.enum_values.len(), 3);
    })
    .await;
}

#[tokio::test]
async fn test_type_id_and_dependencies() {
    with_test_db(async |db| {
        db.execute("CREATE SCHEMA test_schema").await;
        db.execute("CREATE TYPE test_schema.test_type AS ENUM ('value1', 'value2')")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        // Test type.id() method
        assert_eq!(
            type_.id(),
            DbObjectId::Type {
                schema: "test_schema".to_string(),
                name: "test_type".to_string()
            }
        );

        // Test type.depends_on() method
        let deps = type_.depends_on();
        assert_eq!(deps.len(), 1);
        assert_eq!(
            deps[0],
            AttrTarget::object(DbObjectId::Schema {
                name: "test_schema".to_string()
            })
        );
    })
    .await;
}

#[tokio::test]
async fn test_enum_values_ordering() {
    with_test_db(async |db| {
        // Create enum with explicit ordering
        db.execute("CREATE TYPE priority AS ENUM ('low', 'medium', 'high', 'critical')")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        assert_eq!(type_.enum_values.len(), 4);

        // Check that values are in the order they were defined
        assert_eq!(type_.enum_values[0].name, "low");
        assert_eq!(type_.enum_values[1].name, "medium");
        assert_eq!(type_.enum_values[2].name, "high");
        assert_eq!(type_.enum_values[3].name, "critical");
    })
    .await;
}

#[tokio::test]
async fn test_composite_attributes_ordering() {
    with_test_db(async |db| {
        // Create composite with specific field ordering
        db.execute(
            "CREATE TYPE person AS (
                z_last_name TEXT,
                a_first_name TEXT,
                middle_initial CHAR(1),
                birth_year INTEGER
            )",
        )
        .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        assert_eq!(type_.composite_attributes.len(), 4);

        // Verify attributes are in definition order, not alphabetical
        assert_eq!(type_.composite_attributes[0].name, "z_last_name");

        assert_eq!(type_.composite_attributes[1].name, "a_first_name");

        assert_eq!(type_.composite_attributes[2].name, "middle_initial");

        assert_eq!(type_.composite_attributes[3].name, "birth_year");
    })
    .await;
}

#[tokio::test]
async fn test_exclude_table_row_types() {
    with_test_db(async |db| {
        // Create a table (which automatically creates a row type)
        db.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL
            )",
        )
        .await;

        // Create a standalone custom type
        db.execute("CREATE TYPE status AS ENUM ('active', 'inactive')")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        // Should only find the standalone enum, not the table row type
        assert_eq!(types.len(), 1);
        assert_eq!(types[0].name, "status");
        assert_eq!(types[0].kind, TypeKind::Enum);
    })
    .await;
}

/// A partitioned table's and a foreign table's row types are not composite types.
///
/// Every relation gets a `pg_type` row of typtype 'c' for its row type, and only
/// the row types of ordinary tables, views, materialized views and sequences used
/// to be filtered out. A partitioned or foreign table's row type therefore reached
/// the catalog as a standalone composite, and pgmt planned a
/// `CREATE TYPE public.<table> AS (...)` for a table it had already created.
#[tokio::test]
async fn test_exclude_partitioned_and_foreign_table_row_types() {
    with_test_db(async |db| {
        db.execute("CREATE TABLE orders (id integer, placed_on date) PARTITION BY RANGE (placed_on)")
            .await;
        db.execute("CREATE TABLE orders_2024 PARTITION OF orders FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')")
            .await;
        // A foreign data wrapper needs no handler to define foreign tables with;
        // only reading from them would.
        db.execute("CREATE FOREIGN DATA WRAPPER dummy").await;
        db.execute("CREATE SERVER remote FOREIGN DATA WRAPPER dummy")
            .await;
        db.execute("CREATE FOREIGN TABLE remote_orders (id integer) SERVER remote")
            .await;
        db.execute("CREATE TYPE status AS ENUM ('active', 'inactive')")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        let names: Vec<&str> = types.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, vec!["status"]);

        // The identity snapshot mirrors the catalog's row-type filter, so neither
        // relation may show up as a type there either.
        let snapshot = CatalogIdentity::load(db.pool()).await.unwrap();
        for name in ["orders", "orders_2024", "remote_orders"] {
            assert!(
                !snapshot.objects.contains(&DbObjectId::Type {
                    schema: "public".to_string(),
                    name: name.to_string(),
                }),
                "{name}'s row type is reported as a type by the identity snapshot"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn test_fetch_range_type() {
    with_test_db(async |db| {
        // Create a range type
        db.execute(
            "CREATE TYPE float_range AS RANGE (
                subtype = FLOAT8,
                subtype_diff = float8mi
            )",
        )
        .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        assert_eq!(type_.schema, "public");
        assert_eq!(type_.name, "float_range");
        assert_eq!(
            type_.kind,
            TypeKind::Range(RangeDefinition {
                subtype: "double precision".to_string(),
                operator_class: None,
                collation: None,
                canonical: None,
                difference: Some(r#""pg_catalog"."float8mi""#.to_string()),
                multirange_name: None,
            })
        );
        assert!(type_.enum_values.is_empty());
        assert!(type_.composite_attributes.is_empty());

        // Check dependencies
        assert_eq!(
            type_.depends_on,
            vec![AttrTarget::object(DbObjectId::Schema {
                name: "public".to_string()
            })]
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_enum_type_with_comment() {
    with_test_db(async |db| {
        // Create enum type with comment
        db.execute("CREATE TYPE priority AS ENUM ('low', 'medium', 'high')")
            .await;
        db.execute("COMMENT ON TYPE priority IS 'Task priority levels'")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        assert_eq!(type_.schema, "public");
        assert_eq!(type_.name, "priority");
        assert_eq!(type_.kind, TypeKind::Enum);
        assert_eq!(type_.comment, Some("Task priority levels".to_string()));
    })
    .await;
}

// test_fetch_domain_type_with_comment has been moved to tests/catalog/domains.rs

#[tokio::test]
async fn test_fetch_composite_type_with_comment() {
    with_test_db(async |db| {
        // Create composite type with comment
        db.execute(
            "CREATE TYPE address AS (
                street TEXT,
                city TEXT,
                state TEXT,
                zip_code TEXT
            )",
        )
        .await;
        db.execute("COMMENT ON TYPE address IS 'Postal address structure'")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        assert_eq!(type_.schema, "public");
        assert_eq!(type_.name, "address");
        assert_eq!(type_.kind, TypeKind::Composite);
        assert_eq!(type_.comment, Some("Postal address structure".to_string()));
    })
    .await;
}

#[tokio::test]
async fn test_composite_type_custom_dependency() {
    with_test_db(async |db| {
        // Create an enum type
        db.execute("CREATE TYPE custom_type AS ENUM ('value1', 'value2', 'value3')")
            .await;

        // Create a composite type that references the enum
        db.execute(
            "CREATE TYPE another_custom_type AS (
                field1 text,
                special_field custom_type
            )",
        )
        .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        // Sort by name for predictable order
        let mut types = types;
        types.sort_by(|a, b| a.name.cmp(&b.name));

        assert_eq!(types.len(), 2);

        // Find the composite type (another_custom_type)
        let composite_type = types
            .iter()
            .find(|t| t.name == "another_custom_type")
            .expect("composite type should exist");

        assert_eq!(composite_type.kind, TypeKind::Composite);

        // Verify dependency on the custom enum
        assert!(
            composite_type
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "custom_type".to_string()
                })),
            "Composite type should depend on the custom enum it references"
        );
    })
    .await;
}

#[tokio::test]
async fn test_composite_type_domain_dependency() -> anyhow::Result<()> {
    with_test_db(async |db| {
        // Create a domain
        db.execute("CREATE DOMAIN positive_amount AS NUMERIC(19,2) CHECK (VALUE > 0)")
            .await;

        // Create a composite type that uses the domain
        db.execute(
            "CREATE TYPE money_transfer AS (
                from_account TEXT,
                to_account TEXT,
                amount positive_amount
            )",
        )
        .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        let money_transfer = types
            .iter()
            .find(|t| t.name == "money_transfer")
            .expect("composite type should exist");

        // Should depend on Domain, NOT Type
        let deps = money_transfer.depends_on();
        assert!(
            deps.contains(&AttrTarget::object(DbObjectId::Domain {
                schema: "public".to_string(),
                name: "positive_amount".to_string(),
            })),
            "Composite type should depend on the domain it references"
        );
        // Should NOT contain Type variant for domain
        assert!(
            !deps.iter().any(
                |d| matches!(&d.object, DbObjectId::Type { name, .. } if name == "positive_amount")
            ),
            "Domain should not be recorded as Type"
        );

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_composite_type_custom_array_dependency() {
    with_test_db(async |db| {
        // Create an enum type
        db.execute("CREATE TYPE priority AS ENUM ('low', 'medium', 'high')")
            .await;

        // Create a composite type with an array of the custom type
        db.execute(
            "CREATE TYPE task_info AS (
                id integer,
                priorities priority[]
            )",
        )
        .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        // Sort by name for predictable order
        let mut types = types;
        types.sort_by(|a, b| a.name.cmp(&b.name));

        assert_eq!(types.len(), 2);

        // Find the composite type (task_info)
        let composite_type = types
            .iter()
            .find(|t| t.name == "task_info")
            .expect("composite type should exist");

        assert_eq!(composite_type.kind, TypeKind::Composite);

        // Verify dependency on the base custom enum (priority, not _priority)
        assert!(
            composite_type
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "priority".to_string()
                })),
            "Composite type should depend on the base custom enum (priority, not _priority)"
        );

        // Verify we don't have the incorrect "_priority" dependency
        assert!(
            !composite_type
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "_priority".to_string()
                })),
            "Should not depend on the internal array type name"
        );
    })
    .await;
}

#[tokio::test]
async fn test_composite_type_cross_schema_dependency() {
    with_test_db(async |db| {
        // Create schemas
        db.execute("CREATE SCHEMA app").await;
        db.execute("CREATE SCHEMA common").await;

        // Create an enum type in one schema
        db.execute("CREATE TYPE common.status AS ENUM ('active', 'inactive')")
            .await;

        // Create a composite type in another schema that references it
        db.execute(
            "CREATE TYPE app.user_info AS (
                name text,
                user_status common.status
            )",
        )
        .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        // Sort by schema and name for predictable order
        let mut types = types;
        types.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));

        assert_eq!(types.len(), 2);

        // Find the composite type
        let composite_type = types
            .iter()
            .find(|t| t.schema == "app" && t.name == "user_info")
            .expect("composite type should exist");

        assert_eq!(composite_type.kind, TypeKind::Composite);

        // Should depend on the enum from the other schema
        assert!(
            composite_type
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "common".to_string(),
                    name: "status".to_string()
                })),
            "Composite type should depend on cross-schema custom type"
        );

        // Should also depend on its own schema
        assert!(
            composite_type
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Schema {
                    name: "app".to_string()
                })),
            "Composite type should depend on its own schema"
        );
    })
    .await;
}

#[tokio::test]
async fn test_composite_type_multilevel_dependency() {
    with_test_db(async |db| {
        // Create enum type (bottom level)
        db.execute("CREATE TYPE priority AS ENUM ('low', 'medium', 'high')")
            .await;

        // Create first composite type (middle level)
        db.execute(
            "CREATE TYPE task AS (
                name text,
                task_priority priority
            )",
        )
        .await;

        // Create second composite type (top level) that references the first composite
        db.execute(
            "CREATE TYPE project AS (
                title text,
                main_task task
            )",
        )
        .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();

        // Sort by name for predictable order
        let mut types = types;
        types.sort_by(|a, b| a.name.cmp(&b.name));

        assert_eq!(types.len(), 3);

        // Find the types
        let priority_type = types.iter().find(|t| t.name == "priority").unwrap();
        let task_type = types.iter().find(|t| t.name == "task").unwrap();
        let project_type = types.iter().find(|t| t.name == "project").unwrap();

        // Verify dependency chain: project -> task -> priority

        // task should depend on priority
        assert!(
            task_type
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "priority".to_string()
                })),
            "task should depend on priority enum"
        );

        // project should depend on task
        assert!(
            project_type
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "task".to_string()
                })),
            "project should depend on task composite"
        );

        // priority should not depend on anything custom (just schema)
        assert_eq!(priority_type.depends_on().len(), 1);
        assert!(
            priority_type
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Schema {
                    name: "public".to_string()
                }))
        );
    })
    .await;
}

/// A range type must appear in the lightweight identity snapshot with the same
/// `DbObjectId` the full fetcher gives it. Regression: the snapshot's type
/// branch matched only enum and composite types, so a `CREATE TYPE ... AS RANGE`
/// in a schema file was claimed by no file at all.
#[tokio::test]
async fn test_identity_snapshot_includes_range_types() {
    with_test_db(async |db| {
        db.execute("CREATE TYPE int_span AS RANGE (SUBTYPE = integer)")
            .await;

        let expected = DbObjectId::Type {
            schema: "public".to_string(),
            name: "int_span".to_string(),
        };

        let types = fetch(&mut *db.conn().await).await.unwrap();
        assert!(
            types.iter().any(|t| t.id() == expected),
            "range type should be in the full catalog"
        );

        let identity = pgmt::catalog::identity::CatalogIdentity::load(db.pool())
            .await
            .unwrap();
        assert!(
            identity.objects.contains(&expected),
            "identity snapshot missing {expected}"
        );
    })
    .await;
}

#[tokio::test]
async fn test_composite_attribute_with_explicit_collation() {
    with_test_db(async |db| {
        db.execute(
            "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
        )
        .await;
        db.execute("CREATE TYPE tagged AS (label text COLLATE ci, note text)")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();
        assert_eq!(types.len(), 1);
        let type_ = &types[0];

        // The explicitly collated attribute carries a qualified CollationRef.
        assert_eq!(type_.composite_attributes[0].name, "label");
        assert_eq!(
            type_.composite_attributes[0].collation,
            Some(CollationRef {
                schema: "public".to_string(),
                name: "ci".to_string(),
            })
        );

        // A plain text attribute uses its type's default collation: no ref.
        assert_eq!(type_.composite_attributes[1].name, "note");
        assert_eq!(type_.composite_attributes[1].collation, None);

        // The user-defined collation is a managed dependency of the type.
        assert!(
            type_.depends_on().contains(&AttrTarget::object(DbObjectId::Collation {
                schema: "public".to_string(),
                name: "ci".to_string(),
            })),
            "composite type should depend on the collation, got: {:?}",
            type_.depends_on()
        );
    })
    .await;
}

/// A composite carries one dependency edge per attribute, so two attributes of
/// the same type must not leave the type in `depends_on` twice.
#[tokio::test]
async fn test_composite_with_repeated_attribute_type_depends_on_it_once() {
    with_test_db(async |db| {
        db.execute("CREATE TYPE money_amount AS (amount numeric, currency text)")
            .await;
        db.execute("CREATE TYPE transfer AS (debit money_amount, credit money_amount)")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();
        let transfer = types
            .iter()
            .find(|t| t.name == "transfer")
            .expect("transfer type");

        let money = DbObjectId::Type {
            schema: "public".to_string(),
            name: "money_amount".to_string(),
        };
        assert_eq!(
            transfer
                .depends_on
                .iter()
                .filter(|d| d.object == money)
                .count(),
            1,
            "expected one edge to money_amount, got {:?}",
            transfer.depends_on
        );
    })
    .await;
}

#[tokio::test]
async fn test_composite_attribute_with_system_collation() {
    with_test_db(async |db| {
        db.execute("CREATE TYPE tagged AS (label text COLLATE \"C\", note text)")
            .await;

        let types = fetch(&mut *db.conn().await).await.unwrap();
        let type_ = &types[0];

        // A system collation is stored (so it renders) ...
        assert_eq!(
            type_.composite_attributes[0].collation,
            Some(CollationRef {
                schema: "pg_catalog".to_string(),
                name: "C".to_string(),
            })
        );

        // ... but adds no managed dependency: pg_catalog collations are not
        // pgmt-managed objects.
        assert!(
            !type_
                .depends_on()
                .iter()
                .any(|d| matches!(&d.object, DbObjectId::Collation { .. })),
            "system collation must not add a managed dependency, got: {:?}",
            type_.depends_on()
        );
    })
    .await;
}
