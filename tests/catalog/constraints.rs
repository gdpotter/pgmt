//! Tests for constraint catalog functionality
use crate::helpers::dependencies::uses;
use crate::helpers::harness::with_test_db;
use crate::helpers::raw::load_converted;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::constraint::{Constraint, ConstraintType, Deferral};
use pgmt::catalog::dependency::Hold;
use pgmt::catalog::id::DbObjectId;
use pgmt::catalog::raw::constraint as raw_constraint;
use pgmt::catalog::target::AttrTarget;
use sqlx::postgres::PgConnection;
use std::collections::HashSet;

async fn fetch(conn: &mut PgConnection) -> Result<Vec<Constraint>> {
    load_converted(conn, raw_constraint::load).await
}

#[tokio::test]
async fn test_fetch_unique_constraint() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE TABLE users (id SERIAL, email VARCHAR(100) UNIQUE)")
            .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();
        assert_eq!(constraints.len(), 1); // Only the unique constraint, SERIAL creates no constraint

        let constraint = &constraints[0];
        assert_eq!(constraint.schema, "public");
        assert_eq!(constraint.table_name, "users");
        assert!(constraint.name.contains("email"));

        match &constraint.constraint_type {
            ConstraintType::Unique { key, .. } => {
                assert_eq!(key.columns, vec!["email".to_string()]);
            }
            _ => panic!("Expected unique constraint"),
        }

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_fetch_primary_key() -> Result<()> {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE order_items (
                order_id INTEGER,
                product_id INTEGER,
                quantity INTEGER NOT NULL,
                PRIMARY KEY (product_id, order_id)
            )",
        )
        .await;
        db.execute("COMMENT ON CONSTRAINT order_items_pkey ON order_items IS 'One row a product'")
            .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();
        assert_eq!(constraints.len(), 1);
        let constraint = &constraints[0];
        assert_eq!(constraint.name, "order_items_pkey");
        assert_eq!(constraint.comment.as_deref(), Some("One row a product"));
        let ConstraintType::PrimaryKey { key } = &constraint.constraint_type else {
            panic!("Expected a primary key");
        };
        assert_eq!(key.columns, ["product_id", "order_id"]);

        let table = DbObjectId::Table {
            schema: "public".to_string(),
            name: "order_items".to_string(),
        };
        let mut used = uses(&constraint.depends_on);
        used.sort();
        assert_eq!(
            used,
            [
                AttrTarget::object(table.clone()),
                AttrTarget::column(table.clone(), "order_id"),
                AttrTarget::column(table, "product_id"),
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_fetch_foreign_key_constraint() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(100))")
            .await;
        db.execute("CREATE TABLE orders (id SERIAL PRIMARY KEY, user_id INTEGER REFERENCES users(id) ON DELETE CASCADE)").await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();

        let fk_constraint = constraints
            .iter()
            .find(|c| matches!(c.constraint_type, ConstraintType::ForeignKey { .. }))
            .expect("Should have foreign key constraint");

        assert_eq!(fk_constraint.schema, "public");
        assert_eq!(fk_constraint.table_name, "orders");

        match &fk_constraint.constraint_type {
            ConstraintType::ForeignKey {
                columns,
                referenced_schema,
                referenced_table,
                referenced_columns,
                on_delete,
                on_update,
                deferral,
                ..
            } => {
                assert_eq!(columns, &vec!["user_id".to_string()]);
                assert_eq!(referenced_schema, "public");
                assert_eq!(referenced_table, "users");
                assert_eq!(referenced_columns, &vec!["id".to_string()]);
                assert_eq!(on_delete, &Some("CASCADE".to_string()));
                assert_eq!(on_update, &None);
                assert_eq!(*deferral, Deferral::NotDeferrable);
            }
            _ => panic!("Expected foreign key constraint"),
        }

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_fetch_check_constraint() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE TABLE products (id SERIAL, price DECIMAL CHECK (price > 0))")
            .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();
        assert_eq!(constraints.len(), 1);

        let constraint = &constraints[0];
        assert_eq!(constraint.schema, "public");
        assert_eq!(constraint.table_name, "products");
        assert!(constraint.name.contains("check"));

        match &constraint.constraint_type {
            ConstraintType::Check { expression, .. } => {
                assert!(expression.contains("price") && expression.contains("> 0"));
            }
            _ => panic!("Expected check constraint"),
        }

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_fetch_exclusion_constraint() -> Result<()> {
    with_test_db(async |db| {
        // Create extension for exclusion constraints
        db.execute("CREATE EXTENSION IF NOT EXISTS btree_gist")
            .await;

        db.execute(
            r#"
            CREATE TABLE reservations (
                id SERIAL,
                room_id INTEGER,
                during DATERANGE,
                active DATERANGE,
                EXCLUDE USING gist (room_id WITH =, during WITH &&, active WITH &&)
            )
        "#,
        )
        .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();
        assert_eq!(constraints.len(), 1);

        let constraint = &constraints[0];
        assert_eq!(constraint.schema, "public");
        assert_eq!(constraint.table_name, "reservations");
        assert!(constraint.name.contains("excl"));

        match &constraint.constraint_type {
            ConstraintType::Exclusion {
                elements,
                index_method,
                predicate,
                ..
            } => {
                assert_eq!(elements.len(), 3);
                assert!(elements[0].column.expression.contains("room_id"));
                assert!(elements[1].column.expression.contains("during"));
                assert!(elements[2].column.expression.contains("active"));
                assert!(elements[0].operator.contains("="));
                assert!(elements[1].operator.contains("&&"));
                assert!(elements[2].operator.contains("&&"));
                assert_eq!(index_method, "gist");
                assert_eq!(*predicate, None);
            }
            _ => panic!("Expected exclusion constraint"),
        }

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_fetch_constraint_with_comment() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE TABLE users (id SERIAL, email VARCHAR(100))")
            .await;
        db.execute("ALTER TABLE users ADD CONSTRAINT users_email_unique UNIQUE (email)")
            .await;
        db.execute(
            "COMMENT ON CONSTRAINT users_email_unique ON users IS 'Ensure email uniqueness'",
        )
        .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();
        assert_eq!(constraints.len(), 1);

        let constraint = &constraints[0];
        assert_eq!(constraint.name, "users_email_unique");
        assert_eq!(
            constraint.comment,
            Some("Ensure email uniqueness".to_string())
        );

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_fetch_multiple_column_constraints() -> Result<()> {
    with_test_db(async |db| {
        db.execute(
            r#"
            CREATE TABLE orders (
                id SERIAL,
                customer_id INTEGER,
                order_date DATE,
                PRIMARY KEY (id),
                UNIQUE (customer_id, order_date)
            )
        "#,
        )
        .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();
        assert_eq!(constraints.len(), 2);

        // Find the unique constraint
        let unique_constraint = constraints
            .iter()
            .find(|c| matches!(c.constraint_type, ConstraintType::Unique { .. }))
            .expect("Should have unique constraint");

        match &unique_constraint.constraint_type {
            ConstraintType::Unique { key, .. } => {
                assert_eq!(key.columns.len(), 2);
                assert!(key.columns.contains(&"customer_id".to_string()));
                assert!(key.columns.contains(&"order_date".to_string()));
            }
            _ => panic!("Expected unique constraint"),
        }

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_fetch_constraint_dependencies() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE TABLE users (id SERIAL PRIMARY KEY)")
            .await;
        db.execute("CREATE TABLE orders (id SERIAL, user_id INTEGER REFERENCES users(id))")
            .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();

        let fk_constraint = constraints
            .iter()
            .find(|c| matches!(c.constraint_type, ConstraintType::ForeignKey { .. }))
            .expect("Should have foreign key constraint");

        let table = |name: &str| DbObjectId::Table {
            schema: "public".to_string(),
            name: name.to_string(),
        };
        let used: HashSet<AttrTarget> = uses(&fk_constraint.depends_on).into_iter().collect();
        assert_eq!(
            used,
            HashSet::from([
                table("orders").into(),
                AttrTarget::column(table("orders"), "user_id"),
                table("users").into(),
                AttrTarget::column(table("users"), "id"),
                AttrTarget::object(DbObjectId::Constraint {
                    schema: "public".to_string(),
                    table: "users".to_string(),
                    name: "users_pkey".to_string(),
                }),
            ])
        );

        Ok(())
    })
    .await
}

/// A foreign key needs the unique key on the columns it references to exist
/// first, whether that is a constraint or an index on its own.
#[tokio::test]
async fn test_fetch_foreign_key_depends_on_referenced_unique_key() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE TABLE users (id INT PRIMARY KEY, tenant_id INT UNIQUE, email TEXT)")
            .await;
        db.execute("CREATE UNIQUE INDEX users_email_key_idx ON users (email)")
            .await;
        db.execute(
            "CREATE TABLE orders (
                tenant_id INT REFERENCES users (tenant_id),
                email TEXT REFERENCES users (email)
            )",
        )
        .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();
        let fk_on = |column: &str| {
            constraints
                .iter()
                .find(|c| {
                    matches!(&c.constraint_type, ConstraintType::ForeignKey { columns, .. }
                        if columns == &[column.to_string()])
                })
                .unwrap_or_else(|| panic!("foreign key on {column}"))
        };

        assert!(
            uses(&fk_on("tenant_id").depends_on).contains(&AttrTarget::object(
                DbObjectId::Constraint {
                    schema: "public".to_string(),
                    table: "users".to_string(),
                    name: "users_tenant_id_key".to_string(),
                }
            ))
        );
        assert!(
            uses(&fk_on("email").depends_on).contains(&AttrTarget::object(DbObjectId::Index {
                schema: "public".to_string(),
                name: "users_email_key_idx".to_string(),
            }))
        );

        Ok(())
    })
    .await
}

/// A CHECK expression can name a function or an operator that appears nowhere
/// in the `pg_constraint` row itself; both are dependencies of the constraint.
#[tokio::test]
async fn test_fetch_check_constraint_dependencies_from_its_expression() -> Result<()> {
    with_test_db(async |db| {
        db.execute(
            "CREATE FUNCTION is_positive(n integer) RETURNS boolean IMMUTABLE LANGUAGE sql \
             AS $$ SELECT n > 0 $$",
        )
        .await;
        db.execute(
            "CREATE OPERATOR === (leftarg = integer, rightarg = integer, \
             procedure = int4eq, commutator = ===)",
        )
        .await;
        db.execute(
            "CREATE TABLE readings (value integer, \
             CONSTRAINT value_positive CHECK (is_positive(value)), \
             CONSTRAINT reflexive CHECK (value === value))",
        )
        .await;

        let constraints = fetch(&mut *db.conn().await).await.unwrap();
        let by_name = |name: &str| {
            let constraint = constraints
                .iter()
                .find(|constraint| constraint.name == name)
                .unwrap_or_else(|| panic!("constraint {name} is in the catalog"));
            uses(&constraint.depends_on)
        };

        assert!(
            by_name("value_positive").contains(&AttrTarget::object(DbObjectId::Function {
                schema: "public".to_string(),
                name: "is_positive".to_string(),
                arguments: "n integer".to_string(),
            })),
            "expected an edge to is_positive, got {:?}",
            by_name("value_positive")
        );
        assert!(
            by_name("reflexive").contains(&AttrTarget::object(DbObjectId::Operator {
                schema: "public".to_string(),
                name: "===".to_string(),
                arguments: "integer, integer".to_string(),
            })),
            "expected an edge to ===, got {:?}",
            by_name("reflexive")
        );

        Ok(())
    })
    .await
}

/// A foreign key to its own table goes with the table, and also names it as what
/// it references.
#[tokio::test]
async fn test_self_referencing_foreign_key_dependencies() -> Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE TABLE node (id int PRIMARY KEY, parent int REFERENCES node (id))")
            .await;
        let catalog = Catalog::load_unfiltered(db.pool()).await?;
        let table = DbObjectId::Table {
            schema: "public".to_string(),
            name: "node".to_string(),
        };
        let holds = |on: AttrTarget| -> Vec<Hold> {
            let dependencies = catalog.constraints[0].depends_on.iter();
            dependencies
                .filter(|d| d.on == on)
                .map(|d| d.hold)
                .collect()
        };
        assert_eq!(
            holds(AttrTarget::column(table.clone(), "parent")),
            [Hold::GoesWith]
        );
        assert_eq!(
            holds(AttrTarget::column(table.clone(), "id")),
            [Hold::Blocks]
        );
        assert_eq!(holds(table.into()).len(), 2);
        Ok(())
    })
    .await
}
