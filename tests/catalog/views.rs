use crate::helpers::dependencies::uses;
use crate::helpers::harness::with_test_db;
use crate::helpers::raw::load_converted;
use anyhow::Result;
use pgmt::catalog::id::DbObjectId;
use pgmt::catalog::raw::view as raw_view;
use pgmt::catalog::target::AttrTarget;
use pgmt::catalog::view::{View, ViewKind, ViewOptions};
use sqlx::postgres::PgConnection;

async fn fetch(conn: &mut PgConnection) -> Result<Vec<View>> {
    load_converted(conn, raw_view::load).await
}

fn plain_options(view: &View) -> &ViewOptions {
    match &view.kind {
        ViewKind::Plain(options) => options,
        ViewKind::Materialized(_) => panic!("{} is materialized", view.name),
    }
}

#[tokio::test]
async fn test_fetch_basic_view() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                email TEXT
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW active_users AS
             SELECT id, name, email FROM users WHERE email IS NOT NULL",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "active_users");
        assert!(!view.definition.is_empty());
        assert_eq!(view.columns.len(), 3);

        assert_eq!(view.columns[0].name, "id");
        assert_eq!(view.columns[0].type_, Some("integer".to_string()));

        assert_eq!(view.columns[1].name, "name");
        assert_eq!(view.columns[1].type_, Some("text".to_string()));

        assert_eq!(view.columns[2].name, "email");
        assert_eq!(view.columns[2].type_, Some("text".to_string()));

        // The table, and each column the view reads
        assert_eq!(uses(&view.depends_on).len(), 4);
        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "users".to_string()
            }))
        );
        assert!(uses(&view.depends_on).contains(&AttrTarget::column(
            DbObjectId::Table {
                schema: "public".to_string(),
                name: "users".to_string()
            },
            "id"
        )));
        assert!(uses(&view.depends_on).contains(&AttrTarget::column(
            DbObjectId::Table {
                schema: "public".to_string(),
                name: "users".to_string()
            },
            "name"
        )));
        assert!(uses(&view.depends_on).contains(&AttrTarget::column(
            DbObjectId::Table {
                schema: "public".to_string(),
                name: "users".to_string()
            },
            "email"
        )));
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_custom_types() {
    with_test_db(async |db| {
        db.execute("CREATE TYPE status AS ENUM ('active', 'inactive')")
            .await;

        db.execute(
            "CREATE TABLE accounts (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                status status NOT NULL
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW active_accounts AS
             SELECT id, name FROM accounts WHERE status = 'active'",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "active_accounts");

        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "accounts".to_string()
            }))
        );
        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Type {
                schema: "public".to_string(),
                name: "status".to_string()
            }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_domain_dependency() -> anyhow::Result<()> {
    with_test_db(async |db| {
        db.execute("CREATE DOMAIN positive_amount AS NUMERIC(19,2) CHECK (VALUE > 0)")
            .await;

        db.execute(
            "CREATE TABLE transactions (
                id SERIAL PRIMARY KEY,
                amount positive_amount NOT NULL
            )",
        )
        .await;

        // Use explicit cast to domain to create direct pg_depend dependency
        db.execute(
            "CREATE VIEW large_transactions AS
             SELECT * FROM transactions WHERE amount > 1000::positive_amount",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();
        let view = views
            .iter()
            .find(|v| v.name == "large_transactions")
            .unwrap();

        // Should depend on Domain (via explicit cast)
        let deps = uses(&view.depends_on);
        assert!(
            deps.contains(&AttrTarget::object(DbObjectId::Domain {
                schema: "public".to_string(),
                name: "positive_amount".to_string(),
            })),
            "View should depend on the domain it references"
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
async fn test_fetch_view_with_function_dependency() {
    with_test_db(async |db| {
        db.execute(
            "CREATE OR REPLACE FUNCTION upper_name(input TEXT)
             RETURNS TEXT AS $$
             BEGIN
                 RETURN UPPER(input);
             END;
             $$ LANGUAGE plpgsql",
        )
        .await;

        db.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW users_upper AS
             SELECT id, upper_name(name) as name FROM users",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "users_upper");

        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "users".to_string()
            }))
        );
        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Function {
                schema: "public".to_string(),
                name: "upper_name".to_string(),
                arguments: "input text".to_string(),
            }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_nested_views() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                age INTEGER
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW adult_users AS
             SELECT id, name FROM users WHERE age >= 18",
        )
        .await;

        db.execute(
            "CREATE VIEW adult_users_summary AS
             SELECT COUNT(*) as total FROM adult_users",
        )
        .await;

        let mut views = fetch(&mut *db.conn().await).await.unwrap();
        views.sort_by(|a, b| a.name.cmp(&b.name));

        assert_eq!(views.len(), 2);

        let adult_users = &views[0];
        assert_eq!(adult_users.name, "adult_users");
        assert!(
            uses(&adult_users.depends_on).contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "users".to_string()
            }))
        );

        let summary = &views[1];
        assert_eq!(summary.name, "adult_users_summary");
        assert!(
            uses(&summary.depends_on).contains(&AttrTarget::object(DbObjectId::View {
                schema: "public".to_string(),
                name: "adult_users".to_string()
            }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_views_different_schemas() {
    with_test_db(async |db| {
        db.execute("CREATE SCHEMA app").await;
        db.execute("CREATE SCHEMA reporting").await;

        db.execute(
            "CREATE TABLE public.users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL
            )",
        )
        .await;

        db.execute(
            "CREATE TABLE app.products (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                price DECIMAL(10,2)
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW public.user_list AS
             SELECT name FROM public.users",
        )
        .await;

        db.execute(
            "CREATE VIEW reporting.product_summary AS
             SELECT COUNT(*) as total, AVG(price) as avg_price FROM app.products",
        )
        .await;

        let mut views = fetch(&mut *db.conn().await).await.unwrap();
        views.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));

        assert_eq!(views.len(), 2);

        let user_list = views
            .iter()
            .find(|v| v.schema == "public" && v.name == "user_list")
            .unwrap();
        assert!(
            uses(&user_list.depends_on).contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "users".to_string()
            }))
        );

        let product_summary = views
            .iter()
            .find(|v| v.schema == "reporting" && v.name == "product_summary")
            .unwrap();
        assert!(
            uses(&product_summary.depends_on).contains(&AttrTarget::object(DbObjectId::Table {
                schema: "app".to_string(),
                name: "products".to_string()
            }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_view_id_and_dependencies() {
    with_test_db(async |db| {
        db.execute("CREATE SCHEMA test_schema").await;
        db.execute(
            "CREATE TABLE test_schema.test_table (
                id SERIAL PRIMARY KEY,
                name TEXT
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW test_schema.test_view AS
             SELECT * FROM test_schema.test_table",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(
            view.id(),
            DbObjectId::View {
                schema: "test_schema".to_string(),
                name: "test_view".to_string()
            }
        );

        let deps = uses(&view.depends_on);
        assert_eq!(deps.len(), 4);

        // Should depend on the schema, the table and the columns it reads
        assert!(deps.contains(&AttrTarget::column(
            DbObjectId::Table {
                schema: "test_schema".to_string(),
                name: "test_table".to_string()
            },
            "id"
        )));
        assert!(deps.contains(&AttrTarget::column(
            DbObjectId::Table {
                schema: "test_schema".to_string(),
                name: "test_table".to_string()
            },
            "name"
        )));
        assert!(deps.contains(&AttrTarget::object(DbObjectId::Table {
            schema: "test_schema".to_string(),
            name: "test_table".to_string()
        })));
        assert!(deps.contains(&AttrTarget::object(DbObjectId::Schema {
            name: "test_schema".to_string()
        })));
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_no_dependencies() {
    with_test_db(async |db| {
        // Create a view with no table dependencies (uses only constants)
        db.execute(
            "CREATE VIEW constants AS
             SELECT 1 as one, 'hello' as greeting, NOW() as current_time",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "constants");
        assert_eq!(view.columns.len(), 3);

        // Should have no dependencies on tables/types/functions
        assert_eq!(uses(&view.depends_on).len(), 0);
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_comment() {
    with_test_db(async |db| {
        // Create a table and view with comment
        db.execute(
            "CREATE TABLE products (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                price DECIMAL(10,2)
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW expensive_products AS
             SELECT id, name, price FROM products WHERE price > 100.00",
        )
        .await;

        db.execute("COMMENT ON VIEW expensive_products IS 'View showing products over $100'")
            .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "expensive_products");
        assert_eq!(
            view.comment,
            Some("View showing products over $100".to_string())
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_custom_type_array_dependency() {
    with_test_db(async |db| {
        // Create custom type
        db.execute("CREATE TYPE priority AS ENUM ('low', 'medium', 'high')")
            .await;

        // Create table with array of custom type
        db.execute(
            "CREATE TABLE tasks (
                id SERIAL PRIMARY KEY,
                title TEXT NOT NULL,
                priorities priority[] NOT NULL
            )",
        )
        .await;

        // Create view that directly references the custom type in a WHERE clause
        // This forces PostgreSQL to create a direct dependency on the enum type
        db.execute(
            "CREATE VIEW task_summary AS
             SELECT id, title, priorities FROM tasks WHERE 'high'::priority = ANY(priorities)",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "task_summary");

        // The bug: should depend on "priority", not "_priority"
        // By using 'high'::priority in the WHERE clause, we force a direct dependency
        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Type {
                schema: "public".to_string(),
                name: "priority".to_string() // Should be "priority", not "_priority"
            }))
        );

        // Should also depend on the table
        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "tasks".to_string()
            }))
        );

        // Verify we don't have the incorrect "_priority" dependency
        assert!(
            !uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Type {
                schema: "public".to_string(),
                name: "_priority".to_string() // This should NOT be present
            }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_array_type_cast_dependency() {
    with_test_db(async |db| {
        // Create custom type
        db.execute("CREATE TYPE status AS ENUM ('active', 'inactive', 'pending')")
            .await;

        // Create table with array column
        db.execute(
            "CREATE TABLE items (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                statuses status[] NOT NULL
            )",
        )
        .await;

        // Create view that casts an array value - this should create dependency on the base type
        db.execute(
            "CREATE VIEW active_items AS
             SELECT id, name FROM items WHERE ARRAY['active']::status[] <@ statuses",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "active_items");

        // Should depend on "status", not "_status" (the array type name)
        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Type {
                schema: "public".to_string(),
                name: "status".to_string() // Should be "status", not "_status"
            }))
        );

        // Should also depend on the table
        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "items".to_string()
            }))
        );

        // Verify we don't have the incorrect "_status" dependency
        assert!(
            !uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Type {
                schema: "public".to_string(),
                name: "_status".to_string() // This should NOT be present
            }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_security_invoker() {
    with_test_db(async |db| {
        // security_invoker option requires PostgreSQL 15+
        if db.pg_major_version().await < 15 {
            return;
        }

        db.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW secure_users WITH (security_invoker = true) AS
             SELECT id, name FROM users",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "secure_users");
        assert!(plain_options(view).security_invoker);
        assert!(!plain_options(view).security_barrier);
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_security_barrier() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE sensitive_data (
                id SERIAL PRIMARY KEY,
                user_id INT,
                data TEXT
            )",
        )
        .await;

        db.execute(
            "CREATE VIEW user_data WITH (security_barrier = true) AS
             SELECT id, data FROM sensitive_data WHERE user_id = current_setting('app.user_id')::INT",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "user_data");
        assert!(!plain_options(view).security_invoker);
        assert!(plain_options(view).security_barrier);
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_multi_dimensional_array_column() {
    with_test_db(async |db| {
        // Create a custom type for testing
        db.execute("CREATE TYPE cell_state AS ENUM ('empty', 'filled', 'blocked')")
            .await;

        // Create table with multi-dimensional arrays
        db.execute(
            "CREATE TABLE game_boards (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                board_2d cell_state[][] NOT NULL,
                board_3d cell_state[][][] NOT NULL,
                matrix INTEGER[][]
            )",
        )
        .await;

        // Create view that exposes these columns
        db.execute(
            "CREATE VIEW board_view AS
             SELECT id, name, board_2d, board_3d, matrix FROM game_boards",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        assert_eq!(view.schema, "public");
        assert_eq!(view.name, "board_view");
        assert_eq!(view.columns.len(), 5);

        // PostgreSQL doesn't track attndims for view columns, so multi-dimensional
        // arrays appear as single-dimension (integer[][] becomes integer[])
        let board_2d_col = view.columns.iter().find(|c| c.name == "board_2d").unwrap();
        assert!(
            board_2d_col
                .type_
                .as_deref()
                .unwrap()
                .contains("cell_state")
        );
        assert!(board_2d_col.type_.as_deref().unwrap().contains("[]"));

        let board_3d_col = view.columns.iter().find(|c| c.name == "board_3d").unwrap();
        assert!(
            board_3d_col
                .type_
                .as_deref()
                .unwrap()
                .contains("cell_state")
        );

        let matrix_col = view.columns.iter().find(|c| c.name == "matrix").unwrap();
        assert!(matrix_col.type_.as_deref().unwrap().contains("integer"));
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_underscore_prefixed_type() {
    with_test_db(async |db| {
        // Type legitimately starting with underscore (not an array indicator)
        db.execute("CREATE TYPE _internal_status AS ENUM ('pending', 'processing', 'done')")
            .await;

        db.execute(
            "CREATE TABLE tasks (
                id SERIAL PRIMARY KEY,
                status _internal_status NOT NULL
            )",
        )
        .await;

        db.execute("CREATE VIEW task_view AS SELECT id, status FROM tasks")
            .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(views.len(), 1);
        let view = &views[0];

        let status_col = view.columns.iter().find(|c| c.name == "status").unwrap();
        assert!(
            status_col
                .type_
                .as_deref()
                .unwrap()
                .contains("_internal_status")
        );
    })
    .await;
}

/// Test that a view referencing a table's composite type
/// correctly depends on DbObjectId::Table, not DbObjectId::Type
#[tokio::test]
async fn test_fetch_view_with_table_composite_type_dependency() {
    with_test_db(async |db| {
        // Create a table - its composite type is automatically available
        db.execute(
            "CREATE TABLE orders (
                id SERIAL PRIMARY KEY,
                status TEXT NOT NULL,
                total NUMERIC(10,2)
            )",
        )
        .await;

        // Create a table that uses the orders composite type
        db.execute(
            "CREATE TABLE order_history (
                id SERIAL PRIMARY KEY,
                old_order orders,
                new_order orders
            )",
        )
        .await;

        // Create view that references the table composite type directly via cast
        db.execute(
            "CREATE VIEW order_summary AS
             SELECT id, old_order, new_order, ROW(1, 'test', 100.00)::orders as sample_order
             FROM order_history",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();

        let view = views
            .iter()
            .find(|v| v.name == "order_summary")
            .expect("order_summary view should exist");

        // Should depend on Table (for the composite type from cast), not Type
        let deps = uses(&view.depends_on);

        // Check that we have a Table dependency for orders (from the composite type cast)
        assert!(
            deps.contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "orders".to_string()
            })),
            "View should depend on DbObjectId::Table for table composite type. Deps: {:?}",
            deps
        );

        // Should NOT have a Type dependency for orders
        assert!(
            !deps
                .iter()
                .any(|d| matches!(&d.object, DbObjectId::Type { name, .. } if name == "orders")),
            "Should not have DbObjectId::Type for table composite type"
        );

        // Should also depend on the order_history table
        assert!(
            deps.contains(&AttrTarget::object(DbObjectId::Table {
                schema: "public".to_string(),
                name: "order_history".to_string()
            })),
            "View should depend on order_history table"
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_materialized_view() {
    with_test_db(async |db| {
        for statement in [
            "CREATE TABLE orders (id SERIAL PRIMARY KEY, total NUMERIC, note TEXT)",
            "CREATE MATERIALIZED VIEW totals
               WITH (fillfactor = 70, toast.autovacuum_enabled = false)
               AS SELECT sum(total) AS total, max(note) AS note FROM orders",
            "CREATE MATERIALIZED VIEW empty AS SELECT total FROM totals WITH NO DATA",
            "COMMENT ON MATERIALIZED VIEW totals IS 'all of it'",
        ] {
            db.execute(statement).await;
        }

        let views = fetch(&mut *db.conn().await).await.unwrap();
        let id = |name: &str| DbObjectId::MaterializedView {
            schema: "public".to_string(),
            name: name.to_string(),
        };
        let [empty, totals] = views.as_slice() else {
            panic!("expected two views: {views:?}");
        };
        assert_eq!((empty.id(), totals.id()), (id("empty"), id("totals")));
        assert_eq!(totals.comment.as_deref(), Some("all of it"));
        let columns: Vec<&str> = totals.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(columns, ["total", "note"]);

        let ViewKind::Materialized(of_totals) = &totals.kind else {
            panic!("not materialized: {totals:?}");
        };
        assert!(of_totals.populated);
        let parameters: Vec<_> = of_totals.storage_parameters.iter().collect();
        assert_eq!(
            format!("{parameters:?}"),
            r#"[("fillfactor", "70"), ("toast.autovacuum_enabled", "false")]"#
        );
        let ViewKind::Materialized(of_empty) = &empty.kind else {
            panic!("not materialized: {empty:?}");
        };
        assert!(!of_empty.populated);
        assert!(empty.depends_on.iter().any(|d| d.on == id("totals").into()));
    })
    .await;
}
#[tokio::test]
async fn test_fetch_view_with_collation_dependency() {
    with_test_db(async |db| {
        db.execute(
            "CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
        )
        .await;
        db.execute("CREATE TABLE people (id SERIAL PRIMARY KEY, name TEXT)")
            .await;
        db.execute(
            "CREATE VIEW sorted_people AS
             SELECT id, name FROM people ORDER BY name COLLATE case_insensitive",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();
        let view = views
            .iter()
            .find(|v| v.name == "sorted_people")
            .expect("sorted_people view should exist");

        assert!(
            uses(&view.depends_on).contains(&AttrTarget::object(DbObjectId::Collation {
                schema: "public".to_string(),
                name: "case_insensitive".to_string()
            })),
            "view should depend on the collation it references. Deps: {:?}",
            uses(&view.depends_on)
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_view_with_system_collation_has_no_collation_dependency() {
    with_test_db(async |db| {
        db.execute("CREATE TABLE people (id SERIAL PRIMARY KEY, name TEXT)")
            .await;
        db.execute(
            "CREATE VIEW sorted_people AS
             SELECT id, name FROM people ORDER BY name COLLATE \"C\"",
        )
        .await;

        let views = fetch(&mut *db.conn().await).await.unwrap();
        let view = views
            .iter()
            .find(|v| v.name == "sorted_people")
            .expect("sorted_people view should exist");

        assert!(
            !uses(&view.depends_on)
                .iter()
                .any(|d| matches!(&d.object, DbObjectId::Collation { .. })),
            "system collations must not appear as dependencies. Deps: {:?}",
            uses(&view.depends_on)
        );
    })
    .await;
}
