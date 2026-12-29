use crate::helpers::harness::with_test_db;
use crate::helpers::raw::load_converted;
use anyhow::Result;
use pgmt::catalog::id::DependsOn;
use pgmt::catalog::target::AttrTarget;

use pgmt::catalog::id::DbObjectId;
use pgmt::catalog::raw::table as raw_table;
use pgmt::catalog::table::Table;
use sqlx::postgres::PgConnection;

async fn fetch(conn: &mut PgConnection) -> Result<Vec<Table>> {
    load_converted(conn, raw_table::load).await
}

#[tokio::test]
async fn test_fetch_basic_table() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE users (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            email TEXT
        )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "users");
        assert_eq!(table.columns.len(), 3);

        assert_eq!(table.columns[0].name, "id");
        assert_eq!(table.columns[0].data_type, "integer");
        assert!(table.columns[0].not_null);
        assert!(table.columns[0].default.is_some());

        assert_eq!(table.columns[1].name, "name");
        assert_eq!(table.columns[1].data_type, "text");
        assert!(table.columns[1].not_null);

        assert_eq!(table.columns[2].name, "email");
        assert_eq!(table.columns[2].data_type, "text");
        assert!(!table.columns[2].not_null);

        assert!(table.primary_key.is_some());
        let pk = table.primary_key.as_ref().unwrap();
        assert_eq!(pk.name, "users_pkey");
        assert_eq!(pk.key.columns, vec!["id"]);

        // Table depends on schema and sequence (for SERIAL column)
        assert_eq!(table.depends_on().len(), 2);
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Schema {
                    name: "public".to_string()
                }))
        );
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Sequence {
                    schema: "public".to_string(),
                    name: "users_id_seq".to_string()
                }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_without_primary_key() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE logs (
            timestamp TIMESTAMP NOT NULL,
            level TEXT NOT NULL,
            message TEXT
        )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "logs");
        assert_eq!(table.columns.len(), 3);
        assert!(table.primary_key.is_none());
    })
    .await;
}

#[tokio::test]
async fn test_fetch_compound_primary_key() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE order_items (
                order_id INTEGER NOT NULL,
                product_id INTEGER NOT NULL,
                quantity INTEGER NOT NULL,
                PRIMARY KEY (order_id, product_id)
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "order_items");

        assert!(table.primary_key.is_some());
        let pk = table.primary_key.as_ref().unwrap();
        assert_eq!(pk.name, "order_items_pkey");
        assert_eq!(pk.key.columns, vec!["order_id", "product_id"]);
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_custom_types() {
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

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "accounts");

        let status_col = table.columns.iter().find(|c| c.name == "status").unwrap();
        assert_eq!(status_col.data_type, "\"public\".\"status\"");
        assert!(status_col.not_null);

        assert_eq!(table.depends_on().len(), 3);
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Schema {
                    name: "public".to_string()
                }))
        );
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "status".to_string()
                }))
        );
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Sequence {
                    schema: "public".to_string(),
                    name: "accounts_id_seq".to_string()
                }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_domain_column() -> anyhow::Result<()> {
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

        let tables = fetch(&mut *db.conn().await).await.unwrap();
        let table = tables.iter().find(|t| t.name == "transactions").unwrap();

        // Should depend on Domain, NOT Type
        let deps = table.depends_on();
        assert!(deps.contains(&AttrTarget::object(DbObjectId::Domain {
            schema: "public".to_string(),
            name: "positive_amount".to_string(),
        })));
        // Should NOT contain Type variant for domain
        assert!(!deps.iter().any(
            |d| matches!(&d.object, DbObjectId::Type { name, .. } if name == "positive_amount")
        ));

        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_fetch_table_with_generated_column() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE products (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                price DECIMAL(10,2) NOT NULL,
                discounted_price DECIMAL(10,2) GENERATED ALWAYS AS (price * 0.9) STORED
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "products");

        let gen_col = table
            .columns
            .iter()
            .find(|c| c.name == "discounted_price")
            .unwrap();
        assert_eq!(gen_col.data_type, "numeric(10,2)");
        assert!(gen_col.generated.is_some());
        assert!(gen_col.default.is_none()); // Generated columns don't have defaults
    })
    .await;
}

#[tokio::test]
async fn test_fetch_multiple_tables_different_schemas() {
    with_test_db(async |db| {
        db.execute("CREATE SCHEMA app").await;
        db.execute("CREATE SCHEMA audit").await;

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
            "CREATE TABLE audit.log_entries (
                id SERIAL PRIMARY KEY,
                action TEXT NOT NULL,
                timestamp TIMESTAMP DEFAULT NOW()
            )",
        )
        .await;

        let mut tables = fetch(&mut *db.conn().await).await.unwrap();
        tables.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));

        assert_eq!(tables.len(), 3);

        let users_table = &tables
            .iter()
            .find(|t| t.schema == "public" && t.name == "users")
            .unwrap();
        assert_eq!(users_table.columns.len(), 2);
        assert!(users_table.primary_key.is_some());

        let products_table = &tables
            .iter()
            .find(|t| t.schema == "app" && t.name == "products")
            .unwrap();
        assert_eq!(products_table.columns.len(), 3);
        assert!(products_table.primary_key.is_some());
        assert_eq!(products_table.depends_on().len(), 2);
        assert!(
            products_table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Schema {
                    name: "app".to_string()
                }))
        );
        assert!(
            products_table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Sequence {
                    schema: "app".to_string(),
                    name: "products_id_seq".to_string()
                }))
        );

        let log_table = &tables
            .iter()
            .find(|t| t.schema == "audit" && t.name == "log_entries")
            .unwrap();
        assert_eq!(log_table.columns.len(), 3);
        assert!(log_table.primary_key.is_some());
        assert_eq!(log_table.depends_on().len(), 2);
        assert!(
            log_table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Schema {
                    name: "audit".to_string()
                }))
        );
        assert!(
            log_table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Sequence {
                    schema: "audit".to_string(),
                    name: "log_entries_id_seq".to_string()
                }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_function_dependency() {
    with_test_db(async |db| {
        db.execute(
            "CREATE OR REPLACE FUNCTION calculate_hash(input TEXT)
             RETURNS TEXT AS $$
             BEGIN
                 RETURN md5(input);
             END;
             $$ LANGUAGE plpgsql IMMUTABLE",
        )
        .await;

        db.execute(
            "CREATE TABLE documents (
                id SERIAL PRIMARY KEY,
                content TEXT NOT NULL,
                content_hash TEXT GENERATED ALWAYS AS (calculate_hash(content)) STORED
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "documents");

        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Function {
                    schema: "public".to_string(),
                    name: "calculate_hash".to_string(),
                    arguments: "input text".to_string(),
                }))
        );

        let hash_col = table
            .columns
            .iter()
            .find(|c| c.name == "content_hash")
            .unwrap();
        assert!(hash_col.expression_depends_on.contains(&AttrTarget::object(
            DbObjectId::Function {
                schema: "public".to_string(),
                name: "calculate_hash".to_string(),
                arguments: "input text".to_string(),
            }
        )));
    })
    .await;
}

#[tokio::test]
async fn test_table_id_and_dependencies() {
    with_test_db(async |db| {
        db.execute("CREATE SCHEMA test_schema").await;
        db.execute(
            "CREATE TABLE test_schema.test_table (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(
            table.id(),
            DbObjectId::Table {
                schema: "test_schema".to_string(),
                name: "test_table".to_string()
            }
        );

        // Table depends on schema and sequence (for SERIAL column)
        let deps = table.depends_on();
        assert_eq!(deps.len(), 2);
        assert!(deps.contains(&AttrTarget::object(DbObjectId::Schema {
            name: "test_schema".to_string()
        })));
        assert!(deps.contains(&AttrTarget::object(DbObjectId::Sequence {
            schema: "test_schema".to_string(),
            name: "test_table_id_seq".to_string()
        })));
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_serial_columns() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE products (
                id SERIAL PRIMARY KEY,
                big_id BIGSERIAL NOT NULL,
                small_id SMALLSERIAL NOT NULL,
                name TEXT NOT NULL
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "products");
        assert_eq!(table.columns.len(), 4);

        assert_eq!(table.columns[0].name, "id");
        assert_eq!(table.columns[0].data_type, "integer");
        assert!(table.columns[0].not_null);
        assert!(table.columns[0].default.is_some());

        // Verify SERIAL column depends on its underlying sequence
        let has_sequence_dep = table.columns[0].expression_depends_on.iter().any(|dep| {
            matches!(&dep.object, DbObjectId::Sequence { schema, name }
                if schema == "public" && name == "products_id_seq")
        });
        assert!(
            has_sequence_dep,
            "SERIAL column should depend on its sequence"
        );

        // Table should also depend on the sequence
        let table_has_sequence_dep = table.depends_on().iter().any(|dep| {
            matches!(&dep.object, DbObjectId::Sequence { schema, name }
                if schema == "public" && name == "products_id_seq")
        });
        assert!(
            table_has_sequence_dep,
            "Table with SERIAL should depend on sequence"
        );

        assert_eq!(table.columns[1].name, "big_id");
        assert_eq!(table.columns[1].data_type, "bigint");
        assert!(table.columns[1].not_null);
        assert!(table.columns[1].default.is_some());

        assert_eq!(table.columns[2].name, "small_id");
        assert_eq!(table.columns[2].data_type, "smallint");
        assert!(table.columns[2].not_null);
        assert!(table.columns[2].default.is_some());

        assert_eq!(table.columns[3].name, "name");
        assert_eq!(table.columns[3].data_type, "text");
        assert!(table.columns[3].not_null);
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_array_columns() {
    with_test_db(async |db| {
        // Create a custom type for testing multi-dimensional array dependency tracking
        db.execute("CREATE TYPE matrix_cell AS ENUM ('empty', 'filled')")
            .await;

        db.execute(
            "CREATE TABLE documents (
                id SERIAL PRIMARY KEY,
                tags TEXT[] NOT NULL,
                scores INTEGER[],
                matrix INTEGER[][],
                keywords VARCHAR(50)[],
                board_2d matrix_cell[][] NOT NULL,
                board_3d matrix_cell[][][] NOT NULL
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "documents");
        assert_eq!(table.columns.len(), 7);

        // System type arrays - verify data_type formatting
        let tags_col = table.columns.iter().find(|c| c.name == "tags").unwrap();
        assert_eq!(tags_col.data_type, "text[]");
        assert!(tags_col.not_null);

        let scores_col = table.columns.iter().find(|c| c.name == "scores").unwrap();
        assert_eq!(scores_col.data_type, "integer[]");
        assert!(!scores_col.not_null);

        let matrix_col = table.columns.iter().find(|c| c.name == "matrix").unwrap();
        assert_eq!(matrix_col.data_type, "integer[]");
        assert!(!matrix_col.not_null);

        let keywords_col = table.columns.iter().find(|c| c.name == "keywords").unwrap();
        assert_eq!(keywords_col.data_type, "character varying(50)[]");
        assert!(!keywords_col.not_null);

        // Custom type multi-dimensional arrays - verify data_type rendering and dependency tracking
        // Both 2D and 3D arrays should depend on the base type "matrix_cell"
        let board_2d_col = table.columns.iter().find(|c| c.name == "board_2d").unwrap();
        assert_eq!(board_2d_col.data_type, "\"public\".\"matrix_cell\"[][]");
        assert!(
            board_2d_col
                .depends_on
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "matrix_cell".to_string()
                }))
        );

        let board_3d_col = table.columns.iter().find(|c| c.name == "board_3d").unwrap();
        assert_eq!(board_3d_col.data_type, "\"public\".\"matrix_cell\"[][][]");
        assert!(
            board_3d_col
                .depends_on
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "matrix_cell".to_string()
                }))
        );

        // Only one type dependency (not separate deps for each dimension)
        let type_deps: Vec<_> = table
            .depends_on()
            .iter()
            .filter(|d| matches!(&d.object, DbObjectId::Type { .. }))
            .collect();
        assert_eq!(type_deps.len(), 1);
    })
    .await;
}

#[tokio::test]
async fn test_fetch_empty_table() {
    with_test_db(async |db| {
        // PostgreSQL allows tables with no columns
        db.execute("CREATE TABLE empty_table ()").await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "empty_table");
        assert_eq!(table.columns.len(), 0);
        assert!(table.primary_key.is_none());

        assert_eq!(
            table.depends_on(),
            vec![AttrTarget::object(DbObjectId::Schema {
                name: "public".to_string()
            })]
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_custom_array_types() {
    with_test_db(async |db| {
        db.execute("CREATE TYPE priority AS ENUM ('low', 'medium', 'high')")
            .await;
        db.execute(
            "CREATE TABLE tasks (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                priorities priority[] NOT NULL
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "tasks");

        let priorities_col = table
            .columns
            .iter()
            .find(|c| c.name == "priorities")
            .unwrap();
        assert_eq!(priorities_col.data_type, "\"public\".\"priority\"[]");
        assert!(priorities_col.not_null);

        assert_eq!(table.depends_on().len(), 3);
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Schema {
                    name: "public".to_string()
                }))
        );
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "priority".to_string()
                }))
        );
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Sequence {
                    schema: "public".to_string(),
                    name: "tasks_id_seq".to_string()
                }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_column_ordering() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE test_order (
                z_last TEXT,
                a_first INTEGER,
                m_middle BOOLEAN,
                b_second TIMESTAMP,
                y_almost_last DECIMAL(10,2)
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "test_order");
        assert_eq!(table.columns.len(), 5);

        // Columns are in definition order, not alphabetical
        assert_eq!(table.columns[0].name, "z_last");
        assert_eq!(table.columns[0].data_type, "text");

        assert_eq!(table.columns[1].name, "a_first");
        assert_eq!(table.columns[1].data_type, "integer");

        assert_eq!(table.columns[2].name, "m_middle");
        assert_eq!(table.columns[2].data_type, "boolean");

        assert_eq!(table.columns[3].name, "b_second");
        assert_eq!(table.columns[3].data_type, "timestamp without time zone");

        assert_eq!(table.columns[4].name, "y_almost_last");
        assert_eq!(table.columns[4].data_type, "numeric(10,2)");
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_comment() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE products (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                price DECIMAL(10,2)
            )",
        )
        .await;
        db.execute("COMMENT ON TABLE products IS 'Product catalog table'")
            .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "products");
        assert_eq!(table.comment, Some("Product catalog table".to_string()));
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_column_comments() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                email TEXT,
                created_at TIMESTAMP DEFAULT NOW()
            )",
        )
        .await;
        db.execute("COMMENT ON COLUMN users.id IS 'Unique user identifier'")
            .await;
        db.execute("COMMENT ON COLUMN users.name IS 'Full name of the user'")
            .await;
        db.execute("COMMENT ON COLUMN users.email IS 'Email address for notifications'")
            .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "users");

        assert_eq!(table.columns[0].name, "id");
        assert_eq!(
            table.columns[0].comment,
            Some("Unique user identifier".to_string())
        );

        assert_eq!(table.columns[1].name, "name");
        assert_eq!(
            table.columns[1].comment,
            Some("Full name of the user".to_string())
        );

        assert_eq!(table.columns[2].name, "email");
        assert_eq!(
            table.columns[2].comment,
            Some("Email address for notifications".to_string())
        );

        assert_eq!(table.columns[3].name, "created_at");
        assert_eq!(table.columns[3].comment, None);
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_and_column_comments() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE orders (
                id SERIAL PRIMARY KEY,
                customer_id INTEGER NOT NULL,
                total DECIMAL(10,2) NOT NULL,
                status TEXT DEFAULT 'pending'
            )",
        )
        .await;
        db.execute("COMMENT ON TABLE orders IS 'Customer order records'")
            .await;
        db.execute("COMMENT ON COLUMN orders.customer_id IS 'Reference to customer table'")
            .await;
        db.execute("COMMENT ON COLUMN orders.total IS 'Order total amount in USD'")
            .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "orders");
        assert_eq!(table.comment, Some("Customer order records".to_string()));

        let customer_id_col = table
            .columns
            .iter()
            .find(|c| c.name == "customer_id")
            .unwrap();
        assert_eq!(
            customer_id_col.comment,
            Some("Reference to customer table".to_string())
        );

        let total_col = table.columns.iter().find(|c| c.name == "total").unwrap();
        assert_eq!(
            total_col.comment,
            Some("Order total amount in USD".to_string())
        );

        let id_col = table.columns.iter().find(|c| c.name == "id").unwrap();
        assert_eq!(id_col.comment, None);

        let status_col = table.columns.iter().find(|c| c.name == "status").unwrap();
        assert_eq!(status_col.comment, None);
    })
    .await;
}

#[tokio::test]
async fn test_fetch_table_with_underscore_prefixed_custom_type() {
    // Tests that custom types legitimately starting with underscore are handled correctly.
    // This ensures we don't incorrectly strip the underscore when resolving array element types.
    with_test_db(async |db| {
        // Create a type that legitimately starts with underscore
        db.execute("CREATE TYPE _internal_status AS ENUM ('pending', 'processing', 'complete')")
            .await;
        db.execute(
            "CREATE TABLE items (
                id SERIAL PRIMARY KEY,
                status _internal_status NOT NULL,
                statuses _internal_status[] NOT NULL
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "items");

        // Scalar column should depend on "_internal_status"
        let status_col = table.columns.iter().find(|c| c.name == "status").unwrap();
        assert!(
            status_col
                .depends_on
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "_internal_status".to_string() // Underscore preserved
                }))
        );

        // Array column should also depend on "_internal_status" (the element type)
        let statuses_col = table.columns.iter().find(|c| c.name == "statuses").unwrap();
        assert!(
            statuses_col
                .depends_on
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "_internal_status".to_string() // Underscore preserved, not "internal_status"
                }))
        );

        // Verify the overall table dependencies
        assert!(
            table
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Type {
                    schema: "public".to_string(),
                    name: "_internal_status".to_string()
                }))
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_primary_key_with_comment() {
    with_test_db(async |db| {
        db.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL
            )",
        )
        .await;
        db.execute("COMMENT ON CONSTRAINT users_pkey ON users IS 'Primary key for users table'")
            .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert_eq!(table.schema, "public");
        assert_eq!(table.name, "users");

        assert!(table.primary_key.is_some());
        let pk = table.primary_key.as_ref().unwrap();
        assert_eq!(pk.name, "users_pkey");
        assert_eq!(pk.key.columns, vec!["id"]);
        assert_eq!(pk.comment, Some("Primary key for users table".to_string()));
    })
    .await;
}

/// Test that a table column referencing another table's composite type
/// correctly depends on DbObjectId::Table, not DbObjectId::Type
#[tokio::test]
async fn test_fetch_table_with_composite_type_column() {
    with_test_db(async |db| {
        // Create a table - its composite type is automatically available as "orders"
        db.execute(
            "CREATE TABLE orders (
                id SERIAL PRIMARY KEY,
                status TEXT NOT NULL
            )",
        )
        .await;

        // Create a table with a column that uses the orders table's composite type
        db.execute(
            "CREATE TABLE order_history (
                id SERIAL PRIMARY KEY,
                old_order orders,
                new_order orders
            )",
        )
        .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();

        let order_history = tables
            .iter()
            .find(|t| t.name == "order_history")
            .expect("order_history table should exist");

        // The columns using table composite type should depend on the table
        let old_order_col = order_history
            .columns
            .iter()
            .find(|c| c.name == "old_order")
            .expect("old_order column should exist");

        // Should depend on Table, not Type
        assert!(
            old_order_col
                .depends_on
                .contains(&AttrTarget::object(DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "orders".to_string()
                })),
            "Should depend on DbObjectId::Table for table composite type, got: {:?}",
            old_order_col.depends_on
        );

        // Should NOT have a Type dependency for the same name
        assert!(
            !old_order_col
                .depends_on
                .iter()
                .any(|d| matches!(&d.object, DbObjectId::Type { name, .. } if name == "orders")),
            "Should not have DbObjectId::Type for table composite type"
        );

        // Table-level dependencies should also include the table
        assert!(
            order_history
                .depends_on()
                .contains(&AttrTarget::object(DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "orders".to_string()
                })),
            "order_history table should depend on orders table"
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_column_with_explicit_collation() {
    with_test_db(async |db| {
        db.execute(
            "CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
        )
        .await;
        db.execute("CREATE TABLE users (id integer, name text COLLATE case_insensitive)")
            .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();
        assert_eq!(tables.len(), 1);
        let table = &tables[0];

        assert!(table.columns[0].collation.is_none());

        let collation = table.columns[1]
            .collation
            .as_ref()
            .expect("explicitly collated column carries its collation");
        assert_eq!(collation.schema, "public");
        assert_eq!(collation.name, "case_insensitive");

        // The user collation is a managed object the table depends on.
        assert!(
            table.depends_on().contains(&AttrTarget::object(DbObjectId::Collation {
                schema: "public".to_string(),
                name: "case_insensitive".to_string()
            })),
            "table must depend on the column's collation, got: {:?}",
            table.depends_on()
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_plain_text_column_has_no_collation() {
    with_test_db(async |db| {
        db.execute("CREATE TABLE notes (id integer, body text, tags text[])")
            .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();
        let table = &tables[0];

        // Default-collated columns stay None so plain text columns never
        // diff or render a COLLATE clause.
        for column in &table.columns {
            assert!(
                column.collation.is_none(),
                "column {} should have no collation",
                column.name
            );
        }
        assert!(
            !table
                .depends_on()
                .iter()
                .any(|d| matches!(&d.object, DbObjectId::Collation { .. })),
            "no collation dependency expected"
        );
    })
    .await;
}

#[tokio::test]
async fn test_fetch_column_with_system_collation_has_no_managed_dependency() {
    with_test_db(async |db| {
        db.execute("CREATE TABLE users (code text COLLATE \"C\")")
            .await;

        let tables = fetch(&mut *db.conn().await).await.unwrap();
        let table = &tables[0];

        // System collations are stored (and rendered) so the clause round-trips...
        let collation = table.columns[0]
            .collation
            .as_ref()
            .expect("COLLATE \"C\" is stored");
        assert_eq!(collation.schema, "pg_catalog");
        assert_eq!(collation.name, "C");

        // ...but pg_catalog collations are not managed objects.
        assert!(
            !table
                .depends_on()
                .iter()
                .any(|d| matches!(&d.object, DbObjectId::Collation { .. })),
            "system collation must not add a managed dependency, got: {:?}",
            table.depends_on()
        );
    })
    .await;
}
