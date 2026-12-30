//! Shared SQL rendering for CREATE TABLE statements
//!
//! This module provides consistent table rendering across both schema generation
//! and migration operations to ensure identical SQL output.

use crate::catalog::constraint::Constraint;
use crate::catalog::table::{Column, TableSettings};
use crate::render::collation::collate_clause;
use crate::render::quote_ident;
use crate::render::sequence::identity_clause;
use crate::render::sql::constraint::render_constraint;
use crate::render::sql::index::render_storage_parameters;

/// Render a complete CREATE TABLE statement.
///
/// This function handles all PostgreSQL table features:
/// - Column definitions with data types
/// - NOT NULL constraints
/// - DEFAULT values
/// - Generated columns (GENERATED ALWAYS AS ... STORED)
/// - Constraints
/// - Proper SQL formatting and identifier quoting
pub fn render_create_table(
    schema: &str,
    name: &str,
    columns: &[Column],
    settings: &TableSettings,
    constraints: &[Constraint],
) -> String {
    let mut sql = String::new();

    // CREATE TABLE schema.name
    sql.push_str(if settings.unlogged {
        "CREATE UNLOGGED TABLE "
    } else {
        "CREATE TABLE "
    });
    sql.push_str(&format!("{}.{}", quote_ident(schema), quote_ident(name)));

    // A partition gets its columns from its parent.
    let partition_of = settings.partition_of.as_ref();
    if let Some(parent) = partition_of {
        sql.push_str(&format!(
            " PARTITION OF {}.{}",
            quote_ident(&parent.schema),
            quote_ident(&parent.name)
        ));
    }
    let columns = if partition_of.is_some() { &[] } else { columns };

    let mut definitions = Vec::new();

    for column in columns {
        let mut col_def = String::new();

        // Column name and data type (format_type() never includes COLLATE, so
        // any explicit collation is appended here)
        col_def.push_str(&format!(
            "    {} {}{}",
            quote_ident(&column.name),
            column.data_type,
            collate_clause(column.collation.as_ref())
        ));

        // Generated column expression (must come before default and not null)
        if let Some(ref generated) = column.generated {
            col_def.push_str(&format!(" {}", generated.as_sql()));
        }

        // Identity column (mutually exclusive with generated and default)
        if let Some(ref identity) = column.identity {
            col_def.push_str(&format!(" {}", identity_clause(identity)));
        }

        if let Some(ref default) = column.default {
            col_def.push_str(&format!(" DEFAULT {}", default));
        }

        // NOT NULL constraint
        if column.not_null {
            col_def.push_str(" NOT NULL");
        }

        definitions.push(col_def);
    }

    for constraint in constraints {
        definitions.push(format!("    {}", render_constraint(constraint)));
    }

    // Join all definitions
    if !definitions.is_empty() || partition_of.is_none() {
        sql.push_str(&format!(" (\n{}\n)", definitions.join(",\n")));
    }
    if let Some(parent) = partition_of {
        sql.push_str(&format!(" {}", parent.bound));
    }
    if let Some(key) = &settings.partition_key {
        sql.push_str(&format!(" PARTITION BY {key}"));
    }
    if !settings.storage_parameters.is_empty() {
        sql.push_str(&format!(
            " WITH ({})",
            render_storage_parameters(&settings.storage_parameters)
        ));
    }
    sql.push(';');

    sql
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::constraint::{ConstraintType, Key, Validity};
    use crate::catalog::table::{Generated, GeneratedStorage};

    fn primary_key(schema: &str, table: &str, columns: &[&str]) -> Constraint {
        Constraint {
            schema: schema.to_string(),
            table_name: table.to_string(),
            name: format!("{table}_pkey"),
            constraint_type: ConstraintType::PrimaryKey {
                key: Key {
                    columns: columns.iter().map(|c| c.to_string()).collect(),
                    ..Default::default()
                },
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        }
    }

    #[test]
    fn test_render_basic_table() {
        let sql = render_create_table(
            "public",
            "users",
            &[
                Column {
                    name: "id".to_string(),
                    data_type: "integer".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
                Column {
                    name: "email".to_string(),
                    data_type: "text".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
            ],
            &TableSettings::default(),
            &[],
        );
        assert_eq!(
            sql,
            "CREATE TABLE \"public\".\"users\" (\n    \"id\" integer NOT NULL,\n    \"email\" text NOT NULL\n);"
        );
    }

    #[test]
    fn test_render_table_with_primary_key() {
        let sql = render_create_table(
            "public",
            "users",
            &[
                Column {
                    name: "id".to_string(),
                    data_type: "integer".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
                Column {
                    name: "email".to_string(),
                    data_type: "text".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
            ],
            &TableSettings::default(),
            &[primary_key("public", "users", &["id"])],
        );
        assert_eq!(
            sql,
            "CREATE TABLE \"public\".\"users\" (\n    \"id\" integer NOT NULL,\n    \"email\" text NOT NULL,\n    CONSTRAINT \"users_pkey\" PRIMARY KEY (\"id\")\n);"
        );
    }

    #[test]
    fn test_render_table_with_compound_primary_key() {
        let sql = render_create_table(
            "public",
            "user_roles",
            &[
                Column {
                    name: "user_id".to_string(),
                    data_type: "integer".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
                Column {
                    name: "role_id".to_string(),
                    data_type: "integer".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
            ],
            &TableSettings::default(),
            &[primary_key("public", "user_roles", &["user_id", "role_id"])],
        );
        assert_eq!(
            sql,
            "CREATE TABLE \"public\".\"user_roles\" (\n    \"user_id\" integer NOT NULL,\n    \"role_id\" integer NOT NULL,\n    CONSTRAINT \"user_roles_pkey\" PRIMARY KEY (\"user_id\", \"role_id\")\n);"
        );
    }

    #[test]
    fn test_render_table_with_defaults_and_nullability() {
        let sql = render_create_table(
            "public",
            "posts",
            &[
                Column {
                    name: "id".to_string(),
                    data_type: "integer".to_string(),
                    default: Some("nextval('posts_id_seq'::regclass)".to_string()),
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
                Column {
                    name: "title".to_string(),
                    data_type: "text".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
                Column {
                    name: "content".to_string(),
                    data_type: "text".to_string(),
                    default: None,
                    not_null: false,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
                Column {
                    name: "created_at".to_string(),
                    data_type: "timestamp with time zone".to_string(),
                    default: Some("CURRENT_TIMESTAMP".to_string()),
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
            ],
            &TableSettings::default(),
            &[primary_key("public", "posts", &["id"])],
        );
        assert_eq!(
            sql,
            "CREATE TABLE \"public\".\"posts\" (\n    \"id\" integer DEFAULT nextval('posts_id_seq'::regclass) NOT NULL,\n    \"title\" text NOT NULL,\n    \"content\" text,\n    \"created_at\" timestamp with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,\n    CONSTRAINT \"posts_pkey\" PRIMARY KEY (\"id\")\n);"
        );
    }

    #[test]
    fn test_render_table_with_generated_column() {
        let sql = render_create_table(
            "public",
            "users",
            &[
                Column {
                    name: "first_name".to_string(),
                    data_type: "text".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
                Column {
                    name: "last_name".to_string(),
                    data_type: "text".to_string(),
                    default: None,
                    not_null: true,
                    generated: None,
                    identity: None,
                    collation: None,
                    comment: None,
                },
                Column {
                    name: "full_name".to_string(),
                    data_type: "text".to_string(),
                    default: None,
                    not_null: false,
                    generated: Some(Generated {
                        expression: "first_name || ' ' || last_name".to_string(),
                        storage: GeneratedStorage::Stored,
                    }),
                    identity: None,
                    collation: None,
                    comment: None,
                },
            ],
            &TableSettings::default(),
            &[],
        );
        assert_eq!(
            sql,
            "CREATE TABLE \"public\".\"users\" (\n    \"first_name\" text NOT NULL,\n    \"last_name\" text NOT NULL,\n    \"full_name\" text GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED\n);"
        );
    }

    #[test]
    fn test_render_table_minimal() {
        let sql = render_create_table(
            "app",
            "simple_table",
            &[Column {
                name: "data".to_string(),
                data_type: "jsonb".to_string(),
                default: None,
                not_null: false,
                generated: None,
                identity: None,
                collation: None,
                comment: None,
            }],
            &TableSettings::default(),
            &[],
        );
        assert_eq!(
            sql,
            "CREATE TABLE \"app\".\"simple_table\" (\n    \"data\" jsonb\n);"
        );
    }
}
