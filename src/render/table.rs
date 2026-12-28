//! SQL rendering for table operations

use crate::catalog::id::DbObjectId;
use crate::diff::operations::{ColumnAction, TableOperation};
use crate::render::collation::collate_clause;
use crate::render::sequence::{identity_clause, set_identity_options};
use crate::render::sql::constraint::render_key;
use crate::render::sql::index::render_storage_parameters;
use crate::render::{RenderedSql, Safety, SqlRenderer, TxRequirement, quote_ident};

impl SqlRenderer for TableOperation {
    fn to_sql(&self) -> Vec<RenderedSql> {
        match self {
            TableOperation::Create {
                schema,
                name,
                columns,
                primary_key,
                settings,
            } => {
                // Create a temporary Table struct to use with shared rendering
                let mut table = crate::catalog::table::Table::new(
                    schema.clone(),
                    name.clone(),
                    columns.clone(),
                    primary_key.clone(),
                    None,   // comment
                    vec![], // dependencies
                );
                table.settings = settings.clone();

                vec![RenderedSql {
                    sql: crate::render::sql::render_create_table(&table),
                    safety: Safety::Safe,
                    tx: TxRequirement::Transactional,
                }]
            }
            TableOperation::Drop { schema, name } => vec![RenderedSql {
                sql: format!("DROP TABLE {}.{};", quote_ident(schema), quote_ident(name)),
                safety: Safety::Destructive,
                tx: TxRequirement::Transactional,
            }],
            TableOperation::Alter {
                schema,
                name,
                actions,
            } => actions
                .iter()
                .map(|action| render_column_action(action, schema, name))
                .collect(),
        }
    }

    fn db_object_id(&self) -> DbObjectId {
        match self {
            TableOperation::Create { schema, name, .. }
            | TableOperation::Drop { schema, name }
            | TableOperation::Alter { schema, name, .. } => DbObjectId::Table {
                schema: schema.clone(),
                name: name.clone(),
            },
        }
    }
}

fn render_column_action(action: &ColumnAction, schema: &str, table: &str) -> RenderedSql {
    match action {
        ColumnAction::Add { column } => {
            let default_clause = match &column.default {
                Some(default) => format!(" DEFAULT {}", default),
                None => String::new(),
            };

            let not_null_clause = if column.not_null { " NOT NULL" } else { "" };

            let generated_clause = match &column.generated {
                Some(generated) => format!(" {}", generated.as_sql()),
                None => String::new(),
            };

            let identity = match &column.identity {
                Some(identity) => format!(" {}", identity_clause(identity)),
                None => String::new(),
            };

            RenderedSql {
                sql: format!(
                    "ALTER TABLE {}.{} ADD COLUMN {} {}{}{}{}{}{};",
                    quote_ident(schema),
                    quote_ident(table),
                    quote_ident(&column.name),
                    column.data_type,
                    collate_clause(column.collation.as_ref()),
                    generated_clause,
                    identity,
                    default_clause,
                    not_null_clause
                ),
                safety: Safety::Safe,
                tx: TxRequirement::Transactional,
            }
        }
        ColumnAction::Drop { name } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} DROP COLUMN IF EXISTS {};",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name)
            ),
            safety: Safety::Destructive,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::SetNotNull { name } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ALTER COLUMN {} SET NOT NULL;",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name)
            ),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::DropNotNull { name } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ALTER COLUMN {} DROP NOT NULL;",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name)
            ),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::SetDefault { name, default } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ALTER COLUMN {} SET DEFAULT {};",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name),
                default
            ),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::DropDefault { name } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ALTER COLUMN {} DROP DEFAULT;",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name)
            ),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::DropGenerated { name } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ALTER COLUMN {} DROP EXPRESSION;",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name)
            ),
            safety: Safety::Destructive,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::AddIdentity { name, identity } => RenderedSql::new(format!(
            "ALTER TABLE {}.{} ALTER COLUMN {} ADD {};",
            quote_ident(schema),
            quote_ident(table),
            quote_ident(name),
            identity_clause(identity)
        )),
        ColumnAction::SetIdentityOptions { name, old, new } => RenderedSql::new(format!(
            "ALTER TABLE {}.{} ALTER COLUMN {} {};",
            quote_ident(schema),
            quote_ident(table),
            quote_ident(name),
            set_identity_options(old, new)
        )),
        ColumnAction::SetIdentityKind { name, kind } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ALTER COLUMN {} SET GENERATED {};",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name),
                kind.as_sql()
            ),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        },
        // Dropping identity discards the internal sequence (and its current
        // value), so surface it as destructive for review.
        ColumnAction::DropIdentity { name } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ALTER COLUMN {} DROP IDENTITY;",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name)
            ),
            safety: Safety::Destructive,
            tx: TxRequirement::Transactional,
        },
        // Omitting COLLATE deliberately resets the column to its type's
        // default collation — PostgreSQL recomputes collation from the TYPE
        // clause on every ALTER TYPE.
        ColumnAction::AlterType {
            name,
            new_type,
            new_collation,
        } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ALTER COLUMN {} TYPE {}{};",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(name),
                new_type,
                collate_clause(new_collation.as_ref())
            ),
            safety: Safety::Destructive,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::AddPrimaryKey { constraint } => RenderedSql::new(format!(
            "ALTER TABLE {}.{} ADD CONSTRAINT {} PRIMARY KEY {};",
            quote_ident(schema),
            quote_ident(table),
            quote_ident(&constraint.name),
            render_key(&constraint.key)
        )),
        ColumnAction::DropPrimaryKey { constraint } => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} DROP CONSTRAINT {};",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(&constraint.name)
            ),
            safety: Safety::Destructive,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::SetUnlogged(unlogged) => RenderedSql::new(format!(
            "ALTER TABLE {}.{} SET {};",
            quote_ident(schema),
            quote_ident(table),
            if *unlogged { "UNLOGGED" } else { "LOGGED" }
        )),
        ColumnAction::SetStorageParameters(parameters) => RenderedSql::new(format!(
            "ALTER TABLE {}.{} SET ({});",
            quote_ident(schema),
            quote_ident(table),
            render_storage_parameters(parameters)
        )),
        ColumnAction::ResetStorageParameters(names) => RenderedSql::new(format!(
            "ALTER TABLE {}.{} RESET ({});",
            quote_ident(schema),
            quote_ident(table),
            names.join(", ")
        )),
        ColumnAction::EnableRls => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} ENABLE ROW LEVEL SECURITY;",
                quote_ident(schema),
                quote_ident(table)
            ),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::DisableRls => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} DISABLE ROW LEVEL SECURITY;",
                quote_ident(schema),
                quote_ident(table)
            ),
            // Disabling RLS is destructive because it removes security restrictions,
            // potentially exposing data that was previously protected by policies
            safety: Safety::Destructive,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::ForceRls => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} FORCE ROW LEVEL SECURITY;",
                quote_ident(schema),
                quote_ident(table)
            ),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        },
        ColumnAction::NoForceRls => RenderedSql {
            sql: format!(
                "ALTER TABLE {}.{} NO FORCE ROW LEVEL SECURITY;",
                quote_ident(schema),
                quote_ident(table)
            ),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::constraint::Key;
    use crate::catalog::table::{Column, PrimaryKey};

    fn create_simple_column() -> Column {
        Column {
            name: "email".to_string(),
            data_type: "text".to_string(),
            default: None,
            not_null: true,
            generated: None,
            identity: None,
            collation: None,
            comment: None,
            depends_on: vec![],
            expression_depends_on: vec![],
        }
    }

    #[test]
    fn test_render_create_table() {
        let columns = vec![
            Column {
                name: "id".to_string(),
                data_type: "integer".to_string(),
                default: None,
                not_null: true,
                generated: None,
                identity: None,
                collation: None,
                comment: None,
                depends_on: vec![],
                expression_depends_on: vec![],
            },
            create_simple_column(),
        ];

        let op = TableOperation::Create {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns,
            settings: Default::default(),
            primary_key: Some(PrimaryKey {
                name: "users_pkey".to_string(),
                key: Key {
                    columns: vec!["id".to_string()],
                    ..Default::default()
                },
                comment: None,
            }),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert!(rendered[0].sql.contains("CREATE TABLE"));
        assert!(rendered[0].sql.contains("\"public\".\"users\""));
        assert!(rendered[0].sql.contains("PRIMARY KEY"));
        assert_eq!(rendered[0].safety, Safety::Safe);
    }

    #[test]
    fn test_render_drop_table() {
        let op = TableOperation::Drop {
            schema: "public".to_string(),
            name: "old_table".to_string(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(rendered[0].sql, "DROP TABLE \"public\".\"old_table\";");
        assert_eq!(rendered[0].safety, Safety::Destructive);
    }

    #[test]
    fn test_render_alter_add_column() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::Add {
                column: create_simple_column(),
            }],
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert!(rendered[0].sql.contains("ADD COLUMN"));
        assert!(rendered[0].sql.contains("\"email\""));
        assert!(rendered[0].sql.contains("NOT NULL"));
    }

    #[test]
    fn test_render_alter_add_column_with_default() {
        let column = Column {
            name: "status".to_string(),
            data_type: "text".to_string(),
            default: Some("'active'".to_string()),
            not_null: false,
            generated: None,
            identity: None,
            collation: None,
            comment: None,
            depends_on: vec![],
            expression_depends_on: vec![],
        };
        let op = TableOperation::Alter {
            schema: "app".to_string(),
            name: "items".to_string(),
            actions: vec![ColumnAction::Add { column }],
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("DEFAULT 'active'"));
    }

    #[test]
    fn test_render_alter_drop_column() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::Drop {
                name: "old_col".to_string(),
            }],
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("DROP COLUMN IF EXISTS"));
        assert_eq!(rendered[0].safety, Safety::Destructive);
    }

    #[test]
    fn test_render_alter_set_not_null() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::SetNotNull {
                name: "email".to_string(),
            }],
        };
        let rendered = op.to_sql();
        assert_eq!(
            rendered[0].sql,
            "ALTER TABLE \"public\".\"users\" ALTER COLUMN \"email\" SET NOT NULL;"
        );
    }

    #[test]
    fn test_render_alter_drop_not_null() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::DropNotNull {
                name: "optional_field".to_string(),
            }],
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("DROP NOT NULL"));
    }

    #[test]
    fn test_render_alter_set_default() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::SetDefault {
                name: "created_at".to_string(),
                default: "NOW()".to_string(),
            }],
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("SET DEFAULT NOW()"));
    }

    #[test]
    fn test_render_alter_drop_default() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::DropDefault {
                name: "status".to_string(),
            }],
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("DROP DEFAULT"));
    }

    #[test]
    fn test_render_alter_type() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::AlterType {
                name: "count".to_string(),
                new_type: "bigint".to_string(),
                new_collation: None,
            }],
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("TYPE bigint"));
        assert_eq!(rendered[0].safety, Safety::Destructive);
    }

    #[test]
    fn test_render_add_primary_key() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::AddPrimaryKey {
                constraint: PrimaryKey {
                    name: "users_pkey".to_string(),
                    key: Key {
                        columns: vec!["id".to_string()],
                        ..Default::default()
                    },
                    comment: None,
                },
            }],
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("ADD CONSTRAINT"));
        assert!(rendered[0].sql.contains("PRIMARY KEY"));
    }

    #[test]
    fn test_render_drop_primary_key() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![ColumnAction::DropPrimaryKey {
                constraint: PrimaryKey {
                    name: "users_pkey".to_string(),
                    key: Key {
                        columns: vec!["id".to_string()],
                        ..Default::default()
                    },
                    comment: None,
                },
            }],
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("DROP CONSTRAINT"));
        assert_eq!(rendered[0].safety, Safety::Destructive);
    }

    #[test]
    fn test_render_multiple_alter_actions() {
        let op = TableOperation::Alter {
            schema: "public".to_string(),
            name: "users".to_string(),
            actions: vec![
                ColumnAction::Add {
                    column: create_simple_column(),
                },
                ColumnAction::SetNotNull {
                    name: "name".to_string(),
                },
            ],
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 2);
        assert!(rendered[0].sql.contains("ADD COLUMN"));
        assert!(rendered[1].sql.contains("SET NOT NULL"));
    }

    #[test]
    fn test_has_destructive_sql() {
        let create = TableOperation::Create {
            schema: "s".to_string(),
            name: "t".to_string(),
            columns: vec![],
            settings: Default::default(),
            primary_key: None,
        };
        let drop = TableOperation::Drop {
            schema: "s".to_string(),
            name: "t".to_string(),
        };
        let alter = TableOperation::Alter {
            schema: "s".to_string(),
            name: "t".to_string(),
            actions: vec![],
        };

        // DROP TABLE loses row data, so it's destructive
        assert!(
            !create
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
        assert!(
            drop.to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
        // ALTER with no actions is safe (but ALTER with DROP COLUMN would be destructive)
        assert!(
            !alter
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
    }

    #[test]
    fn test_db_object_id() {
        let op = TableOperation::Create {
            schema: "app".to_string(),
            name: "mytable".to_string(),
            columns: vec![],
            settings: Default::default(),
            primary_key: None,
        };
        assert_eq!(
            op.db_object_id(),
            DbObjectId::Table {
                schema: "app".to_string(),
                name: "mytable".to_string()
            }
        );
    }
}
