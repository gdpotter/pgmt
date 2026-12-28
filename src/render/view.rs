//! SQL rendering for view operations

use crate::catalog::id::DbObjectId;
use crate::catalog::view::ViewOptions;
use crate::diff::operations::{ViewOperation, ViewOption};
use crate::render::{RenderedSql, Safety, SqlRenderer, TxRequirement, quote_ident};

fn with_clause(options: &ViewOptions) -> String {
    let set: Vec<String> = ViewOption::all(options)
        .iter()
        .filter_map(|option| Some(format!("{} = {}", option.name(), option.value()?)))
        .collect();
    if set.is_empty() {
        String::new()
    } else {
        format!(" WITH ({})", set.join(", "))
    }
}

impl SqlRenderer for ViewOperation {
    fn to_sql(&self) -> Vec<RenderedSql> {
        match self {
            ViewOperation::Create {
                schema,
                name,
                definition,
                options,
            } => {
                vec![RenderedSql {
                    sql: format!(
                        "CREATE VIEW {}.{}{} AS\n{};",
                        quote_ident(schema),
                        quote_ident(name),
                        with_clause(options),
                        definition.trim_end_matches(';'),
                    ),
                    safety: Safety::Safe,
                    tx: TxRequirement::Transactional,
                }]
            }
            ViewOperation::Drop { schema, name } => vec![RenderedSql {
                sql: format!("DROP VIEW {}.{};", quote_ident(schema), quote_ident(name)),
                safety: Safety::Safe,
                tx: TxRequirement::Transactional,
            }],
            ViewOperation::Replace {
                schema,
                name,
                definition,
                options,
            } => {
                vec![RenderedSql {
                    sql: format!(
                        "CREATE OR REPLACE VIEW {}.{}{} AS\n{};",
                        quote_ident(schema),
                        quote_ident(name),
                        with_clause(options),
                        definition.trim_end_matches(';'),
                    ),
                    safety: Safety::Safe,
                    tx: TxRequirement::Transactional,
                }]
            }
            ViewOperation::SetOption {
                schema,
                name,
                option,
            } => {
                let change = match option.value() {
                    Some(value) => format!("SET ({} = {value})", option.name()),
                    None => format!("RESET ({})", option.name()),
                };
                let sql = format!(
                    "ALTER VIEW {}.{} {change};",
                    quote_ident(schema),
                    quote_ident(name)
                );
                vec![RenderedSql {
                    sql,
                    safety: Safety::Safe,
                    tx: TxRequirement::Transactional,
                }]
            }
        }
    }

    fn db_object_id(&self) -> DbObjectId {
        match self {
            ViewOperation::Create { schema, name, .. }
            | ViewOperation::Drop { schema, name }
            | ViewOperation::Replace { schema, name, .. }
            | ViewOperation::SetOption { schema, name, .. } => DbObjectId::View {
                schema: schema.clone(),
                name: name.clone(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_render_create_view() {
        let op = ViewOperation::Create {
            schema: "public".to_string(),
            name: "active_users".to_string(),
            definition: "SELECT * FROM users WHERE active = true".to_string(),
            options: ViewOptions::default(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(
            rendered[0].sql,
            "CREATE VIEW \"public\".\"active_users\" AS\nSELECT * FROM users WHERE active = true;"
        );
        assert_eq!(rendered[0].safety, Safety::Safe);
    }

    #[test]
    fn test_render_create_view_strips_trailing_semicolon() {
        let op = ViewOperation::Create {
            schema: "app".to_string(),
            name: "v".to_string(),
            definition: "SELECT 1;".to_string(),
            options: ViewOptions::default(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered[0].sql, "CREATE VIEW \"app\".\"v\" AS\nSELECT 1;");
    }

    #[test]
    fn test_render_drop_view() {
        let op = ViewOperation::Drop {
            schema: "public".to_string(),
            name: "old_view".to_string(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(rendered[0].sql, "DROP VIEW \"public\".\"old_view\";");
        assert_eq!(rendered[0].safety, Safety::Safe);
    }

    #[test]
    fn test_render_replace_view() {
        let op = ViewOperation::Replace {
            schema: "public".to_string(),
            name: "user_summary".to_string(),
            definition: "SELECT id, name FROM users".to_string(),
            options: ViewOptions::default(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(
            rendered[0].sql,
            "CREATE OR REPLACE VIEW \"public\".\"user_summary\" AS\nSELECT id, name FROM users;"
        );
        assert_eq!(rendered[0].safety, Safety::Safe);
    }

    #[test]
    fn test_render_replace_view_with_security_options() {
        let op = ViewOperation::Replace {
            schema: "public".to_string(),
            name: "user_summary".to_string(),
            definition: "SELECT id, name FROM users".to_string(),
            options: ViewOptions {
                security_invoker: true,
                security_barrier: true,
                check_option: None,
            },
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(
            rendered[0].sql,
            "CREATE OR REPLACE VIEW \"public\".\"user_summary\" WITH (security_invoker = true, security_barrier = true) AS\nSELECT id, name FROM users;"
        );
    }

    #[test]
    fn test_has_destructive_sql() {
        let create = ViewOperation::Create {
            schema: "s".to_string(),
            name: "v".to_string(),
            definition: "SELECT 1".to_string(),
            options: ViewOptions::default(),
        };
        let drop = ViewOperation::Drop {
            schema: "s".to_string(),
            name: "v".to_string(),
        };
        let replace = ViewOperation::Replace {
            schema: "s".to_string(),
            name: "v".to_string(),
            definition: "SELECT 2".to_string(),
            options: ViewOptions::default(),
        };

        // Views can be recreated from schema, so DROP VIEW is not destructive
        assert!(
            !create
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
        assert!(
            !drop
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
        assert!(
            !replace
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
    }

    #[test]
    fn test_db_object_id() {
        let op = ViewOperation::Create {
            schema: "app".to_string(),
            name: "myview".to_string(),
            definition: "SELECT 1".to_string(),
            options: ViewOptions::default(),
        };
        assert_eq!(
            op.db_object_id(),
            DbObjectId::View {
                schema: "app".to_string(),
                name: "myview".to_string()
            }
        );
    }
}
