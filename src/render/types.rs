//! SQL rendering for type operations

use crate::catalog::id::DbObjectId;
use crate::diff::operations::{TypeOperation, ValuePosition};
use crate::render::{RenderedSql, Safety, SqlRenderer, TxRequirement, escape_string, quote_ident};

impl SqlRenderer for TypeOperation {
    fn to_sql(&self) -> Vec<RenderedSql> {
        match self {
            TypeOperation::Create {
                schema,
                name,
                kind,
                definition,
            } => vec![RenderedSql {
                sql: match kind.as_str() {
                    "ENUM" => format!(
                        "CREATE TYPE {}.{} AS ENUM {};",
                        quote_ident(schema),
                        quote_ident(name),
                        definition
                    ),
                    "COMPOSITE" => format!(
                        "CREATE TYPE {}.{} AS {};",
                        quote_ident(schema),
                        quote_ident(name),
                        definition
                    ),
                    "RANGE" => format!(
                        "CREATE TYPE {}.{} AS RANGE {};",
                        quote_ident(schema),
                        quote_ident(name),
                        definition
                    ),
                    _ => format!(
                        "CREATE TYPE {}.{} AS {} {};",
                        quote_ident(schema),
                        quote_ident(name),
                        kind,
                        definition
                    ),
                },
                safety: Safety::Safe,
                tx: TxRequirement::Transactional,
            }],
            TypeOperation::Drop { schema, name } => vec![RenderedSql {
                sql: format!("DROP TYPE {}.{};", quote_ident(schema), quote_ident(name)),
                safety: Safety::Safe,
                tx: TxRequirement::Transactional,
            }],
            TypeOperation::AddValue {
                schema,
                name,
                value,
                position,
            } => vec![RenderedSql {
                sql: format!(
                    "ALTER TYPE {}.{} ADD VALUE {}{};",
                    quote_ident(schema),
                    quote_ident(name),
                    escape_string(value),
                    match position {
                        Some(ValuePosition::Before(label)) =>
                            format!(" BEFORE {}", escape_string(label)),
                        Some(ValuePosition::After(label)) =>
                            format!(" AFTER {}", escape_string(label)),
                        None => String::new(),
                    }
                ),
                safety: Safety::Safe,
                tx: TxRequirement::CommitBeforeDependents,
            }],
            TypeOperation::AddAttribute {
                schema,
                name,
                attribute,
                definition,
            } => vec![RenderedSql {
                sql: format!(
                    "ALTER TYPE {}.{} ADD ATTRIBUTE {} {definition};",
                    quote_ident(schema),
                    quote_ident(name),
                    quote_ident(attribute),
                ),
                safety: Safety::Safe,
                tx: TxRequirement::Transactional,
            }],
            TypeOperation::DropAttribute {
                schema,
                name,
                attribute,
            } => vec![RenderedSql {
                sql: format!(
                    "ALTER TYPE {}.{} DROP ATTRIBUTE {};",
                    quote_ident(schema),
                    quote_ident(name),
                    quote_ident(attribute),
                ),
                // Columns of the type lose what they hold for it.
                safety: Safety::Destructive,
                tx: TxRequirement::Transactional,
            }],
        }
    }

    fn db_object_id(&self) -> DbObjectId {
        match self {
            TypeOperation::Create { schema, name, .. }
            | TypeOperation::Drop { schema, name }
            | TypeOperation::AddValue { schema, name, .. }
            | TypeOperation::AddAttribute { schema, name, .. }
            | TypeOperation::DropAttribute { schema, name, .. } => DbObjectId::Type {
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
    fn test_render_create_enum_type() {
        let op = TypeOperation::Create {
            schema: "public".to_string(),
            name: "status".to_string(),
            kind: "ENUM".to_string(),
            definition: "('pending', 'active', 'completed')".to_string(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(
            rendered[0].sql,
            "CREATE TYPE \"public\".\"status\" AS ENUM ('pending', 'active', 'completed');"
        );
        assert_eq!(rendered[0].safety, Safety::Safe);
    }

    #[test]
    fn test_render_create_composite_type() {
        let op = TypeOperation::Create {
            schema: "public".to_string(),
            name: "address".to_string(),
            kind: "COMPOSITE".to_string(),
            definition: "(street TEXT, city TEXT, zip VARCHAR(10))".to_string(),
        };
        let rendered = op.to_sql();
        assert_eq!(
            rendered[0].sql,
            "CREATE TYPE \"public\".\"address\" AS (street TEXT, city TEXT, zip VARCHAR(10));"
        );
    }

    #[test]
    fn test_render_create_range_type() {
        let op = TypeOperation::Create {
            schema: "public".to_string(),
            name: "floatrange".to_string(),
            kind: "RANGE".to_string(),
            definition: "(SUBTYPE = float8)".to_string(),
        };
        let rendered = op.to_sql();
        assert_eq!(
            rendered[0].sql,
            "CREATE TYPE \"public\".\"floatrange\" AS RANGE (SUBTYPE = float8);"
        );
    }

    #[test]
    fn test_render_drop_type() {
        let op = TypeOperation::Drop {
            schema: "public".to_string(),
            name: "old_type".to_string(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(rendered[0].sql, "DROP TYPE \"public\".\"old_type\";");
        assert_eq!(rendered[0].safety, Safety::Safe);
    }

    #[test]
    fn test_render_add_value() {
        let op = TypeOperation::AddValue {
            schema: "public".to_string(),
            name: "status".to_string(),
            value: "archived".to_string(),
            position: None,
        };
        let rendered = op.to_sql();
        assert_eq!(
            rendered[0].sql,
            "ALTER TYPE \"public\".\"status\" ADD VALUE 'archived';"
        );
        assert_eq!(rendered[0].safety, Safety::Safe);
        assert_eq!(rendered[0].tx, TxRequirement::CommitBeforeDependents);
    }

    #[test]
    fn test_render_add_value_after_escapes_labels() {
        let op = TypeOperation::AddValue {
            schema: "public".to_string(),
            name: "status".to_string(),
            value: "won't fix".to_string(),
            position: Some(ValuePosition::After("can't repro".to_string())),
        };
        let rendered = op.to_sql();
        assert_eq!(
            rendered[0].sql,
            "ALTER TYPE \"public\".\"status\" ADD VALUE 'won''t fix' AFTER 'can''t repro';"
        );
    }

    #[test]
    fn test_has_destructive_sql() {
        let create = TypeOperation::Create {
            schema: "s".to_string(),
            name: "t".to_string(),
            kind: "ENUM".to_string(),
            definition: "('a')".to_string(),
        };
        let drop = TypeOperation::Drop {
            schema: "s".to_string(),
            name: "t".to_string(),
        };
        let alter = TypeOperation::AddValue {
            schema: "s".to_string(),
            name: "t".to_string(),
            value: "b".to_string(),
            position: None,
        };

        // Types can be recreated from schema, so DROP TYPE is not destructive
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
            !alter
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
    }

    #[test]
    fn test_db_object_id() {
        let op = TypeOperation::Create {
            schema: "app".to_string(),
            name: "mytype".to_string(),
            kind: "ENUM".to_string(),
            definition: "('x')".to_string(),
        };
        assert_eq!(
            op.db_object_id(),
            DbObjectId::Type {
                schema: "app".to_string(),
                name: "mytype".to_string()
            }
        );
    }
}
