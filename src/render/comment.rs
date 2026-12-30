//! SQL rendering for comment operations

use crate::catalog::id::DbObjectId;
use crate::catalog::target::AttrTarget;
use crate::diff::operations::CommentOperation;
use crate::render::{
    RenderedSql, Safety, SqlRenderer, TxRequirement, escape_string, object_reference, quote_ident,
};

impl SqlRenderer for CommentOperation {
    fn to_sql(&self) -> Vec<RenderedSql> {
        let (target, text) = match self {
            CommentOperation::Set { target, comment } => (target, escape_string(comment)),
            CommentOperation::Drop { target } => (target, "NULL".to_string()),
        };
        vec![RenderedSql {
            sql: format!("COMMENT ON {} IS {text};", comment_target(target)),
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        }]
    }

    fn db_object_id(&self) -> DbObjectId {
        match self {
            CommentOperation::Set { target, .. } | CommentOperation::Drop { target } => {
                DbObjectId::Comment {
                    object_id: Box::new(target.db_object_id()),
                }
            }
        }
    }
}

/// What is commented on, such as `TABLE "s"."t"` or `COLUMN "s"."t"."col"`.
fn comment_target(target: &AttrTarget) -> String {
    let object = object_reference(&target.object);
    match target.column_name() {
        Some(column) => format!("COLUMN {object}.{}", quote_ident(column)),
        None => format!("{} {object}", target.object.kind().to_uppercase()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema_target(name: &str) -> AttrTarget {
        AttrTarget::object(DbObjectId::Schema {
            name: name.to_string(),
        })
    }

    #[test]
    fn test_render_set_comment() {
        let op = CommentOperation::Set {
            target: schema_target("app"),
            comment: "Application schema".to_string(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(
            rendered[0].sql,
            "COMMENT ON SCHEMA \"app\" IS 'Application schema';"
        );
    }

    #[test]
    fn test_render_set_comment_with_quotes() {
        let op = CommentOperation::Set {
            target: schema_target("test"),
            comment: "Schema for 'testing' purposes".to_string(),
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.contains("''testing''"));
    }

    #[test]
    fn test_render_drop_comment() {
        let op = CommentOperation::Drop {
            target: schema_target("old_schema"),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(rendered[0].sql, "COMMENT ON SCHEMA \"old_schema\" IS NULL;");
    }

    #[test]
    fn test_render_column_comment() {
        let op = CommentOperation::Set {
            target: AttrTarget::column(
                DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "users".to_string(),
                },
                "email",
            ),
            comment: "the email".to_string(),
        };
        assert_eq!(
            op.to_sql()[0].sql,
            "COMMENT ON COLUMN \"public\".\"users\".\"email\" IS 'the email';"
        );
    }

    #[test]
    fn test_render_constraint_comment_two_part() {
        let op = CommentOperation::Set {
            target: AttrTarget::object(DbObjectId::Constraint {
                schema: "public".to_string(),
                table: "orders".to_string(),
                name: "orders_pk".to_string(),
            }),
            comment: "pk".to_string(),
        };
        assert_eq!(
            op.to_sql()[0].sql,
            "COMMENT ON CONSTRAINT \"orders_pk\" ON \"public\".\"orders\" IS 'pk';"
        );
    }

    #[test]
    fn test_render_procedure_comment() {
        let op = CommentOperation::Set {
            target: AttrTarget::object(DbObjectId::Procedure {
                schema: "public".to_string(),
                name: "do_thing".to_string(),
                arguments: "integer".to_string(),
            }),
            comment: "runs".to_string(),
        };
        assert_eq!(
            op.to_sql()[0].sql,
            "COMMENT ON PROCEDURE \"public\".\"do_thing\"(integer) IS 'runs';"
        );
    }

    #[test]
    fn test_has_destructive_sql() {
        let set_op = CommentOperation::Set {
            target: schema_target("test"),
            comment: "Test".to_string(),
        };
        let drop_op = CommentOperation::Drop {
            target: schema_target("test"),
        };
        assert!(
            !set_op
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
        assert!(
            !drop_op
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
    }

    #[test]
    fn test_db_object_id() {
        let op = CommentOperation::Set {
            target: schema_target("myschema"),
            comment: "Test".to_string(),
        };
        assert_eq!(
            op.db_object_id(),
            DbObjectId::Comment {
                object_id: Box::new(DbObjectId::Schema {
                    name: "myschema".to_string()
                })
            }
        );
    }

    /// The statement for each kind of object that can have a comment.
    #[test]
    fn test_comment_on_each_kind() {
        let s = str::to_string;
        let in_schema = |build: fn(String, String) -> DbObjectId| build(s("a b"), s("n"));
        let cases = [
            (DbObjectId::Schema { name: s("a b") }, r#"SCHEMA "a b""#),
            (
                DbObjectId::Extension {
                    name: s("uuid-ossp"),
                },
                r#"EXTENSION "uuid-ossp""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Table { schema, name }),
                r#"TABLE "a b"."n""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::View { schema, name }),
                r#"VIEW "a b"."n""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::MaterializedView { schema, name }),
                r#"MATERIALIZED VIEW "a b"."n""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Type { schema, name }),
                r#"TYPE "a b"."n""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Domain { schema, name }),
                r#"DOMAIN "a b"."n""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Collation { schema, name }),
                r#"COLLATION "a b"."n""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Sequence { schema, name }),
                r#"SEQUENCE "a b"."n""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Index { schema, name }),
                r#"INDEX "a b"."n""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Function {
                    schema,
                    name,
                    arguments: "x integer".to_string(),
                }),
                r#"FUNCTION "a b"."n"(x integer)"#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Procedure {
                    schema,
                    name,
                    arguments: String::new(),
                }),
                r#"PROCEDURE "a b"."n"()"#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Aggregate {
                    schema,
                    name,
                    arguments: "integer".to_string(),
                }),
                r#"AGGREGATE "a b"."n"(integer)"#,
            ),
            (
                DbObjectId::Operator {
                    schema: s("a b"),
                    name: s("==="),
                    arguments: s("integer, integer"),
                },
                r#"OPERATOR "a b".=== (integer, integer)"#,
            ),
            (
                DbObjectId::Cast {
                    source: s("text"),
                    target: s("app.ty"),
                },
                "CAST (text AS app.ty)",
            ),
            (
                in_schema(|schema, name| DbObjectId::Constraint {
                    schema,
                    table: "t".to_string(),
                    name,
                }),
                r#"CONSTRAINT "n" ON "a b"."t""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Trigger {
                    schema,
                    table: "t".to_string(),
                    name,
                }),
                r#"TRIGGER "n" ON "a b"."t""#,
            ),
            (
                in_schema(|schema, name| DbObjectId::Policy {
                    schema,
                    table: "t".to_string(),
                    name,
                }),
                r#"POLICY "n" ON "a b"."t""#,
            ),
        ];
        for (object, expected) in cases {
            let op = CommentOperation::Drop {
                target: AttrTarget::object(object),
            };
            assert_eq!(
                op.to_sql()[0].sql,
                format!("COMMENT ON {expected} IS NULL;")
            );
        }
    }
}
