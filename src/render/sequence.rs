//! SQL rendering for sequence operations

use crate::catalog::id::DbObjectId;
use crate::catalog::sequence::SequenceSettings;
use crate::diff::operations::SequenceOperation;
use crate::render::{RenderedSql, Safety, SqlRenderer, TxRequirement, quote_ident};

/// Every setting, as `CREATE SEQUENCE` and `ALTER SEQUENCE` take it.
fn clauses(settings: &SequenceSettings) -> [String; 7] {
    let SequenceSettings {
        data_type,
        start_value,
        min_value,
        max_value,
        increment,
        cache,
        cycle,
    } = settings;
    [
        format!("AS {data_type}"),
        format!("START {start_value}"),
        format!("MINVALUE {min_value}"),
        format!("MAXVALUE {max_value}"),
        format!("INCREMENT {increment}"),
        format!("CACHE {cache}"),
        if *cycle { "CYCLE" } else { "NO CYCLE" }.to_string(),
    ]
}

/// The settings to state in an `ALTER SEQUENCE`.
fn changed_clauses(old: &SequenceSettings, new: &SequenceSettings) -> Vec<String> {
    // A new type makes PostgreSQL move a bound that was the old type's limit, so
    // one that stays the same has to be stated too.
    let retyped = old.data_type != new.data_type;
    clauses(old)
        .into_iter()
        .zip(clauses(new))
        .filter(|(before, after)| retyped || before != after)
        .map(|(_, after)| after)
        .collect()
}

impl SqlRenderer for SequenceOperation {
    fn to_sql(&self) -> Vec<RenderedSql> {
        match self {
            SequenceOperation::Create {
                schema,
                name,
                settings,
            } => vec![RenderedSql::new(format!(
                "CREATE SEQUENCE {}.{} {};",
                quote_ident(schema),
                quote_ident(name),
                clauses(settings).join(" ")
            ))],
            SequenceOperation::Alter {
                schema,
                name,
                old,
                new,
            } => vec![RenderedSql::new(format!(
                "ALTER SEQUENCE {}.{} {};",
                quote_ident(schema),
                quote_ident(name),
                changed_clauses(old, new).join(" ")
            ))],
            SequenceOperation::Drop { schema, name } => vec![RenderedSql {
                sql: format!(
                    "DROP SEQUENCE {}.{};",
                    quote_ident(schema),
                    quote_ident(name)
                ),
                safety: Safety::Destructive,
                tx: TxRequirement::Transactional,
            }],
            SequenceOperation::AlterOwnership {
                schema,
                name,
                owned_by,
            } => {
                let owner = owned_by.as_ref().and_then(|target| {
                    let (schema, table) = target.schema_and_name();
                    let parts = [&schema, &table, target.column_name()?];
                    Some(parts.map(quote_ident).join("."))
                });
                vec![RenderedSql {
                    sql: format!(
                        "ALTER SEQUENCE {}.{} OWNED BY {};",
                        quote_ident(schema),
                        quote_ident(name),
                        owner.as_deref().unwrap_or("NONE")
                    ),
                    safety: Safety::Safe,
                    tx: TxRequirement::Transactional,
                }]
            }
        }
    }

    fn db_object_id(&self) -> DbObjectId {
        match self {
            SequenceOperation::Create { schema, name, .. }
            | SequenceOperation::Drop { schema, name }
            | SequenceOperation::Alter { schema, name, .. }
            | SequenceOperation::AlterOwnership { schema, name, .. } => DbObjectId::Sequence {
                schema: schema.clone(),
                name: name.clone(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::target::AttrTarget;

    #[test]
    fn test_render_create_sequence() {
        let op = SequenceOperation::Create {
            schema: "public".to_string(),
            name: "user_id_seq".to_string(),
            settings: SequenceSettings {
                data_type: "bigint".to_string(),
                start_value: 1,
                min_value: 1,
                max_value: 9223372036854775807,
                increment: 1,
                cache: 1,
                cycle: false,
            },
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(
            rendered[0].sql,
            "CREATE SEQUENCE \"public\".\"user_id_seq\" AS bigint START 1 MINVALUE 1 MAXVALUE 9223372036854775807 INCREMENT 1 CACHE 1 NO CYCLE;"
        );
        assert_eq!(rendered[0].safety, Safety::Safe);
    }

    #[test]
    fn test_render_create_sequence_with_cycle() {
        let op = SequenceOperation::Create {
            schema: "app".to_string(),
            name: "counter_seq".to_string(),
            settings: SequenceSettings {
                data_type: "integer".to_string(),
                start_value: 100,
                min_value: 1,
                max_value: 1000,
                increment: 10,
                cache: 1,
                cycle: true,
            },
        };
        let rendered = op.to_sql();
        assert!(rendered[0].sql.ends_with(" CYCLE;"));
    }

    #[test]
    fn test_render_drop_sequence() {
        let op = SequenceOperation::Drop {
            schema: "public".to_string(),
            name: "old_seq".to_string(),
        };
        let rendered = op.to_sql();
        assert_eq!(rendered.len(), 1);
        assert_eq!(rendered[0].sql, "DROP SEQUENCE \"public\".\"old_seq\";");
        assert_eq!(rendered[0].safety, Safety::Destructive);
    }

    #[test]
    fn test_render_alter_ownership_none() {
        let op = SequenceOperation::AlterOwnership {
            schema: "public".to_string(),
            name: "orphan_seq".to_string(),
            owned_by: None,
        };
        let rendered = op.to_sql();
        assert_eq!(
            rendered[0].sql,
            "ALTER SEQUENCE \"public\".\"orphan_seq\" OWNED BY NONE;"
        );
    }

    #[test]
    fn test_render_alter_ownership_table_column() {
        let op = SequenceOperation::AlterOwnership {
            schema: "public".to_string(),
            name: "users_id_seq".to_string(),
            owned_by: Some(AttrTarget::column(
                DbObjectId::Table {
                    schema: "public".to_string(),
                    name: "users".to_string(),
                },
                "id",
            )),
        };
        let rendered = op.to_sql();
        assert_eq!(
            rendered[0].sql,
            "ALTER SEQUENCE \"public\".\"users_id_seq\" OWNED BY \"public\".\"users\".\"id\";"
        );
        assert_eq!(rendered[0].safety, Safety::Safe);
    }

    #[test]
    fn test_has_destructive_sql() {
        let create = SequenceOperation::Create {
            schema: "s".to_string(),
            name: "seq".to_string(),
            settings: SequenceSettings {
                data_type: "integer".to_string(),
                start_value: 1,
                min_value: 1,
                max_value: 2147483647,
                increment: 1,
                cache: 1,
                cycle: false,
            },
        };
        let drop = SequenceOperation::Drop {
            schema: "s".to_string(),
            name: "seq".to_string(),
        };
        let alter = SequenceOperation::AlterOwnership {
            schema: "s".to_string(),
            name: "seq".to_string(),
            owned_by: None,
        };

        // DROP SEQUENCE loses the current sequence value, so it's destructive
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
        assert!(
            !alter
                .to_sql()
                .iter()
                .any(|s| s.safety == Safety::Destructive)
        );
    }

    #[test]
    fn test_db_object_id() {
        let op = SequenceOperation::Create {
            schema: "app".to_string(),
            name: "myseq".to_string(),
            settings: SequenceSettings {
                data_type: "bigint".to_string(),
                start_value: 1,
                min_value: 1,
                max_value: 9223372036854775807,
                increment: 1,
                cache: 1,
                cycle: false,
            },
        };
        assert_eq!(
            op.db_object_id(),
            DbObjectId::Sequence {
                schema: "app".to_string(),
                name: "myseq".to_string()
            }
        );
    }
}
