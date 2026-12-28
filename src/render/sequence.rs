//! SQL rendering for sequence operations

use crate::catalog::id::DbObjectId;
use crate::catalog::sequence::SequenceSettings;
use crate::catalog::table::Identity;
use crate::diff::operations::SequenceOperation;
use crate::render::{RenderedSql, Safety, SqlRenderer, TxRequirement, quote_ident};

/// Every setting but the type, as `CREATE SEQUENCE`, `ALTER SEQUENCE` and an
/// identity column take it.
fn options(settings: &SequenceSettings) -> [String; 6] {
    let SequenceSettings {
        data_type: _,
        start_value,
        min_value,
        max_value,
        increment,
        cache,
        cycle,
    } = settings;
    [
        format!("START {start_value}"),
        format!("MINVALUE {min_value}"),
        format!("MAXVALUE {max_value}"),
        format!("INCREMENT {increment}"),
        format!("CACHE {cache}"),
        if *cycle { "CYCLE" } else { "NO CYCLE" }.to_string(),
    ]
}

/// The options that still differ once the sequence has its new type.
fn changed_options(old: &SequenceSettings, new: &SequenceSettings) -> Vec<String> {
    options(&old.retyped(&new.data_type))
        .into_iter()
        .zip(options(new))
        .filter(|(before, after)| before != after)
        .map(|(_, after)| after)
        .collect()
}

/// `GENERATED ... AS IDENTITY`, with the options PostgreSQL wouldn't choose.
pub fn identity_clause(identity: &Identity) -> String {
    let Identity { kind, sequence } = identity;
    let options = changed_options(&sequence.unstated(), sequence);
    let options = if options.is_empty() {
        String::new()
    } else {
        format!(" ({})", options.join(" "))
    };
    format!("GENERATED {} AS IDENTITY{options}", kind.as_sql())
}

/// What `ALTER COLUMN` takes to change the options of an identity column.
pub fn set_identity_options(old: &SequenceSettings, new: &SequenceSettings) -> String {
    let options: Vec<String> = changed_options(old, new)
        .iter()
        .map(|option| format!("SET {option}"))
        .collect();
    options.join(" ")
}

impl SqlRenderer for SequenceOperation {
    fn to_sql(&self) -> Vec<RenderedSql> {
        match self {
            SequenceOperation::Create {
                schema,
                name,
                settings,
            } => vec![RenderedSql::new(format!(
                "CREATE SEQUENCE {}.{} AS {} {};",
                quote_ident(schema),
                quote_ident(name),
                settings.data_type,
                options(settings).join(" ")
            ))],
            SequenceOperation::Alter {
                schema,
                name,
                old,
                new,
            } => {
                let mut clauses = changed_options(old, new);
                if old.data_type != new.data_type {
                    clauses.insert(0, format!("AS {}", new.data_type));
                }
                vec![RenderedSql::new(format!(
                    "ALTER SEQUENCE {}.{} {};",
                    quote_ident(schema),
                    quote_ident(name),
                    clauses.join(" ")
                ))]
            }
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
    use crate::catalog::table::IdentityKind;

    #[test]
    fn test_identity_clause_states_what_postgresql_would_not_choose() {
        let clause = |start_value, min_value, max_value, increment| {
            identity_clause(&Identity {
                kind: IdentityKind::Always,
                sequence: SequenceSettings {
                    data_type: "integer".to_string(),
                    start_value,
                    min_value,
                    max_value,
                    increment,
                    cache: 1,
                    cycle: false,
                },
            })
        };
        let (min, max) = (i32::MIN.into(), i32::MAX.into());
        assert_eq!(clause(1, 1, max, 1), "GENERATED ALWAYS AS IDENTITY");
        assert_eq!(
            clause(-5, -5, max, 1),
            "GENERATED ALWAYS AS IDENTITY (MINVALUE -5)"
        );
        assert_eq!(
            clause(1, -5, max, 1),
            "GENERATED ALWAYS AS IDENTITY (START 1 MINVALUE -5)"
        );
        assert_eq!(
            clause(-1, min, -1, -1),
            "GENERATED ALWAYS AS IDENTITY (INCREMENT -1)"
        );
    }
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
