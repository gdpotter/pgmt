//! Shared SQL rendering for constraint statements
//!
//! This module provides consistent constraint rendering across both schema generation
//! and migration operations to ensure identical SQL output.

use super::index::render_index_column;
use crate::catalog::constraint::{
    Constraint, ConstraintType, Deferral, ExclusionElement, Key, Validity,
};
use crate::render::quote_ident;

fn names(columns: &[String]) -> String {
    let quoted: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
    quoted.join(", ")
}

/// The columns of a foreign key, the last of which can be a period.
fn foreign_key_columns(columns: &[String], period: bool) -> String {
    match columns.split_last() {
        Some((last, [])) if period => format!("PERIOD {}", quote_ident(last)),
        Some((last, rest)) if period => {
            format!("{}, PERIOD {}", names(rest), quote_ident(last))
        }
        _ => names(columns),
    }
}

fn deferral_clause(deferral: Deferral) -> &'static str {
    match deferral {
        Deferral::NotDeferrable => "",
        Deferral::InitiallyImmediate => " DEFERRABLE",
        Deferral::InitiallyDeferred => " DEFERRABLE INITIALLY DEFERRED",
    }
}

fn include_clause(columns: &str) -> String {
    if columns.is_empty() {
        String::new()
    } else {
        format!(" INCLUDE ({columns})")
    }
}

/// What follows `PRIMARY KEY` or `UNIQUE`.
fn render_key(key: &Key) -> String {
    let Key {
        columns,
        include,
        without_overlaps,
        deferral,
    } = key;
    format!(
        "({}{}){}{}",
        names(columns),
        if *without_overlaps {
            " WITHOUT OVERLAPS"
        } else {
            ""
        },
        include_clause(&names(include)),
        deferral_clause(*deferral)
    )
}

/// What follows `ADD CONSTRAINT` and the name, for every type of constraint.
fn definition(constraint: &ConstraintType) -> String {
    match constraint {
        ConstraintType::PrimaryKey { key } => format!("PRIMARY KEY {}", render_key(key)),
        ConstraintType::Unique {
            key,
            nulls_not_distinct,
        } => {
            let nulls = if *nulls_not_distinct {
                "NULLS NOT DISTINCT "
            } else {
                ""
            };
            format!("UNIQUE {nulls}{}", render_key(key))
        }
        ConstraintType::ForeignKey {
            columns,
            referenced_schema,
            referenced_table,
            referenced_columns,
            period,
            match_full,
            on_delete,
            on_delete_columns,
            on_update,
            deferral,
        } => {
            let mut sql = format!(
                "FOREIGN KEY ({}) REFERENCES {}.{} ({})",
                foreign_key_columns(columns, *period),
                quote_ident(referenced_schema),
                quote_ident(referenced_table),
                foreign_key_columns(referenced_columns, *period)
            );
            if *match_full {
                sql.push_str(" MATCH FULL");
            }
            if let Some(action) = on_delete {
                sql.push_str(&format!(" ON DELETE {action}"));
                if !on_delete_columns.is_empty() {
                    sql.push_str(&format!(" ({})", names(on_delete_columns)));
                }
            }
            if let Some(action) = on_update {
                sql.push_str(&format!(" ON UPDATE {action}"));
            }
            sql.push_str(deferral_clause(*deferral));
            sql
        }
        ConstraintType::Check {
            expression,
            no_inherit,
        } => format!(
            "CHECK ({expression}){}",
            if *no_inherit { " NO INHERIT" } else { "" }
        ),
        ConstraintType::Exclusion {
            elements,
            include,
            index_method,
            predicate,
            deferral,
        } => {
            let elements: Vec<String> = elements
                .iter()
                .map(|ExclusionElement { column, operator }| {
                    format!("{} WITH {operator}", render_index_column(column))
                })
                .collect();
            let mut sql = format!("EXCLUDE USING {index_method} ({})", elements.join(", "));
            sql.push_str(&include_clause(&include.join(", ")));
            if let Some(predicate) = predicate {
                sql.push_str(&format!(" WHERE ({predicate})"));
            }
            sql.push_str(deferral_clause(*deferral));
            sql
        }
    }
}

/// Render a complete ALTER TABLE ADD CONSTRAINT statement for the given constraint.
pub fn render_create_constraint(constraint: &Constraint) -> String {
    format!(
        "ALTER TABLE {}.{} ADD {};",
        quote_ident(&constraint.schema),
        quote_ident(&constraint.table_name),
        render_constraint(constraint)
    )
}

/// Render a constraint as `CREATE TABLE` and `ADD` take it.
pub fn render_constraint(constraint: &Constraint) -> String {
    format!(
        "CONSTRAINT {} {}{}",
        quote_ident(&constraint.name),
        definition(&constraint.constraint_type),
        match constraint.validity {
            Validity::Valid => "",
            Validity::NotValid => " NOT VALID",
            Validity::NotEnforced => " NOT ENFORCED",
        }
    )
}

/// Render a complete ALTER TABLE DROP CONSTRAINT statement for the given constraint.
pub fn render_drop_constraint(schema: &str, table: &str, constraint_name: &str) -> String {
    let table_name = format!("{}.{}", quote_ident(schema), quote_ident(table));
    format!(
        "ALTER TABLE {} DROP CONSTRAINT {};",
        table_name,
        quote_ident(constraint_name)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::index::IndexColumn;

    fn element(expression: &str, operator: &str) -> ExclusionElement {
        ExclusionElement {
            column: IndexColumn {
                expression: expression.to_string(),
                collation: None,
                opclass: None,
                ordering: None,
                nulls_ordering: None,
            },
            operator: operator.to_string(),
        }
    }

    use crate::catalog::constraint::ConstraintType;

    #[test]
    fn test_render_unique_constraint() {
        let constraint = Constraint {
            schema: "public".to_string(),
            table_name: "users".to_string(),
            name: "users_email_unique".to_string(),
            constraint_type: ConstraintType::Unique {
                key: Key {
                    columns: vec!["email".to_string()],
                    ..Default::default()
                },
                nulls_not_distinct: false,
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        };

        let sql = render_create_constraint(&constraint);
        assert_eq!(
            sql,
            "ALTER TABLE \"public\".\"users\" ADD CONSTRAINT \"users_email_unique\" UNIQUE (\"email\");"
        );
    }

    #[test]
    fn test_render_unique_constraint_multiple_columns() {
        let constraint = Constraint {
            schema: "public".to_string(),
            table_name: "user_roles".to_string(),
            name: "user_roles_unique".to_string(),
            constraint_type: ConstraintType::Unique {
                key: Key {
                    columns: vec!["user_id".to_string(), "role_id".to_string()],
                    ..Default::default()
                },
                nulls_not_distinct: false,
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        };

        let sql = render_create_constraint(&constraint);
        assert_eq!(
            sql,
            "ALTER TABLE \"public\".\"user_roles\" ADD CONSTRAINT \"user_roles_unique\" UNIQUE (\"user_id\", \"role_id\");"
        );
    }

    #[test]
    fn test_render_foreign_key_basic() {
        let constraint = Constraint {
            schema: "public".to_string(),
            table_name: "posts".to_string(),
            name: "posts_user_id_fkey".to_string(),
            constraint_type: ConstraintType::ForeignKey {
                columns: vec!["user_id".to_string()],
                referenced_schema: "public".to_string(),
                referenced_table: "users".to_string(),
                referenced_columns: vec!["id".to_string()],
                on_delete: None,
                on_update: None,
                period: false,
                match_full: false,
                on_delete_columns: vec![],
                deferral: Deferral::NotDeferrable,
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        };

        let sql = render_create_constraint(&constraint);
        assert_eq!(
            sql,
            "ALTER TABLE \"public\".\"posts\" ADD CONSTRAINT \"posts_user_id_fkey\" FOREIGN KEY (\"user_id\") REFERENCES \"public\".\"users\" (\"id\");"
        );
    }

    #[test]
    fn test_render_foreign_key_with_actions() {
        let constraint = Constraint {
            schema: "public".to_string(),
            table_name: "posts".to_string(),
            name: "posts_user_id_fkey".to_string(),
            constraint_type: ConstraintType::ForeignKey {
                columns: vec!["user_id".to_string()],
                referenced_schema: "public".to_string(),
                referenced_table: "users".to_string(),
                referenced_columns: vec!["id".to_string()],
                on_delete: Some("CASCADE".to_string()),
                on_update: Some("RESTRICT".to_string()),
                period: false,
                match_full: false,
                on_delete_columns: vec![],
                deferral: Deferral::InitiallyDeferred,
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        };

        let sql = render_create_constraint(&constraint);
        assert_eq!(
            sql,
            "ALTER TABLE \"public\".\"posts\" ADD CONSTRAINT \"posts_user_id_fkey\" FOREIGN KEY (\"user_id\") REFERENCES \"public\".\"users\" (\"id\") ON DELETE CASCADE ON UPDATE RESTRICT DEFERRABLE INITIALLY DEFERRED;"
        );
    }

    #[test]
    fn test_render_check_constraint_simple_expression() {
        let constraint = Constraint {
            schema: "public".to_string(),
            table_name: "users".to_string(),
            name: "users_age_check".to_string(),
            constraint_type: ConstraintType::Check {
                expression: "age >= 0".to_string(),
                no_inherit: false,
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        };

        let sql = render_create_constraint(&constraint);
        assert_eq!(
            sql,
            "ALTER TABLE \"public\".\"users\" ADD CONSTRAINT \"users_age_check\" CHECK (age >= 0);"
        );
    }

    #[test]
    fn test_render_exclusion_constraint() {
        let constraint = Constraint {
            schema: "public".to_string(),
            table_name: "reservations".to_string(),
            name: "reservations_time_overlap_excl".to_string(),
            constraint_type: ConstraintType::Exclusion {
                elements: vec![
                    element("room_id", "="),
                    element("tsrange(start_time, end_time)", "&&"),
                ],
                include: vec![],
                deferral: Deferral::NotDeferrable,
                index_method: "gist".to_string(),
                predicate: None,
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        };

        let sql = render_create_constraint(&constraint);
        assert_eq!(
            sql,
            "ALTER TABLE \"public\".\"reservations\" ADD CONSTRAINT \"reservations_time_overlap_excl\" EXCLUDE USING gist (room_id WITH =, tsrange(start_time, end_time) WITH &&);"
        );
    }

    #[test]
    fn test_render_exclusion_constraint_with_predicate() {
        let constraint = Constraint {
            schema: "public".to_string(),
            table_name: "bookings".to_string(),
            name: "active_bookings_excl".to_string(),
            constraint_type: ConstraintType::Exclusion {
                elements: vec![
                    element("resource_id", "="),
                    element("daterange(start_date, end_date)", "&&"),
                ],
                include: vec![],
                deferral: Deferral::NotDeferrable,
                index_method: "gist".to_string(),
                predicate: Some("status = 'active'".to_string()),
            },
            validity: Validity::Valid,
            comment: None,
            depends_on: vec![],
        };

        let sql = render_create_constraint(&constraint);
        assert_eq!(
            sql,
            "ALTER TABLE \"public\".\"bookings\" ADD CONSTRAINT \"active_bookings_excl\" EXCLUDE USING gist (resource_id WITH =, daterange(start_date, end_date) WITH &&) WHERE (status = 'active');"
        );
    }

    #[test]
    fn test_render_drop_constraint() {
        let sql = render_drop_constraint("public", "users", "users_age_check");
        assert_eq!(
            sql,
            "ALTER TABLE \"public\".\"users\" DROP CONSTRAINT \"users_age_check\";"
        );
    }
}
