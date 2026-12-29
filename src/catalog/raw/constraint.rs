//! Raw constraint rows and their conversion into logical constraints.
//!
//! The fetch keeps the OIDs the converter resolves with, plus the outputs of
//! the server-side functions that cannot be computed in Rust: `pg_get_expr` for
//! a CHECK expression and for the predicate of an exclusion constraint, whose
//! elements come from the columns of its index.
//!
//! Primary keys are not raw rows here: the table catalog carries a table's
//! primary key, including its comment.

use crate::catalog::target::AttrTarget;
use anyhow::{Context, Result, bail};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, is_system_schema};
use super::index::{RawIndexColumn, fetch_columns, key_column};
use super::oid_index::OidIndex;
use super::shared::{Class, SharedCatalog};
use crate::catalog::constraint::{
    Constraint, ConstraintType, Deferral, ExclusionElement, Key, Validity,
};
use crate::catalog::id::DbObjectId;

/// One `pg_constraint` row, before names are resolved and OIDs are discarded.
#[derive(Debug, Clone)]
pub struct RawConstraint {
    pub oid: Oid,
    pub name: String,
    /// `pg_constraint.contype`: 'u' unique, 'f' foreign key, 'c' check, 'x'
    /// exclusion.
    pub contype: String,
    /// The constrained relation. Its OID is what decides extension ownership: a
    /// constraint gets no `deptype = 'e'` row of its own, only its table does.
    pub table_oid: Oid,
    pub table_namespace: Oid,
    pub table_name: String,
    /// The constrained columns, in key order.
    pub columns: Vec<String>,
    /// The other columns of a unique constraint's index.
    pub include: Vec<String>,
    pub nulls_not_distinct: bool,
    /// `pg_constraint.conperiod`, from PostgreSQL 18.
    pub period: bool,

    /// Referenced relation and columns, present only for a foreign key.
    pub referenced_namespace: Option<Oid>,
    pub referenced_table: Option<String>,
    pub referenced_columns: Vec<String>,
    /// The unique key a foreign key's referenced columns match, which must
    /// exist before the foreign key can be added: the index Postgres resolved
    /// it to (`conindid`), and the primary-key or unique constraint that index
    /// implements, if any, with its `contype`.
    pub referenced_key_index: Option<String>,
    pub referenced_key_constraint: Option<String>,
    pub referenced_key_contype: Option<String>,
    /// `pg_constraint.confdeltype` / `confupdtype`: the referential action char.
    pub on_delete: Option<String>,
    pub on_update: Option<String>,
    /// `pg_constraint.confdelsetcols`, from PostgreSQL 15.
    pub on_delete_columns: Vec<String>,
    /// `pg_constraint.confmatchtype`: 'f' full, 's' simple.
    pub match_type: Option<String>,
    pub deferrable: bool,
    pub initially_deferred: bool,
    pub validated: bool,
    /// `pg_constraint.conenforced`, from PostgreSQL 18.
    pub enforced: bool,

    /// The index that implements an exclusion constraint.
    pub exclusion_index_oid: Option<Oid>,

    /// `pg_get_expr(conbin, conrelid)` of a CHECK constraint.
    pub check_expression: Option<String>,
    pub no_inherit: bool,

    /// The operators of an exclusion constraint, in the order of its columns.
    pub exclusion_operators: Vec<String>,
    pub index_method: Option<String>,
    pub predicate: Option<String>,
}

/// Everything the constraint converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawConstraints {
    pub constraints: Vec<RawConstraint>,
    /// The columns of the indexes that implement exclusion constraints.
    pub exclusion_columns: Vec<RawIndexColumn>,
}

/// Fetch every non-primary-key table constraint in the database, unresolved and
/// unfiltered.
pub async fn fetch(conn: &mut PgConnection) -> Result<RawConstraints> {
    Ok(RawConstraints {
        constraints: fetch_constraints(&mut *conn).await?,
        exclusion_columns: fetch_columns(&mut *conn, true).await?,
    })
}

async fn fetch_constraints(conn: &mut PgConnection) -> Result<Vec<RawConstraint>> {
    // The columns that newer versions of PostgreSQL added are read through
    // `to_jsonb`, which leaves out what the server doesn't have.
    info!("Fetching constraints...");
    let rows = sqlx::query!(
        r#"
        SELECT
            c.oid AS "oid!",
            c.conname AS "name!",
            c.contype::text AS "contype!",
            cl.oid AS "table_oid!",
            cl.relnamespace AS "table_namespace!",
            cl.relname AS "table_name!",

            CASE
                WHEN c.contype IN ('u', 'f') THEN
                    ARRAY(
                        SELECT a.attname
                        FROM pg_attribute a
                        WHERE a.attrelid = c.conrelid
                          AND a.attnum = ANY(c.conkey)
                        ORDER BY array_position(c.conkey, a.attnum)
                    )
                ELSE ARRAY[]::name[]
            END AS "columns!: Vec<String>",
            CASE
                WHEN c.contype = 'u' THEN
                    ARRAY(
                        SELECT a.attname
                        FROM generate_series(ui.indnkeyatts + 1, ui.indnatts) AS col_pos
                        JOIN pg_attribute a
                          ON a.attrelid = c.conrelid
                         AND a.attnum = ui.indkey[col_pos - 1]
                        ORDER BY col_pos
                    )
                ELSE ARRAY[]::name[]
            END AS "include!: Vec<String>",
            COALESCE((to_jsonb(ui)->>'indnullsnotdistinct')::boolean, false) AS "nulls_not_distinct!",
            COALESCE((to_jsonb(c)->>'conperiod')::boolean, false) AS "period!",

            fcl.relnamespace AS "referenced_namespace?",
            fcl.relname AS "referenced_table?",
            CASE
                WHEN c.contype = 'f' THEN
                    ARRAY(
                        SELECT a.attname
                        FROM pg_attribute a
                        WHERE a.attrelid = c.confrelid
                          AND a.attnum = ANY(c.confkey)
                        ORDER BY array_position(c.confkey, a.attnum)
                    )
                ELSE ARRAY[]::name[]
            END AS "referenced_columns!: Vec<String>",
            ki.relname AS "referenced_key_index?",
            kc.conname AS "referenced_key_constraint?",
            kc.contype::text AS "referenced_key_contype?",

            NULLIF(c.confdeltype, '')::text AS "on_delete?",
            NULLIF(c.confupdtype, '')::text AS "on_update?",
            ARRAY(
                SELECT a.attname
                FROM jsonb_array_elements_text(
                    COALESCE(NULLIF(to_jsonb(c)->'confdelsetcols', 'null'), '[]')
                ) WITH ORDINALITY AS set_column (attnum, position)
                JOIN pg_attribute a
                  ON a.attrelid = c.conrelid
                 AND a.attnum = set_column.attnum::int
                ORDER BY set_column.position
            ) AS "on_delete_columns!: Vec<String>",
            NULLIF(c.confmatchtype, '')::text AS "match_type?",
            c.condeferrable AS "deferrable!",
            c.condeferred AS "initially_deferred!",
            c.convalidated AS "validated!",
            COALESCE((to_jsonb(c)->>'conenforced')::boolean, true) AS "enforced!",

            CASE WHEN c.contype = 'x' THEN c.conindid END AS "exclusion_index_oid?",

            pg_catalog.pg_get_expr(c.conbin, c.conrelid, true) AS "check_expression?",
            c.connoinherit AS "no_inherit!",

            CASE
                WHEN c.contype = 'x' THEN
                    ARRAY(
                        SELECT CASE
                            WHEN n.nspname = 'pg_catalog' THEN po.oprname
                            ELSE format('OPERATOR(%I.%s)', n.nspname, po.oprname)
                        END
                        FROM generate_series(1, cardinality(c.conexclop)) AS col_pos
                        JOIN pg_operator po ON po.oid = c.conexclop[col_pos]
                        JOIN pg_namespace n ON n.oid = po.oprnamespace
                        ORDER BY col_pos
                    )
                ELSE ARRAY[]::text[]
            END AS "exclusion_operators!: Vec<String>",

            CASE
                WHEN c.contype = 'x' THEN
                    (SELECT am.amname
                     FROM pg_index idx
                     JOIN pg_class idx_cl ON idx.indexrelid = idx_cl.oid
                     JOIN pg_am am ON idx_cl.relam = am.oid
                     WHERE idx.indexrelid = c.conindid)
                ELSE NULL
            END AS "index_method?",

            CASE
                WHEN c.contype = 'x' THEN
                    (SELECT pg_catalog.pg_get_expr(idx.indpred, idx.indrelid, true)
                     FROM pg_index idx
                     WHERE idx.indexrelid = c.conindid AND idx.indpred IS NOT NULL)
                ELSE NULL
            END AS "predicate?"

        FROM pg_constraint c
        JOIN pg_class cl ON c.conrelid = cl.oid
        LEFT JOIN pg_class fcl ON c.confrelid = fcl.oid
        LEFT JOIN pg_index ui ON c.contype = 'u' AND ui.indexrelid = c.conindid
        LEFT JOIN pg_class ki ON c.contype = 'f' AND ki.oid = c.conindid
        LEFT JOIN pg_constraint kc ON c.contype = 'f'
            AND kc.conindid = c.conindid
            AND kc.conrelid = c.confrelid
            AND kc.contype IN ('p', 'u')
        WHERE cl.relkind = 'r'
          AND c.contype IN ('u', 'f', 'c', 'x')
        ORDER BY c.oid
        "#
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawConstraint {
            oid: row.oid,
            name: row.name,
            contype: row.contype,
            table_oid: row.table_oid,
            table_namespace: row.table_namespace,
            table_name: row.table_name,
            columns: row.columns,
            include: row.include,
            nulls_not_distinct: row.nulls_not_distinct,
            period: row.period,
            referenced_namespace: row.referenced_namespace,
            referenced_table: row.referenced_table,
            referenced_columns: row.referenced_columns,
            referenced_key_index: row.referenced_key_index,
            referenced_key_constraint: row.referenced_key_constraint,
            referenced_key_contype: row.referenced_key_contype,
            on_delete: row.on_delete,
            on_update: row.on_update,
            on_delete_columns: row.on_delete_columns,
            match_type: row.match_type,
            deferrable: row.deferrable,
            initially_deferred: row.initially_deferred,
            validated: row.validated,
            enforced: row.enforced,
            exclusion_index_oid: row.exclusion_index_oid,
            check_expression: row.check_expression,
            no_inherit: row.no_inherit,
            exclusion_operators: row.exclusion_operators,
            index_method: row.index_method,
            predicate: row.predicate,
        })
        .collect())
}

/// Fetch constraints and convert them into the logical catalog, with each
/// constraint's comment attached through the OID index.
pub async fn load(conn: &mut PgConnection, shared: &SharedCatalog) -> Result<Vec<Constraint>> {
    Ok(load_with_exclusions(conn, shared)
        .await?
        .log_and_take_objects("constraint"))
}

/// The same load, keeping the named reason for every raw row that did not become
/// a constraint.
pub async fn load_with_exclusions(
    conn: &mut PgConnection,
    shared: &SharedCatalog,
) -> Result<Converted<Constraint>> {
    let raw = fetch(conn).await?;
    let mut converted = convert(&raw, shared)?;

    // Identity first, then the index, then the OID-addressed state: a comment
    // can only be attached to an object whose identity is already known.
    let index = OidIndex::from_pairs(
        Class::PgConstraint,
        converted
            .objects
            .iter()
            .map(|(oid, constraint)| (*oid, constraint.id())),
    )?;
    let comments = index.object_comments(&shared.descriptions, Class::PgConstraint);
    for (_, constraint) in &mut converted.objects {
        constraint.comment = comments.get(&constraint.id()).map(|text| text.to_string());
    }

    converted.index = index;

    Ok(converted.map(|(_, constraint)| constraint))
}

/// Resolve raw constraints into logical ones, keeping each constraint's OID
/// beside it so OID-addressed state can still be attached before the identities
/// cross the firewall.
///
/// Constraints on a system table and constraints whose table belongs to an
/// extension are dropped here, each with its named reason.
pub fn convert(
    raw: &RawConstraints,
    shared: &SharedCatalog,
) -> Result<Converted<(Oid, Constraint)>> {
    let mut converted: Converted<(Oid, Constraint)> = Converted::new();

    for row in &raw.constraints {
        let schema = shared
            .namespaces
            .name(row.table_namespace)
            .with_context(|| format!("constraint {} has no namespace entry", row.name))?;

        if is_system_schema(schema) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "constraint",
                schema,
                &row.name,
                ExclusionReason::SystemSchema,
            ));
            continue;
        }
        // A constraint never carries extension membership itself, even when an
        // extension script created it; only its table does.
        if let Some(extension) = shared.extensions.owner_of_relation_subobject(row.table_oid) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "constraint",
                schema,
                &row.name,
                ExclusionReason::ExtensionOwned {
                    extension: extension.to_string(),
                },
            ));
            continue;
        }

        let mut depends_on = vec![AttrTarget::object(DbObjectId::Table {
            schema: schema.to_string(),
            name: row.table_name.clone(),
        })];

        let deferral = Deferral::new(row.deferrable, row.initially_deferred);
        let constraint_type = match row.contype.as_str() {
            "u" => ConstraintType::Unique {
                key: Key {
                    columns: row.columns.clone(),
                    include: row.include.clone(),
                    without_overlaps: row.period,
                    deferral,
                },
                nulls_not_distinct: row.nulls_not_distinct,
            },
            "f" => {
                // A foreign key always names a referenced relation, and the
                // namespace map is the unfiltered enumeration read in the same
                // snapshot: a referent that will not resolve means the fetch and
                // the shared state disagree, not that the key has no referent.
                // Naming it with empty strings would render
                // `REFERENCES ""."" ` and make the constraint depend on a table
                // that cannot exist.
                let (Some(referenced_namespace), Some(referenced_table)) =
                    (row.referenced_namespace, row.referenced_table.clone())
                else {
                    bail!(
                        "foreign key {}.{}.{} was fetched without a referenced table",
                        schema,
                        row.table_name,
                        row.name
                    );
                };
                let referenced_schema = shared
                    .namespaces
                    .name(referenced_namespace)
                    .with_context(|| {
                        format!(
                            "foreign key {}.{}.{} references a table whose namespace is not in \
                             the namespace map",
                            schema, row.table_name, row.name
                        )
                    })?
                    .to_string();

                depends_on.push(AttrTarget::object(DbObjectId::Table {
                    schema: referenced_schema.clone(),
                    name: referenced_table.clone(),
                }));
                // The referenced columns must already carry a unique key. A
                // primary key is part of its table; a unique constraint or a
                // standalone unique index is an object of its own, and an
                // index lives in its table's schema.
                match (
                    row.referenced_key_contype.as_deref(),
                    &row.referenced_key_constraint,
                    &row.referenced_key_index,
                ) {
                    (Some("u"), Some(constraint), _) => {
                        depends_on.push(AttrTarget::object(DbObjectId::Constraint {
                            schema: referenced_schema.clone(),
                            table: referenced_table.clone(),
                            name: constraint.clone(),
                        }))
                    }
                    (None, _, Some(index)) => {
                        depends_on.push(AttrTarget::object(DbObjectId::Index {
                            schema: referenced_schema.clone(),
                            name: index.clone(),
                        }))
                    }
                    _ => {}
                }

                ConstraintType::ForeignKey {
                    columns: row.columns.clone(),
                    referenced_schema,
                    referenced_table,
                    referenced_columns: row.referenced_columns.clone(),
                    on_delete: referential_action(row.on_delete.as_deref()),
                    on_delete_columns: row.on_delete_columns.clone(),
                    on_update: referential_action(row.on_update.as_deref()),
                    period: row.period,
                    match_full: row.match_type.as_deref() == Some("f"),
                    deferral,
                }
            }
            "c" => ConstraintType::Check {
                expression: row.check_expression.clone().with_context(|| {
                    format!("check {} was fetched without an expression", row.name)
                })?,
                no_inherit: row.no_inherit,
            },
            "x" => exclusion(row, &raw.exclusion_columns, deferral, shared)?,
            other => bail!("Unknown constraint type: {}", other),
        };

        // What a CHECK expression names is recorded under the constraint. An
        // exclusion constraint's expressions and predicate are recorded under
        // the index that implements it.
        depends_on.extend(shared.references(Class::PgConstraint, row.oid));
        if let Some(index) = row.exclusion_index_oid {
            depends_on.extend(shared.references(Class::PgClass, index));
        }

        converted.objects.push((
            row.oid,
            Constraint {
                schema: schema.to_string(),
                table_name: row.table_name.clone(),
                name: row.name.clone(),
                constraint_type,
                validity: match (row.enforced, row.validated) {
                    (false, _) => Validity::NotEnforced,
                    (true, false) => Validity::NotValid,
                    (true, true) => Validity::Valid,
                },
                comment: None,
                depends_on,
            },
        ));
    }

    for (_, constraint) in &mut converted.objects {
        // A self-referencing foreign key names its own table as the referent,
        // and an expression naming the same function twice yields one edge per
        // mention.
        dedup_preserving_order(&mut constraint.depends_on);
    }

    // The raw fetch orders by OID; ordering by name is what callers see.
    converted.objects.sort_by(|(_, a), (_, b)| {
        (&a.schema, &a.table_name, &a.name).cmp(&(&b.schema, &b.table_name, &b.name))
    });

    Ok(converted)
}

fn exclusion(
    row: &RawConstraint,
    columns: &[RawIndexColumn],
    deferral: Deferral,
    shared: &SharedCatalog,
) -> Result<ConstraintType> {
    let index_method = row.index_method.clone().unwrap_or_default();
    let mut operators = row.exclusion_operators.iter();
    let mut elements = Vec::new();
    let mut include = Vec::new();
    for column in columns {
        if Some(column.index_oid) != row.exclusion_index_oid {
            continue;
        }
        let missing = |what: &str| {
            let position = column.position;
            format!(
                "exclusion constraint {} has no {what} for column {position}",
                row.name
            )
        };
        let expression = column
            .expression
            .clone()
            .with_context(|| missing("expression"))?;
        if column.is_included {
            include.push(expression);
            continue;
        }
        elements.push(ExclusionElement {
            column: key_column(column, expression, index_method == "btree", shared),
            operator: operators
                .next()
                .cloned()
                .with_context(|| missing("operator"))?,
        });
    }
    Ok(ConstraintType::Exclusion {
        elements,
        include,
        index_method,
        predicate: row.predicate.clone(),
        deferral,
    })
}

/// The referential action a `confdeltype`/`confupdtype` char names. NO ACTION is
/// the default and is left unstated.
fn referential_action(action: Option<&str>) -> Option<String> {
    match action? {
        "r" => Some("RESTRICT".to_string()),
        "c" => Some("CASCADE".to_string()),
        "n" => Some("SET NULL".to_string()),
        "d" => Some("SET DEFAULT".to_string()),
        // "a" is NO ACTION; anything else is not a referential action at all
        // (a non-foreign-key constraint stores the zero char).
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::raw::shared::NamespaceMap;

    /// A raw foreign key on `app.orders`, with whatever referent the caller
    /// gives it.
    fn foreign_key(
        referenced_namespace: Option<Oid>,
        referenced_table: Option<&str>,
    ) -> RawConstraint {
        RawConstraint {
            oid: Oid(20001),
            name: "orders_user_fk".to_string(),
            contype: "f".to_string(),
            table_oid: Oid(20000),
            table_namespace: Oid(100),
            table_name: "orders".to_string(),
            columns: vec!["user_id".to_string()],
            include: Vec::new(),
            nulls_not_distinct: false,
            period: false,
            referenced_namespace,
            referenced_table: referenced_table.map(String::from),
            referenced_columns: vec!["id".to_string()],
            referenced_key_index: None,
            referenced_key_constraint: None,
            referenced_key_contype: None,
            on_delete: None,
            on_update: None,
            on_delete_columns: Vec::new(),
            match_type: Some("s".to_string()),
            deferrable: false,
            initially_deferred: false,
            validated: true,
            enforced: true,
            exclusion_index_oid: None,
            check_expression: None,
            no_inherit: false,
            exclusion_operators: Vec::new(),
            index_method: None,
            predicate: None,
        }
    }

    /// The raw fetch of a single constraint.
    fn only(constraint: RawConstraint) -> RawConstraints {
        RawConstraints {
            constraints: vec![constraint],
            exclusion_columns: Vec::new(),
        }
    }

    fn shared_with_app_schema() -> SharedCatalog {
        SharedCatalog {
            namespaces: NamespaceMap::from_pairs([(Oid(100), "app".to_string())]),
            ..SharedCatalog::default()
        }
    }

    #[test]
    fn test_foreign_key_without_a_referent_is_an_error() {
        let raw = only(foreign_key(None, None));
        let error = convert(&raw, &shared_with_app_schema())
            .expect_err("a foreign key with no referenced table must not convert");
        assert!(
            error.to_string().contains("without a referenced table"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_foreign_key_with_an_unknown_namespace_is_an_error() {
        let raw = only(foreign_key(Some(Oid(999)), Some("users")));
        let error = convert(&raw, &shared_with_app_schema())
            .expect_err("a foreign key whose referent has no namespace must not convert");
        assert!(
            error.to_string().contains("namespace map"),
            "unexpected error: {error}"
        );
    }

    /// A self-referencing foreign key names its own table both as the
    /// constrained relation and as the referent.
    #[test]
    fn test_self_referencing_foreign_key_depends_on_its_table_once() {
        let mut row = foreign_key(Some(Oid(100)), Some("orders"));
        row.columns = vec!["parent_id".to_string()];
        let converted = convert(&only(row), &shared_with_app_schema()).expect("converts");
        let (_, constraint) = &converted.objects[0];

        let orders = DbObjectId::Table {
            schema: "app".to_string(),
            name: "orders".to_string(),
        };
        assert_eq!(
            constraint
                .depends_on
                .iter()
                .filter(|dep| dep.object == orders)
                .count(),
            1,
            "expected one edge to the table, got {:?}",
            constraint.depends_on
        );
    }

    #[test]
    fn test_foreign_key_names_its_referent() {
        let raw = only(foreign_key(Some(Oid(100)), Some("users")));
        let converted = convert(&raw, &shared_with_app_schema()).expect("converts");
        let (_, constraint) = &converted.objects[0];
        assert!(
            constraint
                .depends_on
                .contains(&AttrTarget::object(DbObjectId::Table {
                    schema: "app".to_string(),
                    name: "users".to_string(),
                }))
        );
    }

    #[test]
    fn test_referential_actions_name_every_char_but_no_action() {
        assert_eq!(referential_action(Some("r")).as_deref(), Some("RESTRICT"));
        assert_eq!(referential_action(Some("c")).as_deref(), Some("CASCADE"));
        assert_eq!(referential_action(Some("n")).as_deref(), Some("SET NULL"));
        assert_eq!(
            referential_action(Some("d")).as_deref(),
            Some("SET DEFAULT")
        );
        assert_eq!(referential_action(Some("a")), None);
        assert_eq!(referential_action(None), None);
    }
}
