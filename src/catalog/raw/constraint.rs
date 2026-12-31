//! Raw constraint rows and their conversion into logical constraints.
//!
//! The fetch keeps the OIDs the converter resolves with, plus the outputs of
//! the server-side functions that cannot be computed in Rust: `pg_get_expr` for
//! a CHECK expression and for the predicate of an exclusion constraint, whose
//! elements come from the columns of its index.

use anyhow::{Context, Result, bail};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use std::collections::BTreeMap;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, FIRST_USER_OID, is_system_schema};
use super::index::{RawIndexColumn, fetch_columns, key_column};
use super::oid_index::OidIndex;
use super::shared::{Class, SharedCatalog};
use crate::catalog::constraint::{
    Constraint, ConstraintType, Deferral, ExclusionElement, Key, Validity,
};
use crate::catalog::dependency::Hold;
use crate::catalog::target::AttrTarget;

/// One `pg_constraint` row, before names are resolved and OIDs are discarded.
#[derive(Debug, Clone)]
pub struct RawConstraint {
    pub oid: Oid,
    pub name: String,
    /// `pg_constraint.contype`: 'p' primary key, 'u' unique, 'f' foreign key, 'c'
    /// check, 'x' exclusion.
    pub contype: String,
    /// The constrained relation. Its OID is what decides extension ownership: a
    /// constraint gets no `deptype = 'e'` row of its own, only its table does.
    pub table_oid: Oid,
    pub table_namespace: Oid,
    pub table_name: String,
    /// The constrained columns, in key order.
    pub columns: Vec<String>,
    /// The other columns of the index of a primary key or a unique constraint.
    pub include: Vec<String>,
    pub nulls_not_distinct: bool,
    /// `pg_constraint.conperiod`, from PostgreSQL 18.
    pub period: bool,

    /// Referenced relation and columns, present only for a foreign key.
    pub referenced_namespace: Option<Oid>,
    pub referenced_table: Option<String>,
    pub referenced_columns: Vec<String>,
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

    /// The index that implements a primary key, or a unique or exclusion
    /// constraint.
    pub index_oid: Option<Oid>,

    /// `pg_get_expr(conbin, conrelid)` of a CHECK constraint.
    pub check_expression: Option<String>,
    pub no_inherit: bool,

    /// The operators of an exclusion constraint, in the order of its columns.
    pub exclusion_operators: Vec<String>,
    pub index_method: Option<String>,
    pub predicate: Option<String>,

    /// It is on a partition because its parent has it.
    pub is_from_parent: bool,
    /// The foreign key that this is a part of, for one partition of the
    /// referenced table. That one can be a part as well.
    pub part_of: Option<Oid>,
}

/// Everything the constraint converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawConstraints {
    pub constraints: Vec<RawConstraint>,
    /// The columns of the indexes that implement exclusion constraints.
    pub exclusion_columns: Vec<RawIndexColumn>,
}

/// Fetch every table constraint, unresolved, from [`FIRST_USER_OID`] on.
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
                WHEN c.contype IN ('p', 'u', 'f') THEN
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
                WHEN c.contype IN ('p', 'u') THEN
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

            CASE WHEN c.contype IN ('p', 'u', 'x') THEN c.conindid END AS "index_oid?",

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
            END AS "predicate?",

            cl.relispartition AND c.coninhcount > 0 AS "is_from_parent!",
            whole.oid AS "part_of?"

        FROM pg_constraint c
        JOIN pg_class cl ON c.conrelid = cl.oid
        LEFT JOIN pg_class fcl ON c.confrelid = fcl.oid
        LEFT JOIN pg_index ui ON c.contype IN ('p', 'u') AND ui.indexrelid = c.conindid
        LEFT JOIN pg_constraint whole
          ON whole.oid = c.conparentid AND whole.conrelid = c.conrelid
        WHERE cl.relkind IN ('r', 'p')
          AND c.contype IN ('p', 'u', 'f', 'c', 'x')
          AND c.oid >= $1
        ORDER BY c.oid
        "#,
        FIRST_USER_OID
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
            on_delete: row.on_delete,
            on_update: row.on_update,
            on_delete_columns: row.on_delete_columns,
            match_type: row.match_type,
            deferrable: row.deferrable,
            initially_deferred: row.initially_deferred,
            validated: row.validated,
            enforced: row.enforced,
            index_oid: row.index_oid,
            check_expression: row.check_expression,
            no_inherit: row.no_inherit,
            exclusion_operators: row.exclusion_operators,
            index_method: row.index_method,
            predicate: row.predicate,
            is_from_parent: row.is_from_parent,
            part_of: row.part_of,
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
    // What a partition has from its parent is part of the partition.
    let index = OidIndex::from_pairs(
        Class::PgConstraint,
        converted
            .objects
            .iter()
            .map(|(oid, constraint)| (*oid, constraint.id()))
            .chain(
                converted
                    .from_parent
                    .iter()
                    .map(|(oid, constraint)| (*oid, constraint.table())),
            ),
    )?;
    let comments = index.object_comments(&shared.descriptions, Class::PgConstraint);
    for (_, constraint) in &mut converted.objects {
        constraint.comment = comments.get(&constraint.id()).map(|text| text.to_string());
    }

    converted.index = index;

    Ok(converted.map(|(_, constraint)| constraint))
}

/// The parts of each foreign key that references a partitioned table. They use
/// the partitions, so PostgreSQL doesn't drop one while the key is there.
fn foreign_key_parts(constraints: &[RawConstraint]) -> BTreeMap<u32, Vec<Oid>> {
    let part_of: BTreeMap<u32, u32> = constraints
        .iter()
        .filter_map(|row| Some((row.oid.0, row.part_of?.0)))
        .collect();
    let mut parts: BTreeMap<u32, Vec<Oid>> = BTreeMap::new();
    for part in part_of.keys() {
        let wholes = std::iter::successors(Some(part), |whole| part_of.get(whole));
        if let Some(whole) = wholes.last() {
            parts.entry(*whole).or_default().push(Oid(*part));
        }
    }
    parts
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
    let parts = foreign_key_parts(&raw.constraints);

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
        if row.part_of.is_some() {
            converted.excluded.push(Excluded::new(
                row.oid,
                "constraint",
                schema,
                &row.name,
                ExclusionReason::PartOfForeignKey,
            ));
            continue;
        }

        let deferral = Deferral::new(row.deferrable, row.initially_deferred);
        let key = || Key {
            columns: row.columns.clone(),
            include: row.include.clone(),
            without_overlaps: row.period,
            deferral,
        };
        let constraint_type = match row.contype.as_str() {
            "p" => ConstraintType::PrimaryKey { key: key() },
            "u" => ConstraintType::Unique {
                key: key(),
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

        // Its table, a foreign key's referenced table and unique key, and what a
        // CHECK expression names are recorded under the constraint. What its
        // index uses, such as an operator class or an exclusion constraint's
        // expressions, is recorded under the index.
        let mut depends_on = shared.references(Class::PgConstraint, row.oid);
        if let Some(index) = row.index_oid {
            depends_on.extend(shared.references(Class::PgClass, index));
        }
        for part in parts.get(&row.oid.0).into_iter().flatten() {
            let uses = shared.references(Class::PgConstraint, *part).into_iter();
            depends_on.extend(uses.filter(|dependency| dependency.hold == Hold::Blocks));
        }

        let mut constraint = Constraint {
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
            depends_on: Vec::new(),
        };
        // The index goes with the constraint it implements.
        let own = AttrTarget::object(constraint.id());
        depends_on.retain(|dependency| dependency.on != own);
        // A self-referencing foreign key names its own table as the referent,
        // and an expression naming the same function twice yields one edge per
        // mention.
        dedup_preserving_order(&mut depends_on);
        constraint.depends_on = depends_on;
        if row.is_from_parent {
            converted.excluded.push(Excluded::new(
                row.oid,
                "constraint",
                schema,
                &row.name,
                ExclusionReason::FromParent,
            ));
            converted.from_parent.push((row.oid, constraint));
        } else {
            converted.objects.push((row.oid, constraint));
        }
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
        if Some(column.index_oid) != row.index_oid {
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
            on_delete: None,
            on_update: None,
            on_delete_columns: Vec::new(),
            match_type: Some("s".to_string()),
            deferrable: false,
            initially_deferred: false,
            validated: true,
            enforced: true,
            index_oid: None,
            check_expression: None,
            no_inherit: false,
            exclusion_operators: Vec::new(),
            index_method: None,
            predicate: None,
            is_from_parent: false,
            part_of: None,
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
