//! Raw `pg_proc` rows and their conversion into logical functions and
//! procedures.
//!
//! The fetches keep the OIDs the converter classifies with, plus the outputs of
//! the server-side functions that cannot be computed in Rust:
//! `pg_get_functiondef` for the body, `pg_get_function_result` for the rendered
//! return type, `format_type` for a parameter's rendered type, and
//! `pg_get_function_identity_arguments` for the signature that *is* a
//! function's identity. Those last ones render type names relative to the
//! connection's `search_path`, which is why the fetch and the shared state must
//! run on one connection.

use anyhow::{Context, Result, anyhow};
use sqlx::postgres::PgConnection;
use sqlx::postgres::types::Oid;
use std::collections::BTreeMap;
use tracing::info;

use super::dedup_preserving_order;
use super::exclusion::{Converted, Excluded, ExclusionReason, FIRST_USER_OID, is_system_schema};
use super::oid_index::OidIndex;
use super::shared::{Class, SharedCatalog};
use crate::catalog::dependency::Dependency;
use crate::catalog::function::{Function, FunctionKind, FunctionParam};
use crate::catalog::id::DbObjectId;
use crate::render::quote_ident;

/// One `pg_proc` row of `prokind` function or procedure, before names are
/// resolved and OIDs are discarded.
#[derive(Debug, Clone)]
pub struct RawFunction {
    pub oid: Oid,
    pub namespace: Oid,
    pub name: String,
    /// `pg_proc.prokind`: 'f' function, 'p' procedure, 'w' window function.
    pub prokind: String,
    /// `pg_get_function_identity_arguments` — the signature a function is
    /// identified by, rendered relative to the connection's `search_path`.
    /// Absent for a routine the converter excludes — one in a system schema or
    /// owned by an extension — since rendering a signature for a routine that
    /// gets no identity costs more than the answer is worth.
    pub arguments: Option<String>,
    /// `pg_get_functiondef` — the complete `CREATE FUNCTION` statement. Absent
    /// for a routine the converter excludes, on the same terms: rendering a
    /// definition for every extension routine costs more than the
    /// whole load.
    pub definition: Option<String>,
    /// `pg_get_function_result`. Absent for a procedure, and for a routine the
    /// converter excludes.
    pub return_type: Option<String>,
    /// `prorettype`, unresolved: an array's own OID, not its element type's.
    pub return_type_oid: Oid,
    pub language: String,
    /// `pg_proc.provolatile`: 'i' immutable, 's' stable, 'v' volatile.
    pub volatility: String,
    pub is_strict: bool,
    pub security_definer: bool,
    /// `pg_proc.pronargs`: how many input parameters the routine declares.
    pub num_args: i16,
    /// `pg_proc.pronargdefaults`: how many of them have a default.
    pub num_defaults: i16,
}

/// One input parameter of a routine.
///
/// Declaration order is the fetch's `ORDER BY proargtypes` ordinal rather than a
/// field: the converter reads the rows of one routine in the order they arrive.
#[derive(Debug, Clone)]
pub struct RawFunctionParameter {
    pub function_oid: Oid,
    /// The parameter's type, unresolved: an array's own OID, not its element
    /// type's.
    pub type_oid: Oid,
    /// `format_type(atttypid, NULL)` — carries array brackets, which no
    /// Rust-side reconstruction can recover.
    pub formatted_type: String,
    pub name: Option<String>,
    /// `pg_proc.proargmodes` entry: 'i' IN, 'o' OUT, 'b' INOUT, 'v' VARIADIC,
    /// 't' TABLE.
    pub mode: Option<String>,
}

/// Everything the function converter reads out of `pg_catalog`.
#[derive(Debug, Clone, Default)]
pub struct RawFunctions {
    pub functions: Vec<RawFunction>,
    pub parameters: Vec<RawFunctionParameter>,
}

/// Fetch every function and procedure with their parameters, unresolved, from
/// [`FIRST_USER_OID`] on.
pub async fn fetch(conn: &mut PgConnection) -> Result<RawFunctions> {
    info!("Fetching functions...");
    let functions = fetch_functions(&mut *conn).await?;
    info!("Fetching function parameters...");
    let parameters = fetch_parameters(&mut *conn).await?;

    Ok(RawFunctions {
        functions,
        parameters,
    })
}

/// Fetch functions and convert them into the logical catalog, with comments
/// attached through the OID index.
pub async fn load(conn: &mut PgConnection, shared: &SharedCatalog) -> Result<Vec<Function>> {
    Ok(load_with_exclusions(conn, shared)
        .await?
        .log_and_take_objects("function"))
}

/// The same load, keeping the named reason for every raw row that did not
/// become a function.
pub async fn load_with_exclusions(
    conn: &mut PgConnection,
    shared: &SharedCatalog,
) -> Result<Converted<Function>> {
    let raw = fetch(conn).await?;
    let mut converted = convert(&raw, shared)?;

    // Identity first, then the index, then the OID-addressed state: a comment
    // can only be attached to an object whose identity is already known.
    let index = OidIndex::from_pairs(
        Class::PgProc,
        converted
            .objects
            .iter()
            .map(|(oid, function)| (*oid, function.id())),
    )?;
    let comments = index.object_comments(&shared.descriptions, Class::PgProc);
    for (_, function) in &mut converted.objects {
        function.comment = comments.get(&function.id()).map(|text| text.to_string());
    }

    converted.index = index;

    Ok(converted.map(|(_, function)| function))
}

/// Resolve raw routines into logical ones, keeping each routine's OID beside it
/// so OID-addressed state can still be attached before the identities cross the
/// firewall.
///
/// Routines in a system schema and routines owned by an extension are dropped
/// here, each recorded with its named reason, along with the parameters
/// belonging to them.
pub fn convert(raw: &RawFunctions, shared: &SharedCatalog) -> Result<Converted<(Oid, Function)>> {
    let namespaces = &shared.namespaces;
    let parameters = parameters_by_function(raw, shared);

    let mut converted: Converted<(Oid, Function)> = Converted::new();

    for row in &raw.functions {
        let schema = namespaces
            .name(row.namespace)
            .with_context(|| format!("function {} has no namespace entry", row.name))?;

        if is_system_schema(schema) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "function",
                schema,
                &row.name,
                ExclusionReason::SystemSchema,
            ));
            continue;
        }
        if let Some(extension) = shared.extensions.owner(Class::PgProc, row.oid) {
            converted.excluded.push(Excluded::new(
                row.oid,
                "function",
                schema,
                &row.name,
                ExclusionReason::ExtensionOwned {
                    extension: extension.to_string(),
                },
            ));
            continue;
        }

        if shared.types.owner_of(Class::PgProc, row.oid).is_some() {
            converted.excluded.push(Excluded::new(
                row.oid,
                "function",
                schema,
                &row.name,
                ExclusionReason::PartOfType,
            ));
            continue;
        }

        // Only a row the fetch skipped rendering — that is, one excluded above —
        // may lack a definition or a signature; a routine that converts without a
        // definition would be rendered as an empty `CREATE`, and one without a
        // signature would have no identity at all.
        let definition = row.definition.clone().ok_or_else(|| {
            anyhow!(
                "function {}.{} was fetched without a definition",
                schema,
                row.name
            )
        })?;
        let arguments = row.arguments.clone().ok_or_else(|| {
            anyhow!(
                "function {}.{} was fetched without an identity signature",
                schema,
                row.name
            )
        })?;

        // Aggregates never reach here — they are their own object kind, fetched
        // from `pg_aggregate`. A window function is a function.
        let kind = match row.prokind.as_str() {
            "p" => FunctionKind::Procedure,
            _ => FunctionKind::Function,
        };

        let converted_parameters = parameters.get(&row.oid.0);
        let declared: Vec<FunctionParam> = converted_parameters
            .map(|params| params.iter().map(|p| p.param.clone()).collect())
            .unwrap_or_default();

        if declared.len() as i16 != row.num_args {
            return Err(anyhow!(
                "Function {}.{} has OUT/INOUT parameters which are not yet supported. \
                 Found {} IN parameters but function has {} total parameters.",
                schema,
                row.name,
                declared.len(),
                row.num_args
            ));
        }

        // The signature's own dependencies: the schema, each parameter type and
        // the return type. What the body references is added from `pg_depend`
        // below.
        let mut depends_on = vec![Dependency::on(DbObjectId::Schema {
            name: schema.to_string(),
        })];
        if let Some(params) = converted_parameters {
            depends_on.extend(
                params
                    .iter()
                    .filter_map(|p| p.dependency.clone().map(Dependency::on)),
            );
        }
        if let Some(dep) = shared
            .resolve_type(row.return_type_oid)
            .and_then(|t| t.dependency())
        {
            depends_on.push(Dependency::on(dep));
        }

        converted.objects.push((
            row.oid,
            Function {
                schema: schema.to_string(),
                name: row.name.clone(),
                kind: kind.clone(),
                arguments,
                parameters: declared,
                num_defaults: row.num_defaults,
                return_type: match kind {
                    FunctionKind::Procedure => None,
                    _ => row.return_type.clone(),
                },
                language: row.language.clone(),
                definition,
                volatility: match row.volatility.as_str() {
                    "i" => "IMMUTABLE".to_string(),
                    "s" => "STABLE".to_string(),
                    _ => "VOLATILE".to_string(),
                },
                is_strict: row.is_strict,
                security_type: if row.security_definer {
                    "DEFINER".to_string()
                } else {
                    "INVOKER".to_string()
                },
                comment: None,
                depends_on,
            },
        ));
    }

    for (oid, function) in &mut converted.objects {
        // Parameter defaults and `BEGIN ATOMIC` bodies (PostgreSQL 14+). A
        // `$$`-quoted body records nothing, which is what `-- require:`
        // comments in schema files are for.
        let function_id = function.id();
        function.depends_on.extend(
            shared
                .references(Class::PgProc, *oid)
                .into_iter()
                .filter(|dep| dep.on.object != function_id),
        );
        // A `BEGIN ATOMIC` body records a referent once per column it reads, and
        // a signature can name one type in several parameters.
        dedup_preserving_order(&mut function.depends_on);
    }

    // The raw fetches order by OID; ordering by name is what callers see, and a
    // stable sort keeps overloads of one name in creation order.
    converted
        .objects
        .sort_by(|(_, a), (_, b)| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));

    Ok(converted)
}

/// A parameter, resolved: what the logical struct carries and the dependency the
/// parameter's type creates.
struct ConvertedParameter {
    param: FunctionParam,
    dependency: Option<DbObjectId>,
}

/// The parameters of each routine, in declaration order, keyed by the routine's
/// OID.
fn parameters_by_function(
    raw: &RawFunctions,
    shared: &SharedCatalog,
) -> BTreeMap<u32, Vec<ConvertedParameter>> {
    let mut by_function: BTreeMap<u32, Vec<ConvertedParameter>> = BTreeMap::new();

    for row in &raw.parameters {
        let resolved = shared.resolve_type(row.type_oid);

        // A user-defined type is rendered schema-qualified; a built-in or an
        // extension-provided one keeps the server's rendering (extension types
        // are resolved through the extension's schema, not qualified by pgmt).
        let data_type = match &resolved {
            Some(t) if t.extension.is_none() && t.schema.is_some_and(|s| !is_system_schema(s)) => {
                let base = format!(
                    "{}.{}",
                    quote_ident(t.schema.unwrap_or_default()),
                    quote_ident(t.name)
                );
                if t.is_array {
                    format!("{}[]", base)
                } else {
                    base
                }
            }
            _ => row.formatted_type.clone(),
        };

        by_function
            .entry(row.function_oid.0)
            .or_default()
            .push(ConvertedParameter {
                param: FunctionParam {
                    name: row.name.clone().filter(|name| !name.is_empty()),
                    data_type,
                    mode: row.mode.as_deref().map(parameter_mode),
                },
                dependency: resolved.as_ref().and_then(|t| t.dependency()),
            });
    }

    by_function
}

/// The `pg_proc.proargmodes` code, spelled the way `CREATE FUNCTION` spells it.
fn parameter_mode(mode: &str) -> String {
    match mode {
        "o" => "OUT".to_string(),
        "b" => "INOUT".to_string(),
        "v" => "VARIADIC".to_string(),
        "t" => "TABLE".to_string(),
        _ => "IN".to_string(),
    }
}

async fn fetch_functions(conn: &mut PgConnection) -> Result<Vec<RawFunction>> {
    // Aggregates are their own object kind, reconstructed from `pg_aggregate`;
    // `pg_get_functiondef` cannot render them at all.
    //
    // `renderable` is the two exclusions the converter drops a routine for,
    // spelled in SQL because `sqlx::query!` takes a literal and cannot
    // interpolate `exclusion::sql`: the system-schema test mirrors
    // `not_a_system_namespace`, the `pg_depend` test mirrors
    // `not_extension_owned('pg_proc', ...)`. The row still has to arrive for the
    // converter to account for its exclusion, but the three server-side
    // renderings below are the most expensive thing in the whole load and
    // nothing reads them for a row that will be dropped. On a database carrying
    // a large extension — PostGIS alone declares over a thousand routines —
    // rendering them is the difference between a load that takes a second and
    // one that does not. The two spellings must stay in step: a routine this
    // predicate skips and the converter then keeps would be rendered as an
    // empty `CREATE`, which `convert` refuses.
    //
    // Extension ownership is a join against the `pg_depend` rows rather than a
    // correlated `NOT EXISTS`, because the planner charges a correlated subplan
    // per row without knowing the `AND` short-circuits: the estimate crosses
    // `jit_above_cost` and the query then pays tens of milliseconds compiling a
    // plan for work it skips, cancelling out the saving.
    let rows = sqlx::query!(
        r#"
        SELECT
            base.oid AS "oid!",
            base.namespace AS "namespace!",
            base.name AS "name!",
            base.prokind AS "prokind!",
            CASE WHEN base.renderable THEN
                pg_catalog.pg_get_function_identity_arguments(base.oid)
            END AS "arguments?",
            CASE WHEN base.renderable THEN
                pg_catalog.pg_get_functiondef(base.oid)
            END AS "definition?",
            CASE WHEN base.renderable THEN
                pg_catalog.pg_get_function_result(base.oid)
            END AS "return_type?",
            base.return_type_oid AS "return_type_oid!",
            base.language AS "language!",
            base.volatility AS "volatility!",
            base.is_strict AS "is_strict!",
            base.security_definer AS "security_definer!",
            base.num_args AS "num_args!",
            base.num_defaults AS "num_defaults!"
        FROM (
            SELECT
                p.oid AS oid,
                p.pronamespace AS namespace,
                p.proname AS name,
                p.prokind::text AS prokind,
                p.prorettype AS return_type_oid,
                l.lanname AS language,
                p.provolatile::text AS volatility,
                p.proisstrict AS is_strict,
                p.prosecdef AS security_definer,
                p.pronargs AS num_args,
                p.pronargdefaults AS num_defaults,
                (
                    n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                    AND n.nspname NOT LIKE 'pg_temp_%'
                    AND n.nspname NOT LIKE 'pg_toast_temp_%'
                    AND ext.objid IS NULL
                ) AS renderable
            FROM pg_proc p
            JOIN pg_language l ON p.prolang = l.oid
            JOIN pg_namespace n ON p.pronamespace = n.oid
            LEFT JOIN (
                SELECT DISTINCT dep.objid
                FROM pg_depend dep
                WHERE dep.classid = 'pg_proc'::regclass
                  AND dep.refclassid = 'pg_extension'::regclass
                  AND dep.deptype = 'e'
            ) ext ON ext.objid = p.oid
            WHERE p.prokind != 'a'
              AND p.oid >= $1
        ) base
        ORDER BY base.oid
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawFunction {
            oid: row.oid,
            namespace: row.namespace,
            name: row.name,
            prokind: row.prokind,
            arguments: row.arguments,
            definition: row.definition,
            return_type: row.return_type,
            return_type_oid: row.return_type_oid,
            language: row.language,
            volatility: row.volatility,
            is_strict: row.is_strict,
            security_definer: row.security_definer,
            num_args: row.num_args,
            num_defaults: row.num_defaults,
        })
        .collect())
}

async fn fetch_parameters(conn: &mut PgConnection) -> Result<Vec<RawFunctionParameter>> {
    // `proargtypes` holds the input parameters, in declaration order; the names
    // and modes are positional arrays alongside it, both subscripted from 1 the
    // way `WITH ORDINALITY` counts.
    let rows = sqlx::query!(
        r#"
        SELECT
            p.oid AS "function_oid!",
            param_types.ordinal AS "ordinal!",
            param_types.type_oid AS "type_oid!",
            pg_catalog.format_type(param_types.type_oid, NULL) AS "formatted_type!",
            p.proargnames[param_types.ordinal] AS "name?",
            p.proargmodes[param_types.ordinal]::text AS "mode?"
        FROM pg_proc p
        CROSS JOIN LATERAL unnest(p.proargtypes) WITH ORDINALITY AS param_types(type_oid, ordinal)
        WHERE p.prokind != 'a'
          AND p.oid >= $1
        ORDER BY p.oid, param_types.ordinal
        "#,
        FIRST_USER_OID
    )
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| RawFunctionParameter {
            function_oid: row.function_oid,
            type_oid: row.type_oid,
            formatted_type: row.formatted_type,
            name: row.name,
            mode: row.mode,
        })
        .collect())
}
