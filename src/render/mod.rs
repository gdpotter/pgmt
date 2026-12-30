pub mod aggregate;
pub mod cast;
pub mod collation;
pub mod comment;
pub mod constraint;
pub mod domain;
pub mod extension;
pub mod function;
pub mod grant;
pub mod index;
pub mod materialized_view;
pub mod operator;
pub mod policy;
pub mod schema;
pub mod sequence;
pub mod sql;
pub mod table;
pub mod trigger;
pub mod types;
pub mod view;

use crate::catalog::id::{DbObjectId, ObjectName};

/// Trait for rendering SQL from operations
pub trait SqlRenderer {
    fn to_sql(&self) -> Vec<RenderedSql>;
    fn db_object_id(&self) -> DbObjectId;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Safety {
    Safe,
    Destructive,
}

/// What a statement needs from the transaction it runs in. Ordered from least
/// to most restrictive, so a step's requirement is the max over its statements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TxRequirement {
    /// Runs in a transaction alongside anything else.
    Transactional,
    /// Runs in a transaction, but statements that depend on it must run after
    /// that transaction commits: a new enum value is unusable until then.
    CommitBeforeDependents,
    /// Cannot run inside a transaction block, so it runs alone.
    NonTransactional,
}

#[derive(Debug, Clone)]
pub struct RenderedSql {
    pub safety: Safety,
    pub tx: TxRequirement,
    pub sql: String,
}

impl RenderedSql {
    pub fn new(sql: String) -> Self {
        Self {
            sql,
            safety: Safety::Safe,
            tx: TxRequirement::Transactional,
        }
    }
}

pub fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

pub fn escape_string(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// An object as it is written after its keyword in a statement about it, such as
/// `"app"."users"`, `"app"."f"(integer)` or `"name" ON "app"."users"`.
///
/// Arguments and a cast's types come from PostgreSQL already formatted.
pub fn object_reference(id: &DbObjectId) -> String {
    match id.object_name() {
        ObjectName::Global { name } => quote_ident(name),
        ObjectName::InSchema { schema, name } => {
            format!("{}.{}", quote_ident(schema), quote_ident(name))
        }
        ObjectName::Routine {
            schema,
            name,
            arguments,
        } => {
            // Only an aggregate can be over whole rows.
            let arguments = match id {
                DbObjectId::Aggregate { .. } if arguments.is_empty() => "*",
                _ => arguments,
            };
            format!("{}.{}({arguments})", quote_ident(schema), quote_ident(name))
        }
        ObjectName::Operator {
            schema,
            symbol,
            arguments,
        } => format!("{}.{symbol} ({arguments})", quote_ident(schema)),
        ObjectName::OnTable {
            schema,
            table,
            name,
        } => format!(
            "{} ON {}.{}",
            quote_ident(name),
            quote_ident(schema),
            quote_ident(table)
        ),
        cast @ ObjectName::Cast { .. } => cast.to_string(),
    }
}
