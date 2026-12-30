//! The logical view: what a view is once names are resolved and OIDs are gone.
//!
//! A materialized view is one too, of another [`ViewKind`].
//!
//! Views are read through `catalog::raw::view`, which fetches the OID-keyed
//! rows and converts them into these structs.
use super::id::{DbObjectId, DependsOn};
use crate::catalog::dependency::Dependency;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ViewColumn {
    pub name: String,
    pub type_: Option<String>, // PostgreSQL doesn't always expose this directly
    pub comment: Option<String>,
}

/// `WITH [LOCAL | CASCADED] CHECK OPTION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckOption {
    Local,
    Cascaded,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ViewOptions {
    /// Run with the privileges of the user, not the owner. PostgreSQL 15 added it.
    pub security_invoker: bool,
    /// Keep a condition from running on rows that the view leaves out.
    pub security_barrier: bool,
    pub check_option: Option<CheckOption>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Materialized {
    /// `WITH (...)`, with those of its TOAST table as `toast.name`.
    pub storage_parameters: BTreeMap<String, String>,
    /// Whether it can be read. One created `WITH NO DATA` can't until it is
    /// refreshed. PostgreSQL doesn't record whether the rows are up to date.
    pub populated: bool,
}

/// What a view has beyond its query, which depends on whether it is materialized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViewKind {
    Plain(ViewOptions),
    Materialized(Materialized),
}

#[derive(Debug, Clone)]
pub struct View {
    pub schema: String,
    pub name: String,
    pub definition: String, // raw `SELECT …`
    pub columns: Vec<ViewColumn>,
    pub comment: Option<String>,
    pub kind: ViewKind,
    pub depends_on: Vec<Dependency>, // populated from pg_depend
}

impl View {
    pub fn is_materialized(&self) -> bool {
        matches!(self.kind, ViewKind::Materialized(_))
    }

    pub fn id(&self) -> DbObjectId {
        let (schema, name) = (self.schema.clone(), self.name.clone());
        match self.kind {
            ViewKind::Plain(_) => DbObjectId::View { schema, name },
            ViewKind::Materialized(_) => DbObjectId::MaterializedView { schema, name },
        }
    }
}

impl DependsOn for View {
    fn id(&self) -> DbObjectId {
        self.id()
    }

    fn depends_on(&self) -> &[Dependency] {
        &self.depends_on
    }
}
