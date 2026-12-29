//! The logical view: what a view is once names are resolved and OIDs are gone.
//!
//! Views are read through `catalog::raw::view`, which fetches the OID-keyed
//! rows and converts them into these structs.
use super::id::{DbObjectId, DependsOn};
use crate::catalog::dependency::Dependency;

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

#[derive(Debug, Clone)]
pub struct View {
    pub schema: String,
    pub name: String,
    pub definition: String, // raw `SELECT …`
    pub columns: Vec<ViewColumn>,
    pub comment: Option<String>,
    pub options: ViewOptions,
    pub depends_on: Vec<Dependency>, // populated from pg_depend
}

impl View {
    pub fn id(&self) -> DbObjectId {
        DbObjectId::View {
            schema: self.schema.clone(),
            name: self.name.clone(),
        }
    }
}

impl DependsOn for View {
    fn id(&self) -> DbObjectId {
        DbObjectId::View {
            schema: self.schema.clone(),
            name: self.name.clone(),
        }
    }

    fn depends_on(&self) -> &[Dependency] {
        &self.depends_on
    }
}
