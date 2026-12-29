//! The logical schema: a namespace pgmt manages, and its comment.
//!
//! Loading lives in `catalog::raw::schema`, which converts the shared namespace
//! map into these.

use super::id::{DbObjectId, DependsOn};
use crate::catalog::dependency::Dependency;

#[derive(Debug, Clone)]
pub struct Schema {
    pub name: String,
    /// Comment on the schema.
    pub comment: Option<String>,
}

impl DependsOn for Schema {
    fn id(&self) -> DbObjectId {
        DbObjectId::Schema {
            name: self.name.clone(),
        }
    }

    fn depends_on(&self) -> &[Dependency] {
        &[]
    }
}
