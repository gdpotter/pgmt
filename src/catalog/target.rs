//! A shared "attribute target": the thing a comment or grant attaches to.
//!
//! Both comments and grants point at either a whole object or a sub-object (a
//! column). `DbObjectId` is the pure identity; `AttrTarget` is the render target
//! that pairs an object identity with an optional sub-object. The keyword and
//! SQL reference are derived per-renderer (see `render::comment` and
//! `render::sql::grant`), since the same object renders differently in a COMMENT
//! vs a GRANT.

use super::id::{DbObjectId, ObjectName};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum SubObject {
    /// A column of a relation (table, view) or attribute of a composite type.
    /// Keyed by name only — `attnum` is a physical coordinate that is not stable
    /// across databases, so it never enters the model.
    Column { name: String },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AttrTarget {
    pub object: DbObjectId,
    pub sub: Option<SubObject>,
}

impl AttrTarget {
    /// Target a whole object.
    pub fn object(object: DbObjectId) -> Self {
        Self { object, sub: None }
    }

    /// Target a column/attribute of a relation or composite type. `parent` is
    /// the owning object's id (table, view, or type).
    pub fn column(parent: DbObjectId, name: impl Into<String>) -> Self {
        Self {
            object: parent,
            sub: Some(SubObject::Column { name: name.into() }),
        }
    }

    /// Whether the two are the same thing, or one is part of the other.
    pub fn overlaps(&self, other: &AttrTarget) -> bool {
        self.object == other.object
            && (self.sub.is_none() || other.sub.is_none() || self.sub == other.sub)
    }

    /// The identity this target depends on / orders after. Column targets
    /// resolve to their parent object (the column lives inside it).
    pub fn db_object_id(&self) -> DbObjectId {
        self.object.clone()
    }

    // The following accessors are part of the public API and exercised by the
    // integration test crate; the binary target re-declares the modules and so
    // does not see that usage (matching the project's existing dead_code allows).

    /// The owning object's schema (empty for schema-less objects).
    pub fn schema(&self) -> String {
        self.schema_and_name().0
    }

    /// The owning object's own name.
    #[allow(dead_code)]
    pub fn name(&self) -> String {
        self.schema_and_name().1
    }

    /// The column name, if this targets a column/attribute.
    pub fn column_name(&self) -> Option<&str> {
        match &self.sub {
            Some(SubObject::Column { name }) => Some(name.as_str()),
            None => None,
        }
    }

    /// The table the object is on, if it is a constraint, trigger or policy.
    #[allow(dead_code)]
    pub fn table(&self) -> Option<&str> {
        match self.object.object_name() {
            ObjectName::OnTable { table, .. } => Some(table),
            _ => None,
        }
    }

    /// The (schema, name) of the owning object. A column target reports its
    /// relation. The schema is empty for an object that isn't in one.
    pub fn schema_and_name(&self) -> (String, String) {
        let schema = self.object.schema().unwrap_or_default();
        (schema.to_string(), self.object.name())
    }
}
