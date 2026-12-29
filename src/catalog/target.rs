//! [`AttrTarget`]: the name of an object, or of one part of it.
//!
//! It says what a comment or grant is on, and what a dependency is on. The
//! keyword and SQL reference are derived per renderer (see `render::comment` and
//! `render::sql::grant`), since the same object renders differently in a COMMENT
//! and a GRANT.

use super::id::{DbObjectId, ObjectName};
use serde::{Serialize, Serializer};
use std::fmt;

/// A part of an object, for the parts that have no [`DbObjectId`] of their own.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SubObject {
    /// A column of a relation (table, view) or attribute of a composite type.
    /// Keyed by name only — `attnum` is a physical coordinate that is not stable
    /// across databases, so it never enters the model.
    Column { name: String },
    /// The DEFAULT of a table's column.
    ColumnDefault { column: String },
    /// The expression of a generated column. Unlike a DEFAULT, it can't be taken
    /// off the column and put back.
    GeneratedExpression { column: String },
    /// The DEFAULT of a domain.
    DomainDefault,
    /// A CHECK of a domain. One of a table is a [`DbObjectId::Constraint`].
    DomainCheck { name: String },
}

impl SubObject {
    /// The column this is, or is part of.
    pub fn column(&self) -> Option<&str> {
        match self {
            Self::Column { name: column }
            | Self::ColumnDefault { column }
            | Self::GeneratedExpression { column } => Some(column),
            Self::DomainDefault | Self::DomainCheck { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AttrTarget {
    pub object: DbObjectId,
    pub sub: Option<SubObject>,
}

impl From<DbObjectId> for AttrTarget {
    fn from(object: DbObjectId) -> Self {
        Self::object(object)
    }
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

    /// One part of `object`.
    pub fn part(object: DbObjectId, part: SubObject) -> Self {
        Self {
            object,
            sub: Some(part),
        }
    }

    /// What this is directly part of, or `None` for a whole object.
    pub fn parent(&self) -> Option<Self> {
        Some(match self.sub.as_ref()? {
            SubObject::ColumnDefault { column } | SubObject::GeneratedExpression { column } => {
                Self::column(self.object.clone(), column)
            }
            SubObject::Column { .. } | SubObject::DomainDefault | SubObject::DomainCheck { .. } => {
                Self::object(self.object.clone())
            }
        })
    }

    /// Whether the two are the same thing, or one is part of the other.
    pub fn overlaps(&self, other: &AttrTarget) -> bool {
        self.object == other.object && (self.is_within(other) || other.is_within(self))
    }

    fn is_within(&self, whole: &AttrTarget) -> bool {
        self == whole || self.parent().is_some_and(|parent| parent.is_within(whole))
    }

    /// What it is, as [`DbObjectId::kind`] says it for a whole object.
    pub fn kind(&self) -> &'static str {
        match &self.sub {
            None => self.object.kind(),
            Some(SubObject::Column { .. }) => "column",
            Some(SubObject::ColumnDefault { .. } | SubObject::DomainDefault) => "default",
            Some(SubObject::GeneratedExpression { .. }) => "generation expression",
            Some(SubObject::DomainCheck { .. }) => "constraint",
        }
    }

    /// The name to show for it, such as `app.users.email`.
    pub fn full_name(&self) -> String {
        let object = self.object.object_name();
        match &self.sub {
            None | Some(SubObject::DomainDefault) => object.to_string(),
            Some(
                SubObject::Column { name: part }
                | SubObject::ColumnDefault { column: part }
                | SubObject::GeneratedExpression { column: part }
                | SubObject::DomainCheck { name: part },
            ) => format!("{object}.{part}"),
        }
    }

    /// The identity this target depends on / orders after. Column targets
    /// resolve to their parent object (the column lives inside it).
    pub fn db_object_id(&self) -> DbObjectId {
        self.object.clone()
    }

    /// The owning object's schema (empty for schema-less objects).
    pub fn schema(&self) -> String {
        self.schema_and_name().0
    }

    /// The owning object's own name.
    pub fn name(&self) -> String {
        self.schema_and_name().1
    }

    /// The column name, if this targets a column/attribute.
    pub fn column_name(&self) -> Option<&str> {
        match &self.sub {
            Some(SubObject::Column { name }) => Some(name.as_str()),
            _ => None,
        }
    }

    /// The table the object is on, if it is a constraint, trigger or policy.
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

impl fmt::Display for AttrTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.sub {
            None => write!(f, "{}", self.object),
            Some(_) => write!(f, "{} {}", self.kind(), self.full_name()),
        }
    }
}

/// `pgmt debug dependencies --format json` prints this, so a change here changes
/// that output. A whole object is printed as its [`DbObjectId`].
impl Serialize for AttrTarget {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        #[serde(tag = "type")]
        enum Part<'a> {
            Column {
                schema: &'a str,
                table: &'a str,
                column: &'a str,
            },
            ColumnDefault {
                schema: &'a str,
                table: &'a str,
                column: &'a str,
            },
            GeneratedExpression {
                schema: &'a str,
                table: &'a str,
                column: &'a str,
            },
            DomainDefault {
                schema: &'a str,
                domain: &'a str,
            },
            DomainCheck {
                schema: &'a str,
                domain: &'a str,
                name: &'a str,
            },
        }

        let Some(sub) = &self.sub else {
            return self.object.serialize(serializer);
        };
        let (schema, owner) = self.schema_and_name();
        let (schema, owner) = (schema.as_str(), owner.as_str());
        match sub {
            SubObject::Column { name } => Part::Column {
                schema,
                table: owner,
                column: name,
            },
            SubObject::ColumnDefault { column } => Part::ColumnDefault {
                schema,
                table: owner,
                column,
            },
            SubObject::GeneratedExpression { column } => Part::GeneratedExpression {
                schema,
                table: owner,
                column,
            },
            SubObject::DomainDefault => Part::DomainDefault {
                schema,
                domain: owner,
            },
            SubObject::DomainCheck { name } => Part::DomainCheck {
                schema,
                domain: owner,
                name,
            },
        }
        .serialize(serializer)
    }
}
