use serde::Serialize;
use std::fmt;

/// A globally unique identifier for any database object in pgmt.
///
/// `pgmt debug dependencies --format json` prints it as is, so renaming a
/// variant or field changes that output.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(tag = "type")]
pub enum DbObjectId {
    Schema {
        name: String,
    },

    Table {
        schema: String,
        name: String,
    },

    View {
        schema: String,
        name: String,
    },

    Type {
        schema: String,
        name: String,
    },
    Domain {
        schema: String,
        name: String,
    },
    Collation {
        schema: String,
        name: String,
    },
    Function {
        schema: String,
        name: String,
        arguments: String,
    },
    Procedure {
        schema: String,
        name: String,
        arguments: String,
    },
    Sequence {
        schema: String,
        name: String,
    },
    Index {
        schema: String,
        name: String,
    },
    Constraint {
        schema: String,
        table: String,
        name: String,
    },
    Grant {
        id: String, // Unique identifier: "grantee@object_type:object_name"
    },
    Trigger {
        schema: String,
        table: String,
        name: String,
    },
    Policy {
        schema: String,
        table: String,
        name: String,
    },
    Comment {
        object_id: Box<DbObjectId>, // The object being commented on
    },
    Extension {
        name: String,
    },
    Aggregate {
        schema: String,
        name: String,
        arguments: String,
    },
    /// A user-defined operator. `name` is the operator symbol (e.g. `===`);
    /// `arguments` is the canonical `"left, right"` operand-type string (with
    /// `NONE` for an absent operand on prefix operators), which is exactly the
    /// `(left, right)` form `DROP OPERATOR` / `COMMENT ON OPERATOR` require.
    Operator {
        schema: String,
        name: String,
        arguments: String,
    },
    /// A user-defined cast. Casts are not schema-scoped; their identity is the
    /// pair of (source type, target type), each a canonical `format_type` name.
    Cast {
        source: String,
        target: String,
    },
    /// Column-level dependency for BEGIN ATOMIC functions (PostgreSQL 14+)
    /// and other objects that have pg_depend entries with refobjsubid > 0
    Column {
        schema: String,
        table: String,
        column: String,
    },
}

/// The shape of an object's name: which parts PostgreSQL needs to find it.
///
/// Code that only needs a name, such as `COMMENT ON` and `GRANT`, handles these
/// few shapes rather than every kind of object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectName<'a> {
    /// `name`, not in any schema.
    Global { name: &'a str },
    /// `schema.name`
    InSchema { schema: &'a str, name: &'a str },
    /// `schema.name(arguments)`
    Routine {
        schema: &'a str,
        name: &'a str,
        arguments: &'a str,
    },
    /// `schema.symbol(left, right)`. The symbol is not an identifier, so it is
    /// never quoted.
    Operator {
        schema: &'a str,
        symbol: &'a str,
        arguments: &'a str,
    },
    /// `name` on the table `schema.table`
    OnTable {
        schema: &'a str,
        table: &'a str,
        name: &'a str,
    },
    /// `(source AS target)`
    Cast { source: &'a str, target: &'a str },
}

impl fmt::Display for ObjectName<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Global { name } => write!(f, "{name}"),
            Self::InSchema { schema, name } => write!(f, "{schema}.{name}"),
            Self::Routine {
                schema,
                name,
                arguments,
            }
            | Self::Operator {
                schema,
                symbol: name,
                arguments,
            } => write!(f, "{schema}.{name}({arguments})"),
            Self::OnTable {
                schema,
                table,
                name,
            } => write!(f, "{schema}.{table}.{name}"),
            Self::Cast { source, target } => write!(f, "({source} AS {target})"),
        }
    }
}

impl DbObjectId {
    /// The object's name. A comment has the name of the object it is on.
    pub fn object_name(&self) -> ObjectName<'_> {
        match self {
            Self::Schema { name } | Self::Extension { name } | Self::Grant { id: name } => {
                ObjectName::Global { name }
            }
            Self::Table { schema, name }
            | Self::View { schema, name }
            | Self::Type { schema, name }
            | Self::Domain { schema, name }
            | Self::Collation { schema, name }
            | Self::Sequence { schema, name }
            | Self::Index { schema, name } => ObjectName::InSchema { schema, name },
            Self::Function {
                schema,
                name,
                arguments,
            }
            | Self::Procedure {
                schema,
                name,
                arguments,
            }
            | Self::Aggregate {
                schema,
                name,
                arguments,
            } => ObjectName::Routine {
                schema,
                name,
                arguments,
            },
            Self::Operator {
                schema,
                name,
                arguments,
            } => ObjectName::Operator {
                schema,
                symbol: name,
                arguments,
            },
            Self::Constraint {
                schema,
                table,
                name,
            }
            | Self::Trigger {
                schema,
                table,
                name,
            }
            | Self::Policy {
                schema,
                table,
                name,
            }
            | Self::Column {
                schema,
                table,
                column: name,
            } => ObjectName::OnTable {
                schema,
                table,
                name,
            },
            Self::Cast { source, target } => ObjectName::Cast { source, target },
            Self::Comment { object_id } => object_id.object_name(),
        }
    }

    /// The object's schema. A schema is its own; extensions, casts and grants
    /// have none.
    pub fn schema(&self) -> Option<&str> {
        if let Self::Schema { name } = self {
            return Some(name);
        }
        if let Self::Comment { object_id } = self {
            return object_id.schema();
        }
        match self.object_name() {
            ObjectName::InSchema { schema, .. }
            | ObjectName::Routine { schema, .. }
            | ObjectName::Operator { schema, .. }
            | ObjectName::OnTable { schema, .. } => Some(schema),
            ObjectName::Global { .. } | ObjectName::Cast { .. } => None,
        }
    }

    /// The object's own name, without its schema, table or arguments.
    pub fn name(&self) -> String {
        match self.object_name() {
            ObjectName::Global { name }
            | ObjectName::InSchema { name, .. }
            | ObjectName::Routine { name, .. }
            | ObjectName::Operator { symbol: name, .. }
            | ObjectName::OnTable { name, .. } => name.to_string(),
            cast @ ObjectName::Cast { .. } => cast.to_string(),
        }
    }

    /// The object kind as a lowercase word, matching the leading word of the
    /// `Display` form. In capitals it is the kind's SQL keyword.
    ///
    /// This is a machine-readable name that consumers key on (`--format json`
    /// emits it), so a variant's word is part of the output contract: renaming
    /// one breaks every pipeline filtering on it. A `Comment` reports the kind
    /// it is on, prefixed, rather than the inner object's own kind.
    pub fn kind(&self) -> &'static str {
        match self {
            DbObjectId::Schema { .. } => "schema",
            DbObjectId::Table { .. } => "table",
            DbObjectId::View { .. } => "view",
            DbObjectId::Type { .. } => "type",
            DbObjectId::Domain { .. } => "domain",
            DbObjectId::Collation { .. } => "collation",
            DbObjectId::Function { .. } => "function",
            DbObjectId::Procedure { .. } => "procedure",
            DbObjectId::Sequence { .. } => "sequence",
            DbObjectId::Index { .. } => "index",
            DbObjectId::Constraint { .. } => "constraint",
            DbObjectId::Grant { .. } => "grant",
            DbObjectId::Trigger { .. } => "trigger",
            DbObjectId::Policy { .. } => "policy",
            DbObjectId::Extension { .. } => "extension",
            DbObjectId::Aggregate { .. } => "aggregate",
            DbObjectId::Operator { .. } => "operator",
            DbObjectId::Cast { .. } => "cast",
            DbObjectId::Column { .. } => "column",
            DbObjectId::Comment { .. } => "comment",
        }
    }
}

impl fmt::Display for DbObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Comment { object_id } => write!(f, "comment on {object_id}"),
            _ => write!(f, "{} {}", self.kind(), self.object_name()),
        }
    }
}

/// A [`DbObjectId::kind`] as a heading.
pub fn capitalize(kind: &str) -> String {
    let (initial, rest) = kind.split_at(1);
    format!("{}{rest}", initial.to_uppercase())
}

/// The plural of a [`DbObjectId::kind`].
pub fn plural_kind(kind: &str) -> String {
    match kind {
        "index" => "indexes".to_string(),
        "policy" => "policies".to_string(),
        _ => format!("{kind}s"),
    }
}

pub trait DependsOn {
    fn id(&self) -> DbObjectId;
    fn depends_on(&self) -> &[DbObjectId];
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schema_method() {
        // Schema variant returns its name as the schema
        assert_eq!(
            DbObjectId::Schema {
                name: "public".to_string()
            }
            .schema(),
            Some("public")
        );

        // Objects with schema field return that schema
        assert_eq!(
            DbObjectId::Table {
                schema: "app".to_string(),
                name: "users".to_string()
            }
            .schema(),
            Some("app")
        );

        assert_eq!(
            DbObjectId::Function {
                schema: "utils".to_string(),
                name: "calculate".to_string(),
                arguments: "integer".to_string()
            }
            .schema(),
            Some("utils")
        );

        // Grant and Extension return None (no schema)
        assert_eq!(
            DbObjectId::Grant {
                id: "user@table:public.users".to_string()
            }
            .schema(),
            None
        );

        assert_eq!(
            DbObjectId::Extension {
                name: "pgcrypto".to_string()
            }
            .schema(),
            None
        );

        // Comment delegates to inner object
        assert_eq!(
            DbObjectId::Comment {
                object_id: Box::new(DbObjectId::Table {
                    schema: "test".to_string(),
                    name: "items".to_string()
                })
            }
            .schema(),
            Some("test")
        );

        // Column returns its schema
        assert_eq!(
            DbObjectId::Column {
                schema: "app".to_string(),
                table: "users".to_string(),
                column: "email".to_string()
            }
            .schema(),
            Some("app")
        );
    }

    #[test]
    fn test_display() {
        assert_eq!(
            DbObjectId::Schema {
                name: "public".into()
            }
            .to_string(),
            "schema public"
        );
        assert_eq!(
            DbObjectId::Table {
                schema: "public".into(),
                name: "users".into()
            }
            .to_string(),
            "table public.users"
        );
        assert_eq!(
            DbObjectId::View {
                schema: "public".into(),
                name: "user_rankings".into()
            }
            .to_string(),
            "view public.user_rankings"
        );
        assert_eq!(
            DbObjectId::Type {
                schema: "public".into(),
                name: "status".into()
            }
            .to_string(),
            "type public.status"
        );
        assert_eq!(
            DbObjectId::Domain {
                schema: "public".into(),
                name: "email".into()
            }
            .to_string(),
            "domain public.email"
        );
        assert_eq!(
            DbObjectId::Function {
                schema: "public".into(),
                name: "calculate_score".into(),
                arguments: "integer".into()
            }
            .to_string(),
            "function public.calculate_score(integer)"
        );
        assert_eq!(
            DbObjectId::Sequence {
                schema: "public".into(),
                name: "users_id_seq".into()
            }
            .to_string(),
            "sequence public.users_id_seq"
        );
        assert_eq!(
            DbObjectId::Index {
                schema: "public".into(),
                name: "users_pkey".into()
            }
            .to_string(),
            "index public.users_pkey"
        );
        assert_eq!(
            DbObjectId::Constraint {
                schema: "public".into(),
                table: "orders".into(),
                name: "orders_user_fk".into()
            }
            .to_string(),
            "constraint public.orders.orders_user_fk"
        );
        assert_eq!(
            DbObjectId::Grant {
                id: "reader@table:public.users".into()
            }
            .to_string(),
            "grant reader@table:public.users"
        );
        assert_eq!(
            DbObjectId::Trigger {
                schema: "public".into(),
                table: "users".into(),
                name: "audit_trigger".into()
            }
            .to_string(),
            "trigger public.users.audit_trigger"
        );
        assert_eq!(
            DbObjectId::Policy {
                schema: "public".into(),
                table: "users".into(),
                name: "user_isolation".into()
            }
            .to_string(),
            "policy public.users.user_isolation"
        );
        assert_eq!(
            DbObjectId::Comment {
                object_id: Box::new(DbObjectId::Table {
                    schema: "public".into(),
                    name: "users".into()
                })
            }
            .to_string(),
            "comment on table public.users"
        );
        assert_eq!(
            DbObjectId::Extension {
                name: "pgcrypto".into()
            }
            .to_string(),
            "extension pgcrypto"
        );
        assert_eq!(
            DbObjectId::Aggregate {
                schema: "public".into(),
                name: "array_agg".into(),
                arguments: "integer".into()
            }
            .to_string(),
            "aggregate public.array_agg(integer)"
        );
        assert_eq!(
            DbObjectId::Column {
                schema: "public".into(),
                table: "users".into(),
                column: "email".into()
            }
            .to_string(),
            "column public.users.email"
        );
    }
}
