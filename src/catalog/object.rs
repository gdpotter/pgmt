//! What every object in a catalog can say about itself.
//!
//! [`crate::catalog::Catalog::objects`] lists the objects as this trait, so code
//! that treats them all alike doesn't list the kinds itself.

use crate::catalog::aggregate::Aggregate;
use crate::catalog::cast::Cast;
use crate::catalog::collation::Collation;
use crate::catalog::constraint::Constraint;
use crate::catalog::custom_type::CustomType;
use crate::catalog::domain::Domain;
use crate::catalog::extension::Extension;
use crate::catalog::function::Function;
use crate::catalog::id::{DbObjectId, DependsOn};
use crate::catalog::index::Index;
use crate::catalog::operator::Operator;
use crate::catalog::policy::Policy;
use crate::catalog::schema::Schema;
use crate::catalog::sequence::Sequence;
use crate::catalog::table::Table;
use crate::catalog::target::AttrTarget;
use crate::catalog::triggers::Trigger;
use crate::catalog::view::View;

/// An object that is created and dropped on its own. That is all of them but
/// grants, which only exist on another object.
///
/// Comments are part of the trait because PostgreSQL keeps them apart from the
/// object's definition, and a DROP discards them.
pub trait CatalogObject: DependsOn {
    fn own_comment(&self) -> Option<String>;

    /// Comments on sub-objects (table/view columns, composite type attributes).
    /// Default: none — override for objects with commentable sub-objects.
    fn sub_comments(&self) -> Vec<(AttrTarget, Option<String>)> {
        Vec::new()
    }

    /// Every comment target this object owns: itself, then each sub-object.
    /// This is the list a recreate must re-state and an in-place change diffs.
    fn comment_targets(&self) -> Vec<(AttrTarget, Option<String>)> {
        let mut targets = vec![(AttrTarget::object(self.id()), self.own_comment())];
        targets.extend(self.sub_comments());
        targets
    }

    /// The comments the server attaches when this object is created, before
    /// any `COMMENT` runs; a target absent here starts with none. Default:
    /// none at all.
    fn created_comment_targets(&self) -> Vec<(AttrTarget, Option<String>)> {
        Vec::new()
    }
}

impl CatalogObject for View {
    fn own_comment(&self) -> Option<String> {
        self.comment.clone()
    }

    fn sub_comments(&self) -> Vec<(AttrTarget, Option<String>)> {
        let id = self.id();
        self.columns
            .iter()
            .map(|c| {
                (
                    AttrTarget::column(id.clone(), c.name.clone()),
                    c.comment.clone(),
                )
            })
            .collect()
    }
}

impl CatalogObject for Table {
    fn own_comment(&self) -> Option<String> {
        self.comment.clone()
    }

    fn sub_comments(&self) -> Vec<(AttrTarget, Option<String>)> {
        let id = self.id();
        let mut subs: Vec<(AttrTarget, Option<String>)> = self
            .columns
            .iter()
            .map(|c| {
                (
                    AttrTarget::column(id.clone(), c.name.clone()),
                    c.comment.clone(),
                )
            })
            .collect();
        // The primary-key comment is a CONSTRAINT comment carried on the table:
        // PKs are not separate Constraint objects (see constraint.rs's fetch
        // filter), so the table owns it.
        if let Some(pk) = &self.primary_key {
            subs.push((
                AttrTarget::object(DbObjectId::Constraint {
                    schema: self.schema.clone(),
                    table: self.name.clone(),
                    name: pk.name.clone(),
                }),
                pk.comment.clone(),
            ));
        }
        subs
    }
}

impl CatalogObject for CustomType {
    fn own_comment(&self) -> Option<String> {
        self.comment.clone()
    }

    fn sub_comments(&self) -> Vec<(AttrTarget, Option<String>)> {
        let id = self.id();
        self.composite_attributes
            .iter()
            .map(|a| {
                (
                    AttrTarget::column(id.clone(), a.name.clone()),
                    a.comment.clone(),
                )
            })
            .collect()
    }
}

impl CatalogObject for Schema {
    fn own_comment(&self) -> Option<String> {
        // PostgreSQL seeds the public schema with this comment in new databases;
        // treat it as "no comment" so we don't emit a spurious
        // `COMMENT ON SCHEMA public IS NULL` when the user hasn't set one.
        if self.name == "public" && self.comment.as_deref() == Some("standard public schema") {
            None
        } else {
            self.comment.clone()
        }
    }
}

/// Objects whose only comment is their own (no commentable sub-objects).
macro_rules! impl_catalog_object {
    ($($t:ty),+ $(,)?) => {
        $(
            impl CatalogObject for $t {
                fn own_comment(&self) -> Option<String> {
                    self.comment.clone()
                }
            }
        )+
    };
}

impl_catalog_object!(
    Domain, Collation, Function, Aggregate, Operator, Cast, Sequence, Index, Constraint, Trigger,
    Policy,
);

impl CatalogObject for Extension {
    fn own_comment(&self) -> Option<String> {
        self.comment.clone()
    }

    fn created_comment_targets(&self) -> Vec<(AttrTarget, Option<String>)> {
        vec![(AttrTarget::object(self.id()), self.default_comment.clone())]
    }
}
