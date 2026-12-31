//! Which column type changes PostgreSQL makes by itself.

use crate::catalog::Catalog;
use crate::catalog::custom_type::TypeKind;
use crate::catalog::dependency::Dependency;
use crate::catalog::id::DbObjectId;
use crate::render::object_reference;
use std::collections::{BTreeMap, BTreeSet};

/// The conversions that PostgreSQL applies when it stores a value, which are the
/// ones it applies when a column changes type. Any other needs a `USING`.
///
/// `USING` isn't written when it isn't needed. An explicit cast to
/// `varchar(10)` cuts off what doesn't fit, and storing the value is an error.
pub(super) struct Conversions<'a> {
    casts: &'a BTreeSet<(String, String)>,
    /// The base type of each domain, by the domain's name in a column.
    domains: BTreeMap<String, &'a str>,
    /// The enums, by their [`unquoted`] name.
    enums: BTreeMap<String, DbObjectId>,
    /// What each cast in the schema files or the database is between.
    user_casts: Vec<&'a [Dependency]>,
}

/// The types that anything can be stored as, as its text.
const STRINGS: [&str; 5] = ["text", "character varying", "character", "bpchar", "name"];

impl<'a> Conversions<'a> {
    /// `kept` is `old` without what is dropped before a column changes. A cast can
    /// be one of those. The column's old type can't, since the column still uses
    /// it, but it is missing from `kept` if the migration drops it afterwards.
    pub fn new(old: &'a Catalog, kept: &'a Catalog, new: &'a Catalog) -> Self {
        let domains = old.domains.iter().chain(&new.domains);
        let types = old.types.iter().chain(&new.types);
        let user_casts = kept.casts.iter().chain(&new.casts);
        Self {
            casts: &old.conversions,
            domains: domains
                .map(|domain| {
                    let id: DbObjectId = domain.id();
                    (object_reference(&id), domain.base_type.as_str())
                })
                .collect(),
            enums: types
                .filter(|t| t.kind == TypeKind::Enum)
                .map(|t| (unquoted(&object_reference(&t.id())), t.id()))
                .collect(),
            user_casts: user_casts.map(|cast| cast.depends_on.as_slice()).collect(),
        }
    }

    /// What to cast the values to in a `USING`, or `None` if it isn't needed.
    ///
    /// The cast leaves out a length. An explicit cast to `varchar(3)[]` cuts off
    /// what doesn't fit; storing the value in the column afterwards is an error.
    pub fn using(&self, old: &str, new: &str) -> Option<String> {
        let (source, target) = (self.plain(old), self.plain(new));
        let (from, to) = (element(&source), element(&target));
        let brackets = &target[to.len()..];
        if self.only_through_text(from, to) {
            return Some(format!("text{brackets}::{new}"));
        }
        if !self.needs_using(old, new) {
            return None;
        }
        if target == self.resolved(new) {
            return Some(new.to_string());
        }
        Some(match to {
            // Without a length these are one character and one bit long.
            "character" => format!("bpchar{brackets}"),
            "bit" if STRINGS.contains(&from) => format!("bit varying{brackets}"),
            // An integer can be cast to `bit(n)` and not to `bit varying`.
            "bit" => new.to_string(),
            _ => target,
        })
    }

    /// Two enums have no cast between them, unless the user created one.
    fn only_through_text(&self, old: &str, new: &str) -> bool {
        let (Some(old), Some(new)) = (
            self.enums.get(&unquoted(old)),
            self.enums.get(&unquoted(new)),
        ) else {
            return false;
        };
        let is_between = |cast: &&[Dependency]| {
            let uses = |id: &DbObjectId| cast.iter().any(|d| d.on.object == *id);
            uses(old) && uses(new)
        };
        old != new && !self.user_casts.iter().any(is_between)
    }

    fn needs_using(&self, old: &str, new: &str) -> bool {
        let (old, new) = (self.plain(old), self.plain(new));
        if let (Some(old), Some(new)) = (old.strip_suffix("[]"), new.strip_suffix("[]")) {
            return self.needs_using(old, new);
        }
        let is_string = STRINGS.contains(&new.as_str());
        old != new && !is_string && !self.casts.contains(&(old, new))
    }

    /// A type without its modifiers, and the base type of a domain.
    fn plain(&self, data_type: &str) -> String {
        let resolved = self.resolved(data_type);
        // A quoted name can have a parenthesis in it.
        match (resolved.split_once('('), resolved.split_once(')')) {
            (Some((name, _)), Some((_, rest))) if !resolved.starts_with('"') => {
                format!("{name}{rest}")
            }
            _ => resolved,
        }
    }

    /// The base type of a domain, and any other type as it is.
    fn resolved(&self, data_type: &str) -> String {
        if let Some(element) = data_type.strip_suffix("[]") {
            return format!("{}[]", self.resolved(element));
        }
        match self.domains.get(data_type) {
            Some(base) => self.resolved(base),
            None => data_type.to_string(),
        }
    }
}

/// A type's name in the one spelling that a column and a domain's base type
/// share: the server quotes the latter only if it has to, and leaves out `public`.
fn unquoted(name: &str) -> String {
    let name = name.replace('"', "");
    name.strip_prefix("public.").unwrap_or(&name).to_string()
}

/// The type of an array's elements, or the type itself if it isn't one.
fn element(data_type: &str) -> &str {
    data_type.strip_suffix("[]").unwrap_or(data_type)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_needs_using() {
        let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
        let mut catalog = Catalog::empty();
        catalog.conversions = BTreeSet::from([
            pair("integer", "bigint"),
            pair("text", "character varying"),
            pair("timestamp without time zone", "timestamp with time zone"),
        ]);
        let conversions = Conversions::new(&catalog, &catalog, &catalog);
        for (old, new) in [
            ("integer", "bigint"),
            ("integer[]", "bigint[]"),
            ("numeric(10,2)", "numeric(12,2)"),
            ("jsonb", "character varying(20)"),
            ("integer[]", "text[]"),
            ("integer[]", "text"),
            (
                "timestamp(3) without time zone",
                "timestamp(6) with time zone",
            ),
            (r#""s"."a(b)""#, r#""s"."a(b)""#),
        ] {
            assert!(!conversions.needs_using(old, new), "{old} to {new}");
        }
        for (old, new) in [
            ("text", "integer"),
            ("text[]", "integer[]"),
            ("text", "text[]"),
            ("text", r#""s"."status""#),
            (r#""s"."a(b)""#, r#""s"."a(c)""#),
        ] {
            assert!(conversions.needs_using(old, new), "{old} to {new}");
        }
    }

    #[test]
    fn test_using_leaves_out_lengths() {
        let catalog = Catalog::empty();
        let conversions = Conversions::new(&catalog, &catalog, &catalog);
        for (old, new, cast) in [
            ("integer", "text", None),
            ("text", "numeric(4,1)", Some("numeric")),
            (
                "text",
                "character varying(3)[]",
                Some("character varying[]"),
            ),
            ("text", "character(3)[]", Some("bpchar[]")),
            ("text", "bit(3)", Some("bit varying")),
            ("text[]", "bit(3)[]", Some("bit varying[]")),
            ("integer", "bit(3)", Some("bit(3)")),
            (
                "text",
                "timestamp(3) with time zone",
                Some("timestamp with time zone"),
            ),
        ] {
            let using = conversions.using(old, new);
            assert_eq!(using.as_deref(), cast, "{old} to {new}");
        }
    }
}
