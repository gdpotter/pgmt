//! Which column type changes PostgreSQL makes by itself.

use crate::catalog::Catalog;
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
}

impl<'a> Conversions<'a> {
    pub fn new(old: &'a Catalog, new: &'a Catalog) -> Self {
        let domains = old.domains.iter().chain(&new.domains);
        Self {
            casts: &old.conversions,
            domains: domains
                .map(|domain| {
                    let id: DbObjectId = domain.id();
                    (object_reference(&id), domain.base_type.as_str())
                })
                .collect(),
        }
    }

    pub fn needs_using(&self, old: &str, new: &str) -> bool {
        let (old, new) = (self.plain(old), self.plain(new));
        if let (Some(old), Some(new)) = (old.strip_suffix("[]"), new.strip_suffix("[]")) {
            return self.needs_using(old, new);
        }
        // Anything can be stored as one of these, as its text.
        let is_string = ["text", "character varying", "character", "name"].contains(&new.as_str());
        old != new && !is_string && !self.casts.contains(&(old, new))
    }

    /// A type without its modifiers, and the base type of a domain.
    fn plain(&self, data_type: &str) -> String {
        if let Some(base) = self.domains.get(data_type) {
            return self.plain(base);
        }
        // A quoted name can have a parenthesis in it.
        match (data_type.split_once('('), data_type.split_once(')')) {
            (Some((name, _)), Some((_, rest))) if !data_type.starts_with('"') => {
                format!("{name}{rest}")
            }
            _ => data_type.to_string(),
        }
    }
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
        let conversions = Conversions::new(&catalog, &catalog);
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
}
