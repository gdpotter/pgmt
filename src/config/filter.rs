use crate::catalog;
use crate::catalog::dependency::Hold;
use crate::catalog::id::DbObjectId;
use crate::catalog::target::AttrTarget;
use crate::config::types::{ObjectExclude, ObjectInclude, Objects, TrackingTable};
use glob::Pattern;
use std::collections::{BTreeMap, BTreeSet};

/// Object filter for determining which database objects pgmt should manage.
/// Schema files are the source of truth - what's in your files is what gets managed.
/// Use include/exclude patterns to control which schemas and tables are processed.
pub struct ObjectFilter {
    include: ObjectInclude,
    exclude: ObjectExclude,
    allow_extra_partitions: Vec<String>,
    tracking_table: TrackingTable,
}

impl ObjectFilter {
    /// Create a new object filter from configuration
    pub fn new(config: &Objects, tracking_table: &TrackingTable) -> Self {
        Self {
            include: config.include.clone(),
            exclude: config.exclude.clone(),
            allow_extra_partitions: config.allow_extra_partitions.clone(),
            tracking_table: tracking_table.clone(),
        }
    }

    /// The single definition of the managed universe for a configured project.
    /// Every command must build its filter here; `new` is for callers that
    /// don't have a full Config yet (init while composing one, unit tests).
    pub fn from_config(config: &crate::config::types::Config) -> Self {
        Self::new(&config.objects, &config.migration.tracking_table)
    }

    /// Check if a schema should be included
    pub fn should_include_schema(&self, schema_name: &str) -> bool {
        if self.matches_patterns(&self.exclude.schemas, schema_name) {
            return false;
        }

        // If include patterns are specified, schema must match one of them
        if !self.include.schemas.is_empty() {
            return self.matches_patterns(&self.include.schemas, schema_name);
        }

        true
    }

    /// Check if a table should be included
    pub fn should_include_table(&self, schema_name: &str, table_name: &str) -> bool {
        !self.is_excluded_table(schema_name, table_name) && self.is_included_table(table_name)
    }

    fn is_excluded_table(&self, schema_name: &str, table_name: &str) -> bool {
        self.is_pgmt_internal_table(schema_name, table_name)
            || !self.should_include_schema(schema_name)
            || self.matches_patterns(&self.exclude.tables, table_name)
    }

    /// If include patterns are specified, a table must match one of them.
    fn is_included_table(&self, table_name: &str) -> bool {
        self.include.tables.is_empty() || self.matches_patterns(&self.include.tables, table_name)
    }

    /// Whether to manage each partition. One goes with the table it is a partition
    /// of, unless it is excluded itself.
    fn included_partitions(&self, catalog: &catalog::Catalog) -> BTreeMap<(String, String), bool> {
        let partitions = catalog.tables.iter();
        let partitions = partitions.filter(|table| table.settings.partition_of.is_some());
        partitions
            .map(|table| {
                let mut tables = catalog.parents_of(&table.id());
                tables.push(table.id());
                let names: Vec<(&str, String)> = tables
                    .iter()
                    .filter_map(|id| Some((id.schema()?, id.name())))
                    .collect();
                let excluded = names.iter().any(|(s, t)| self.is_excluded_table(s, t));
                let included = names.iter().any(|(_, t)| self.is_included_table(t));
                let partition = (table.schema.clone(), table.name.clone());
                (partition, included && !excluded)
            })
            .collect()
    }

    /// A cast isn't in a schema. It is left out if every type and function of its
    /// own that it uses is in an excluded one.
    fn should_include_cast(&self, cast: &catalog::cast::Cast) -> bool {
        let schemas = cast.depends_on.iter().filter_map(|d| d.on.object.schema());
        let mut included = schemas.map(|schema| self.should_include_schema(schema));
        included
            .next()
            .is_none_or(|first| first || included.any(|other| other))
    }

    /// Check if this is a pgmt internal table (migration tracking, sections, etc.)
    /// These tables are infrastructure managed by pgmt itself, not part of the user's schema.
    pub fn is_pgmt_internal_table(&self, schema_name: &str, table_name: &str) -> bool {
        if schema_name != self.tracking_table.schema {
            return false;
        }

        // Every table `TrackingStore` addresses. A tracking table pgmt creates
        // but does not list here is reported as drift against schema files that
        // will never declare it, and `migrate diff` proposes dropping pgmt's own
        // bookkeeping.
        let internal_tables = [
            self.tracking_table.name.as_str(), // pgmt_migrations
            &format!("{}_sections", self.tracking_table.name), // pgmt_migrations_sections
            &format!("{}_modules", self.tracking_table.name), // pgmt_migrations_modules
        ];

        internal_tables.contains(&table_name)
    }

    /// Apply filter to a catalog, removing objects that shouldn't be managed
    /// based on include/exclude patterns. Schema files are the source of truth
    /// for what object types to manage (grants, triggers, extensions, etc.).
    ///
    /// This is the physical → managed conversion, and the only thing that
    /// produces a [`catalog::CatalogScope::Managed`] catalog.
    pub fn filter_catalog(&self, mut catalog: catalog::Catalog) -> catalog::Catalog {
        catalog.scope = catalog::CatalogScope::Managed;
        let partitions = self.included_partitions(&catalog);
        let should_include_table = |schema: &str, name: &str| {
            let partition = (schema.to_string(), name.to_string());
            match partitions.get(&partition) {
                Some(included) => *included,
                None => self.should_include_table(schema, name),
            }
        };

        // Destructured so that adding a kind of object fails to compile here
        // until it is filtered. One that isn't would look managed, and the next
        // migration would drop it from a schema the project excludes.
        let catalog::Catalog {
            scope: _,
            schemas,
            tables,
            views,
            types,
            domains,
            collations,
            functions,
            aggregates,
            operators,
            casts,
            sequences,
            indexes,
            constraints,
            triggers,
            policies,
            extensions,
            grants,
            forward_deps: _,
            reverse_deps: _,
            creation_order: _,
            unmanaged,
            conversions: _,
        } = &mut catalog;

        schemas.retain(|x| self.should_include_schema(&x.name));
        types.retain(|x| self.should_include_schema(&x.schema));
        domains.retain(|x| self.should_include_schema(&x.schema));
        collations.retain(|x| self.should_include_schema(&x.schema));
        functions.retain(|x| self.should_include_schema(&x.schema));
        aggregates.retain(|x| self.should_include_schema(&x.schema));
        operators.retain(|x| self.should_include_schema(&x.schema));
        sequences.retain(|x| self.should_include_schema(&x.schema));
        casts.retain(|x| self.should_include_cast(x));

        tables.retain(|x| should_include_table(&x.schema, &x.name));
        views.retain(|x| should_include_table(&x.schema, &x.name));
        indexes.retain(|x| should_include_table(&x.schema, &x.table_name));
        constraints.retain(|x| should_include_table(&x.schema, &x.table_name));
        triggers.retain(|x| should_include_table(&x.schema, &x.table_name));
        policies.retain(|x| should_include_table(&x.schema, &x.table_name));

        // Filter extensions by schema - platform extensions (e.g. installed by Supabase
        // in the `extensions` schema) should be excluded when the user doesn't manage
        // that schema. Users who need an extension should declare it in their schema files.
        extensions.retain(|x| self.should_include_schema(&x.schema));

        // A grant goes with the object it is on.
        grants.retain(|grant| match &grant.target.object {
            DbObjectId::Table { schema, name }
            | DbObjectId::View { schema, name }
            | DbObjectId::MaterializedView { schema, name } => should_include_table(schema, name),
            _ => self.should_include_schema(&grant.target.schema()),
        });

        unmanaged.retain(|x| match (&x.schema, &x.relation) {
            (Some(schema), Some(relation)) => should_include_table(schema, relation),
            (Some(schema), None) => self.should_include_schema(schema),
            (None, _) => true,
        });

        // Keep the dependency maps consistent with the filtered object set —
        // consumers like `pgmt debug dependencies` iterate them directly.
        let present = catalog.object_ids();
        catalog
            .forward_deps
            .retain(|id, _| catalog::Catalog::id_present_in(&present, id));
        catalog.rebuild_reverse_deps();
        for object in &mut catalog.unmanaged {
            object
                .needed_by
                .retain(|id| catalog::Catalog::id_present_in(&present, id));
        }

        catalog
    }

    /// A live database's catalog without the partitions it is allowed to have more
    /// of than the schema files, `desired`, do, and what is on them.
    pub fn without_extra_partitions(
        &self,
        live: catalog::Catalog,
        desired: &catalog::Catalog,
    ) -> catalog::Catalog {
        let desired = desired.object_ids();
        let is_extra = |table: &DbObjectId| {
            !desired.contains(table)
                && live.parents_of(table).iter().any(|parent| match parent {
                    DbObjectId::Table { name, .. } => {
                        self.matches_patterns(&self.allow_extra_partitions, name)
                    }
                    _ => false,
                })
        };
        let extra: BTreeSet<DbObjectId> = live
            .tables
            .iter()
            .map(|table| table.id())
            .filter(is_extra)
            .collect();
        if extra.is_empty() {
            return live;
        }
        let on_extra = live.forward_deps.iter().filter(|(_, uses)| {
            let mut whole = uses.iter().filter(|dependency| dependency.part.is_none());
            whole.any(|d| d.hold == Hold::GoesWith && extra.contains(&d.on.object))
        });
        let removed = on_extra
            .map(|(id, _)| id.clone())
            .chain(extra.iter().cloned())
            .map(AttrTarget::object)
            .collect();
        live.without(&removed)
    }

    /// Check if a name matches any of the glob patterns
    fn matches_patterns(&self, patterns: &[String], name: &str) -> bool {
        if patterns.is_empty() {
            return false;
        }

        patterns.iter().any(|pattern| {
            Pattern::new(pattern)
                .map(|p| p.matches(name))
                .unwrap_or(false)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_objects() -> Objects {
        Objects {
            allow_extra_partitions: vec![],
            include: ObjectInclude {
                schemas: vec!["public".to_string(), "app".to_string()],
                tables: vec!["users".to_string(), "posts".to_string()],
            },
            exclude: ObjectExclude {
                schemas: vec!["pg_*".to_string(), "information_schema".to_string()],
                tables: vec!["temp_*".to_string()],
            },
        }
    }

    fn create_test_tracking_table() -> TrackingTable {
        TrackingTable {
            schema: "public".to_string(),
            name: "pgmt_migrations".to_string(),
        }
    }

    #[test]
    fn test_schema_filtering() {
        let filter = ObjectFilter::new(&create_test_objects(), &create_test_tracking_table());

        // Should include specified schemas
        assert!(filter.should_include_schema("public"));
        assert!(filter.should_include_schema("app"));

        // Should exclude postgres system schemas
        assert!(!filter.should_include_schema("pg_catalog"));
        assert!(!filter.should_include_schema("information_schema"));

        // Should not include schemas not in the include list
        assert!(!filter.should_include_schema("other"));
    }

    #[test]
    fn test_table_filtering() {
        let filter = ObjectFilter::new(&create_test_objects(), &create_test_tracking_table());

        // Should include specified tables in included schemas
        assert!(filter.should_include_table("public", "users"));
        assert!(filter.should_include_table("app", "posts"));

        // Should exclude tables matching exclude patterns
        assert!(!filter.should_include_table("public", "temp_data"));

        // Should not include tables not in the include list
        assert!(!filter.should_include_table("public", "other_table"));

        // Should not include tables in excluded schemas
        assert!(!filter.should_include_table("pg_catalog", "pg_tables"));

        // Should not include migration table in declarative management
        assert!(!filter.should_include_table("public", "pgmt_migrations"));
    }

    #[test]
    fn test_pgmt_internal_tables() {
        let filter = ObjectFilter::new(&create_test_objects(), &create_test_tracking_table());

        // Main migrations table
        assert!(filter.is_pgmt_internal_table("public", "pgmt_migrations"));
        // Sections table
        assert!(filter.is_pgmt_internal_table("public", "pgmt_migrations_sections"));
        // Module subscription table
        assert!(filter.is_pgmt_internal_table("public", "pgmt_migrations_modules"));
        // Not internal - wrong schema
        assert!(!filter.is_pgmt_internal_table("other", "pgmt_migrations"));
        // Not internal - different table
        assert!(!filter.is_pgmt_internal_table("public", "users"));
    }

    #[test]
    fn test_empty_include_patterns() {
        let objects = Objects {
            allow_extra_partitions: vec![],
            include: ObjectInclude {
                schemas: vec![], // Empty means include all
                tables: vec![],
            },
            exclude: ObjectExclude {
                schemas: vec!["pg_*".to_string()],
                tables: vec!["temp_*".to_string()],
            },
        };

        let filter = ObjectFilter::new(&objects, &create_test_tracking_table());

        // Should include schemas not in exclude list
        assert!(filter.should_include_schema("public"));
        assert!(filter.should_include_schema("app"));

        // Should still exclude patterns
        assert!(!filter.should_include_schema("pg_catalog"));
    }

    #[test]
    fn test_migration_table_handling() {
        let tracking_table = TrackingTable {
            schema: "internal".to_string(),
            name: "migration_history".to_string(),
        };

        let objects = Objects {
            allow_extra_partitions: vec![],
            include: ObjectInclude {
                schemas: vec!["public".to_string()], // Note: doesn't include "internal"
                tables: vec!["users".to_string()],   // Note: doesn't include migration table
            },
            exclude: ObjectExclude {
                schemas: vec![],
                tables: vec![],
            },
        };

        let filter = ObjectFilter::new(&objects, &tracking_table);

        // Migration table should not be included in declarative management
        // Even though it's the migration table, it's managed imperatively
        assert!(!filter.should_include_table("internal", "migration_history"));
        assert!(filter.is_pgmt_internal_table("internal", "migration_history"));

        // Sections table should also be excluded
        assert!(!filter.should_include_table("internal", "migration_history_sections"));
        assert!(filter.is_pgmt_internal_table("internal", "migration_history_sections"));
        assert!(filter.is_pgmt_internal_table("internal", "migration_history_modules"));

        // Other tables in the same schema should not be included
        assert!(!filter.should_include_table("internal", "other_table"));

        // Regular filtering should still work for non-migration tables
        assert!(filter.should_include_table("public", "users"));
        assert!(!filter.should_include_table("public", "posts")); // not in include list
    }

    #[test]
    fn test_grant_filtering() {
        use crate::catalog::Catalog;
        use crate::catalog::grant::{Grant, GranteeType};
        use crate::catalog::target::AttrTarget;

        let objects = Objects {
            allow_extra_partitions: vec![],
            include: ObjectInclude {
                schemas: vec![],
                tables: vec![],
            },
            exclude: ObjectExclude {
                schemas: vec!["excluded_schema".to_string()],
                tables: vec!["excluded_table".to_string()],
            },
        };

        let filter = ObjectFilter::new(&objects, &create_test_tracking_table());

        // Helper to create a test grant
        let make_grant = |target: AttrTarget| Grant {
            grantee: GranteeType::Public,
            target,
            privileges: vec!["EXECUTE".to_string()],
            with_grant_option: false,
            depends_on: vec![],
            object_owner: "postgres".to_string(),
            is_default_acl: false,
        };

        let mut catalog = Catalog::empty();
        catalog.grants = vec![
            // Should be kept - public schema function
            make_grant(AttrTarget::object(DbObjectId::Function {
                schema: "public".into(),
                name: "my_func".into(),
                arguments: "".into(),
            })),
            // Should be filtered - excluded schema function
            make_grant(AttrTarget::object(DbObjectId::Function {
                schema: "excluded_schema".into(),
                name: "notify_watchers".into(),
                arguments: "".into(),
            })),
            // Should be filtered - excluded table
            make_grant(AttrTarget::object(DbObjectId::Table {
                schema: "public".into(),
                name: "excluded_table".into(),
            })),
            // Should be kept - non-excluded table
            make_grant(AttrTarget::object(DbObjectId::Table {
                schema: "public".into(),
                name: "users".into(),
            })),
            // Should be filtered - grant on excluded schema itself
            make_grant(AttrTarget::object(DbObjectId::Schema {
                name: "excluded_schema".into(),
            })),
            // Should be kept - grant on included schema
            make_grant(AttrTarget::object(DbObjectId::Schema {
                name: "public".into(),
            })),
        ];

        let filtered = filter.filter_catalog(catalog);

        // Should have 3 grants remaining: public function, users table, public schema
        assert_eq!(filtered.grants.len(), 3);

        // Verify the remaining grants are the correct ones
        let remaining_ids: Vec<String> = filtered.grants.iter().map(|g| g.id()).collect();
        assert!(
            remaining_ids
                .iter()
                .any(|id| id.contains("function:public.my_func"))
        );
        assert!(
            remaining_ids
                .iter()
                .any(|id| id.contains("table:public.users"))
        );
        assert!(remaining_ids.iter().any(|id| id.contains("schema:public")));

        // Verify excluded grants are not present
        assert!(
            !remaining_ids
                .iter()
                .any(|id| id.contains("excluded_schema"))
        );
        assert!(!remaining_ids.iter().any(|id| id.contains("excluded_table")));
    }
}

#[cfg(test)]
mod substrate_filter_tests {
    use super::*;
    use crate::catalog::Catalog;
    use crate::catalog::dependency::Dependency;
    use crate::catalog::extension::Extension;
    use crate::catalog::id::DbObjectId;
    use crate::catalog::schema::Schema;
    use crate::catalog::target::AttrTarget;

    /// Excluding a substrate schema must also drop its extensions, its entry
    /// in the dependency maps, and anything pointing at it — this is what the
    /// baseline command renders from.
    #[test]
    fn test_excluded_schema_drops_extension_and_dependency_entries() {
        let mut catalog = Catalog::empty();
        catalog.schemas = vec![
            Schema {
                name: "public".to_string(),
                comment: None,
            },
            Schema {
                name: "topology".to_string(),
                comment: Some("PostGIS Topology schema".to_string()),
            },
        ];
        catalog.extensions = vec![
            Extension {
                name: "postgis".to_string(),
                schema: "public".to_string(),
                version: "3.5".to_string(),
                relocatable: false,
                comment: None,
                default_comment: None,
                depends_on: vec![],
            },
            Extension {
                name: "postgis_topology".to_string(),
                schema: "topology".to_string(),
                version: "3.5".to_string(),
                relocatable: false,
                comment: None,
                default_comment: None,
                depends_on: vec![Dependency::on(DbObjectId::Schema {
                    name: "topology".to_string(),
                })],
            },
        ];
        catalog.forward_deps.insert(
            DbObjectId::Extension {
                name: "postgis_topology".to_string(),
            },
            vec![Dependency::on(DbObjectId::Schema {
                name: "topology".to_string(),
            })],
        );
        catalog.forward_deps.insert(
            DbObjectId::Extension {
                name: "postgis".to_string(),
            },
            vec![],
        );
        catalog.rebuild_reverse_deps();

        let objects = Objects {
            allow_extra_partitions: vec![],
            include: ObjectInclude::default(),
            exclude: ObjectExclude {
                schemas: vec!["topology".to_string()],
                tables: vec![],
            },
        };
        let filter = ObjectFilter::new(&objects, &TrackingTable::default());
        let filtered = filter.filter_catalog(catalog);

        assert_eq!(
            filtered.schemas.iter().map(|s| &s.name).collect::<Vec<_>>(),
            vec!["public"],
            "excluded schema must be dropped"
        );
        assert_eq!(
            filtered
                .extensions
                .iter()
                .map(|e| &e.name)
                .collect::<Vec<_>>(),
            vec!["postgis"],
            "extensions installed in excluded schemas must be dropped"
        );
        assert!(
            !filtered.forward_deps.contains_key(&DbObjectId::Extension {
                name: "postgis_topology".to_string()
            }),
            "dependency maps must not retain filtered objects"
        );
        assert!(
            !filtered
                .reverse_deps
                .contains_key(&AttrTarget::object(DbObjectId::Schema {
                    name: "topology".to_string()
                })),
            "reverse deps must be rebuilt after filtering"
        );
    }

    #[test]
    fn test_a_partition_goes_with_its_table() {
        let table = |name: &str, parent: Option<&str>| {
            let mut table = catalog::table::Table::new(
                "public".to_string(),
                name.to_string(),
                Vec::new(),
                None,
                Vec::new(),
            );
            table.settings.partition_of = parent.map(|parent| catalog::table::PartitionOf {
                schema: "public".to_string(),
                name: parent.to_string(),
                bound: "DEFAULT".to_string(),
            });
            table
        };
        let mut catalog = catalog::Catalog::empty();
        catalog.tables = vec![
            table("events", None),
            table("y2026", Some("events")),
            table("jan", Some("y2026")),
            table("users", None),
        ];
        let managed = |include: &[&str], exclude: &[&str]| -> Vec<String> {
            let patterns = |names: &[&str]| names.iter().map(|n| n.to_string()).collect();
            let objects = Objects {
                include: ObjectInclude {
                    schemas: Vec::new(),
                    tables: patterns(include),
                },
                exclude: ObjectExclude {
                    schemas: Vec::new(),
                    tables: patterns(exclude),
                },
                allow_extra_partitions: Vec::new(),
            };
            let filter = ObjectFilter::new(&objects, &TrackingTable::default());
            let filtered = filter.filter_catalog(catalog.clone());
            filtered.tables.into_iter().map(|t| t.name).collect()
        };
        assert_eq!(managed(&[], &["events"]), ["users"]);
        assert_eq!(managed(&["events"], &[]), ["events", "y2026", "jan"]);
        assert_eq!(managed(&["events"], &["jan"]), ["events", "y2026"]);
        assert_eq!(managed(&[], &["y2026"]), ["events", "users"]);
    }
}
