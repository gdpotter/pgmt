use anyhow::Result;
use dialoguer::{Confirm, MultiSelect};
use sqlx::PgPool;
use std::collections::BTreeMap;

use crate::catalog::Catalog;
use crate::catalog::id::{DbObjectId, DependsOn, plural_kind};
use crate::config::filter::ObjectFilter;
use crate::config::types::{ObjectInclude, Objects, TrackingTable};

/// Import schema from an existing database with interactive schema selection
pub async fn import_from_database(url: String) -> Result<Catalog> {
    tracing::debug!("Connecting to database...");

    // Connect directly to the source database
    let pool = PgPool::connect(&url)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to connect to database: {}", e))?;

    tracing::debug!("Connected successfully");
    tracing::debug!("Analyzing database schema...");

    // Load full catalog first to analyze available schemas
    // Physical-world load: the interactive schema selection below and
    // init's single filtering point scope the result.
    let full_catalog = Catalog::load_unfiltered(&pool)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to load database catalog: {}", e))?;

    pool.close().await;

    let total_objects = full_catalog.object_count();

    tracing::debug!(
        "Found {} schemas with {} total objects",
        full_catalog.schemas.len(),
        total_objects
    );

    // Show schema analysis and get user selection
    let selected_schemas = prompt_schema_selection(&full_catalog)?;

    tracing::debug!("Filtering catalog for selected schemas...");

    // Filter catalog to only include selected schemas
    let filtered_catalog = filter_catalog_by_schemas(full_catalog, &selected_schemas);

    let filtered_objects = filtered_catalog.object_count();

    tracing::debug!(
        "Filtered to {} objects from {} selected schemas",
        filtered_objects,
        selected_schemas.len()
    );

    Ok(filtered_catalog)
}

/// Prompt user to select which schemas to import
fn prompt_schema_selection(catalog: &Catalog) -> Result<Vec<String>> {
    if catalog.schemas.is_empty() {
        println!("📊 No user schemas found in database.");
        return Ok(vec![]);
    }

    let mut schemas: Vec<(String, BTreeMap<&'static str, usize>)> = Vec::new();
    for schema in &catalog.schemas {
        schemas.push((schema.name.clone(), kinds_in_schema(catalog, &schema.name)));
    }
    let total = |kinds: &BTreeMap<&str, usize>| kinds.values().sum::<usize>();
    // The busiest schemas first.
    schemas.sort_by_key(|(_, kinds)| std::cmp::Reverse(total(kinds)));

    let items: Vec<String> = schemas
        .iter()
        .map(|(name, kinds)| {
            let counts: Vec<String> = kinds
                .iter()
                .map(|(kind, count)| match count {
                    1 => format!("1 {kind}"),
                    _ => format!("{count} {}", plural_kind(kind)),
                })
                .collect();
            match counts.is_empty() {
                true => format!("{name} (empty)"),
                false => format!("{name} ({})", counts.join(", ")),
            }
        })
        .collect();

    // Default to selecting non-empty schemas
    let defaults: Vec<bool> = schemas.iter().map(|(_, kinds)| total(kinds) > 0).collect();

    println!("\n🎯 Select schemas to import (use Space to toggle, Enter to confirm):");
    let selections = MultiSelect::new()
        .with_prompt("Which schemas would you like to import?")
        .items(&items)
        .defaults(&defaults)
        .interact()?;

    if selections.is_empty() {
        println!("⚠️  No schemas selected for import.");
        let continue_anyway = Confirm::new()
            .with_prompt("Continue with empty schema directory?")
            .default(false)
            .interact()?;

        if !continue_anyway {
            return Err(anyhow::anyhow!("Import cancelled by user"));
        }
        return Ok(vec![]);
    }

    let selected_schemas: Vec<String> = selections.iter().map(|&i| schemas[i].0.clone()).collect();

    println!(
        "✅ Selected {} schema{} for import: {}",
        selected_schemas.len(),
        if selected_schemas.len() == 1 { "" } else { "s" },
        selected_schemas.join(", ")
    );

    Ok(selected_schemas)
}

/// How many objects of each kind a schema has. An extension counts towards the
/// schema it is installed in, and a grant towards that of the object it is on.
fn kinds_in_schema(catalog: &Catalog, schema: &str) -> BTreeMap<&'static str, usize> {
    let objects = catalog.objects().into_iter().map(|object| object.id());
    let objects = objects.filter(|id| !matches!(id, DbObjectId::Schema { .. }));
    let extensions = catalog.extensions.iter().filter(|e| e.schema == schema);
    let grants = catalog.grants.iter();
    let ids = objects
        .filter(|id| id.schema() == Some(schema))
        .chain(extensions.map(DependsOn::id))
        .chain(
            grants
                .filter(|g| g.target.schema() == schema)
                .map(DependsOn::id),
        );
    let mut counts = BTreeMap::new();
    for id in ids {
        *counts.entry(id.kind()).or_default() += 1;
    }
    counts
}

/// Filter catalog to only include objects from selected schemas
fn filter_catalog_by_schemas(catalog: Catalog, selected_schemas: &[String]) -> Catalog {
    if selected_schemas.is_empty() {
        return Catalog::empty();
    }
    let objects = Objects {
        include: ObjectInclude {
            // The filter takes patterns, and these are names.
            schemas: selected_schemas
                .iter()
                .map(|name| glob::Pattern::escape(name))
                .collect(),
            tables: Vec::new(),
        },
        ..Objects::default()
    };
    ObjectFilter::new(&objects, &TrackingTable::default()).filter_catalog(catalog)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{domain::Domain, schema::Schema, table::Table};

    #[test]
    fn test_kinds_in_schema() {
        let mut catalog = Catalog::empty();
        for (schema, table) in [("public", "a"), ("public", "b"), ("private", "c")] {
            catalog.tables.push(Table::new(
                schema.to_string(),
                table.to_string(),
                vec![],
                None,
                None,
                vec![],
            ));
        }
        catalog.schemas.push(Schema {
            name: "public".to_string(),
            comment: None,
        });
        assert_eq!(
            kinds_in_schema(&catalog, "public"),
            BTreeMap::from([("table", 2)])
        );
        assert_eq!(kinds_in_schema(&catalog, "other"), BTreeMap::new());
        assert_eq!(catalog.object_count(), 3);

        catalog.domains.push(Domain {
            schema: "other".to_string(),
            name: "email".to_string(),
            base_type: "text".to_string(),
            not_null: false,
            default: None,
            collation: None,
            check_constraints: vec![],
            comment: None,
            depends_on: vec![],
            type_depends_on: vec![],
            default_depends_on: vec![],
        });
        assert_eq!(
            kinds_in_schema(&catalog, "other"),
            BTreeMap::from([("domain", 1)])
        );
    }

    #[test]
    fn test_filter_catalog_by_schemas() {
        let mut catalog = Catalog::empty();

        // Add schemas
        catalog.schemas.push(Schema {
            name: "public".to_string(),
            comment: None,
        });
        catalog.schemas.push(Schema {
            name: "private".to_string(),
            comment: None,
        });

        // Add tables in different schemas
        catalog.tables.push(Table::new(
            "public".to_string(),
            "users".to_string(),
            vec![],
            None,
            None,
            vec![],
        ));
        catalog.tables.push(Table::new(
            "private".to_string(),
            "secrets".to_string(),
            vec![],
            None,
            None,
            vec![],
        ));

        // Filter to only include public schema
        let selected_schemas = vec!["public".to_string()];
        let filtered_catalog = filter_catalog_by_schemas(catalog, &selected_schemas);

        assert_eq!(filtered_catalog.schemas.len(), 1);
        assert_eq!(filtered_catalog.tables.len(), 1);
        assert_eq!(filtered_catalog.schemas[0].name, "public");
        assert_eq!(filtered_catalog.tables[0].name, "users");
    }

    #[test]
    fn test_filter_catalog_empty_selection() {
        let mut catalog = Catalog::empty();
        catalog.schemas.push(Schema {
            name: "public".to_string(),
            comment: None,
        });

        let selected_schemas: Vec<String> = vec![];
        let filtered_catalog = filter_catalog_by_schemas(catalog, &selected_schemas);

        assert_eq!(filtered_catalog.schemas.len(), 0);
    }
}
