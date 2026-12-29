//! Debug commands for troubleshooting schema dependencies
//!
//! This module provides commands to inspect and debug dependency tracking,
//! particularly useful when `-- require:` file dependencies aren't ordering
//! things as expected.

use anyhow::Result;
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::Path;
use tracing::debug;

use crate::catalog::id::{DbObjectId, capitalize};
use crate::catalog::target::AttrTarget;
use crate::config::Config;
use crate::db::cleaner;
use crate::db::connection::connect_with_retry;
use crate::db::schema_processor::{SchemaProcessor, SchemaProcessorConfig};
use crate::schema_ops::apply_roles_file;

/// Output format for debug commands
#[derive(Debug, Clone, PartialEq)]
pub enum OutputFormat {
    Json,
    Text,
}

/// Information about a single object's dependencies
#[derive(Debug, Serialize)]
pub struct ObjectDependencyInfo {
    pub id: DbObjectId,
    pub source_file: Option<String>,
    pub intrinsic_dependencies: Vec<AttrTarget>,
    pub augmented_dependencies: Vec<AttrTarget>,
    pub all_dependencies: Vec<AttrTarget>,
}

/// Complete dependency report
#[derive(Debug, Serialize)]
pub struct DependencyReport {
    pub objects: Vec<ObjectDependencyInfo>,
    pub file_mappings: BTreeMap<String, Vec<DbObjectId>>,
    pub file_dependencies: BTreeMap<String, Vec<String>>,
}

/// Debug dependencies command - shows intrinsic vs augmented dependencies
pub async fn cmd_debug_dependencies(
    config: &Config,
    root_dir: &Path,
    format: OutputFormat,
    object_filter: Option<&str>,
    shadow: &crate::config::ShadowDatabase,
) -> Result<()> {
    debug!("Loading schema files into shadow database for dependency analysis");

    // Connect to shadow database
    let shadow_url = shadow.get_connection_string().await?;
    let shadow_pool = connect_with_retry(&shadow_url).await?;

    // Clean the database first
    debug!("Cleaning shadow database");
    cleaner::clean_shadow_db(&shadow_pool, &config.objects).await?;

    // Apply roles file before schema (if it exists)
    let roles_file = root_dir.join(&config.directories.roles);
    apply_roles_file(&shadow_pool, &roles_file).await?;

    // Process schema with file dependency tracking (skip cleaning since we already did it)
    let processor = SchemaProcessor::new(
        shadow_pool,
        SchemaProcessorConfig {
            clean_before_apply: false,
            objects: config.objects.clone(),
        },
    );

    let schema_dir = root_dir.join(&config.directories.schema);
    let mut processed = processor.process_schema_directory(&schema_dir).await?;

    // Scope to managed objects: the shadow branch inherits image-provided
    // substrate, which is not part of the project's dependency graph.
    let filter = crate::config::filter::ObjectFilter::from_config(config);
    processed.catalog = filter.filter_catalog(processed.catalog);

    // Build the dependency report
    let mut objects = Vec::new();

    // Get intrinsic dependencies from catalog.forward_deps
    // Get augmented dependencies from augmentation.additional_dependencies
    for (object_id, intrinsic_deps) in &processed.catalog.forward_deps {
        // Apply object filter if specified
        if let Some(filter) = object_filter
            && !object_matches_filter(object_id, filter)
        {
            continue;
        }

        let source_file = processed.file_mapping.object_files.get(object_id).cloned();

        let augmented_deps = processed
            .augmentation
            .additional_dependencies
            .get(object_id)
            .into_iter()
            .flatten()
            .cloned()
            .map(AttrTarget::object)
            .collect::<Vec<_>>();

        // Two parts of an object can use the same thing.
        let mut used: Vec<AttrTarget> = Vec::new();
        for dep in intrinsic_deps {
            if !used.contains(&dep.on) {
                used.push(dep.on.clone());
            }
        }

        // Combine intrinsic + augmented for all_dependencies
        let mut all_deps: Vec<&AttrTarget> = used.iter().collect();
        for aug in &augmented_deps {
            if !all_deps.contains(&aug) {
                all_deps.push(aug);
            }
        }

        objects.push(ObjectDependencyInfo {
            id: object_id.clone(),
            source_file,
            all_dependencies: all_deps.into_iter().cloned().collect(),
            intrinsic_dependencies: used,
            augmented_dependencies: augmented_deps,
        });
    }

    // Also include objects that have no intrinsic deps but are in the file mapping
    for (object_id, file_path) in &processed.file_mapping.object_files {
        if processed.catalog.forward_deps.contains_key(object_id) {
            continue; // Already included above
        }

        // Apply object filter if specified
        if let Some(filter) = object_filter
            && !object_matches_filter(object_id, filter)
        {
            continue;
        }

        let augmented_deps = processed
            .augmentation
            .additional_dependencies
            .get(object_id)
            .into_iter()
            .flatten()
            .cloned()
            .map(AttrTarget::object)
            .collect::<Vec<_>>();

        objects.push(ObjectDependencyInfo {
            id: object_id.clone(),
            source_file: Some(file_path.clone()),
            intrinsic_dependencies: vec![],
            augmented_dependencies: augmented_deps.clone(),
            all_dependencies: augmented_deps,
        });
    }

    let report = DependencyReport {
        objects,
        file_mappings: processed.file_mapping.file_objects,
        file_dependencies: processed.file_dependencies,
    };

    // Output in requested format
    match format {
        OutputFormat::Json => {
            let json = serde_json::to_string_pretty(&report)?;
            println!("{}", json);
        }
        OutputFormat::Text => {
            print_text_report(&report);
        }
    }

    Ok(())
}

/// Check if an object matches a filter pattern
fn object_matches_filter(object_id: &DbObjectId, filter: &str) -> bool {
    let object_str = format!("{:?}", object_id);
    object_str.to_lowercase().contains(&filter.to_lowercase())
}

/// Print the report in human-readable text format
fn print_text_report(report: &DependencyReport) {
    println!("=== Dependency Report ===\n");

    // File Dependencies (-- require: relationships)
    if !report.file_dependencies.is_empty() {
        println!("📁 File Dependencies (-- require:)");
        println!("{}", "─".repeat(50));
        for (file, deps) in &report.file_dependencies {
            println!("  {} requires:", file);
            for dep in deps {
                println!("    → {}", dep);
            }
        }
        println!();
    }

    // File Mappings (which objects each file creates)
    println!("📦 File → Object Mappings");
    println!("{}", "─".repeat(50));
    for (file, objs) in &report.file_mappings {
        println!("  {}:", file);
        for obj in objs {
            println!("    - {}", format_object_id(obj));
        }
    }
    println!();

    // Object Dependencies
    println!("🔗 Object Dependencies");
    println!("{}", "─".repeat(50));
    for obj_info in &report.objects {
        println!("  {}", format_object_id(&obj_info.id));
        if let Some(ref file) = obj_info.source_file {
            println!("    Source: {}", file);
        }

        if !obj_info.intrinsic_dependencies.is_empty() {
            println!("    Intrinsic (from PostgreSQL):");
            for dep in &obj_info.intrinsic_dependencies {
                println!("      → {}", format_dependency(dep));
            }
        }

        if !obj_info.augmented_dependencies.is_empty() {
            println!("    Augmented (from -- require:):");
            for dep in &obj_info.augmented_dependencies {
                println!("      → {}", format_dependency(dep));
            }
        }

        if obj_info.intrinsic_dependencies.is_empty() && obj_info.augmented_dependencies.is_empty()
        {
            println!("    (no dependencies)");
        }
        println!();
    }
}

/// What an object depends on, as the text report shows it.
fn format_dependency(dependency: &AttrTarget) -> String {
    match &dependency.sub {
        None => format_object_id(&dependency.object),
        Some(_) => format!(
            "{}: {}",
            capitalize(dependency.kind()),
            dependency.full_name()
        ),
    }
}

/// An object as the text report shows it, such as `Table: app.users`.
fn format_object_id(id: &DbObjectId) -> String {
    match id {
        DbObjectId::Comment { object_id } => {
            format!("Comment on {}", format_object_id(object_id))
        }
        _ => format!("{}: {}", capitalize(id.kind()), id.object_name()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Scripts read the JSON, so a kind's name and fields are part of the
    /// command's contract.
    #[test]
    fn test_object_id_output() {
        let s = str::to_string;
        let table = DbObjectId::Table {
            schema: s("app"),
            name: s("t"),
        };
        let cases = [
            (
                DbObjectId::Schema { name: s("app") },
                r#"{"type":"Schema","name":"app"}"#,
                "Schema: app",
            ),
            (
                table.clone(),
                r#"{"type":"Table","schema":"app","name":"t"}"#,
                "Table: app.t",
            ),
            (
                DbObjectId::Function {
                    schema: s("app"),
                    name: s("f"),
                    arguments: s("a integer"),
                },
                r#"{"type":"Function","schema":"app","name":"f","arguments":"a integer"}"#,
                "Function: app.f(a integer)",
            ),
            (
                DbObjectId::Constraint {
                    schema: s("app"),
                    table: s("t"),
                    name: s("c"),
                },
                r#"{"type":"Constraint","schema":"app","table":"t","name":"c"}"#,
                "Constraint: app.t.c",
            ),
            (
                DbObjectId::Cast {
                    source: s("text"),
                    target: s("app.ty"),
                },
                r#"{"type":"Cast","source":"text","target":"app.ty"}"#,
                "Cast: (text AS app.ty)",
            ),
            (
                DbObjectId::Grant {
                    id: s("r@table:app.t"),
                },
                r#"{"type":"Grant","id":"r@table:app.t"}"#,
                "Grant: r@table:app.t",
            ),
            (
                DbObjectId::Comment {
                    object_id: Box::new(table.clone()),
                },
                r#"{"type":"Comment","object_id":{"type":"Table","schema":"app","name":"t"}}"#,
                "Comment on Table: app.t",
            ),
        ];
        for (id, json, text) in cases {
            assert_eq!(serde_json::to_string(&id).unwrap(), json);
            assert_eq!(format_object_id(&id), text);
            let dependency = AttrTarget::object(id);
            assert_eq!(serde_json::to_string(&dependency).unwrap(), json);
            assert_eq!(format_dependency(&dependency), text);
        }

        let column = AttrTarget::column(table, "x");
        assert_eq!(
            serde_json::to_string(&column).unwrap(),
            r#"{"type":"Column","schema":"app","table":"t","column":"x"}"#
        );
        assert_eq!(format_dependency(&column), "Column: app.t.x");
    }
}
