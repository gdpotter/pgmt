use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

use crate::catalog::Catalog;
use crate::catalog::id::DbObjectId;
use crate::diff::grants::grant_target_object;
use crate::diff::operations::{MigrationStep, SqlRenderer};
use crate::diff::plan;

#[derive(Debug, Clone)]
pub struct SchemaGeneratorConfig {
    pub include_comments: bool,
    pub include_grants: bool,
    pub include_triggers: bool,
    pub include_extensions: bool,
}

impl Default for SchemaGeneratorConfig {
    fn default() -> Self {
        Self {
            include_comments: true,
            include_grants: true,
            include_triggers: true,
            include_extensions: true,
        }
    }
}

#[derive(Debug, Clone)]
struct FileContent {
    path: PathBuf,
    dependencies: Vec<String>,
    sql_statements: Vec<String>,
}

pub struct SchemaGenerator {
    catalog: Catalog,
    output_dir: PathBuf,
    config: SchemaGeneratorConfig,
}

impl SchemaGenerator {
    pub fn new(catalog: Catalog, output_dir: PathBuf, config: SchemaGeneratorConfig) -> Self {
        Self {
            catalog,
            output_dir,
            config,
        }
    }

    /// Check if the catalog has schemas other than "public"
    /// When true, files will be organized into per-schema directories
    fn has_multiple_schemas(&self) -> bool {
        self.catalog.schemas.iter().any(|s| s.name != "public")
    }

    /// Get the file path prefix for a schema (empty string for flat structure, "schema/" for multi-schema)
    fn schema_path_prefix(&self, schema: &str) -> String {
        if self.has_multiple_schemas() {
            format!("{}/", schema)
        } else {
            String::new()
        }
    }

    /// Generate all schema files using the diffing pipeline
    pub fn generate_files(&self) -> Result<()> {
        self.create_directory_structure()?;

        // Schema files are the "empty → catalog" diff, same engine as every
        // other command (cascade expansion is a no-op on a create-only diff).
        let empty_catalog = Catalog::empty();
        let ordered_steps = plan(&empty_catalog, &self.catalog)?;
        let filtered_steps = self.filter_steps_by_config(ordered_steps);
        let organized_files = self.organize_steps_into_files(filtered_steps)?;
        self.write_organized_files(organized_files)?;

        Ok(())
    }

    /// Create the directories a new project is likely to fill, even if empty.
    fn create_directory_structure(&self) -> Result<()> {
        let roots = if self.has_multiple_schemas() {
            let schemas = self.catalog.schemas.iter();
            schemas.map(|s| self.output_dir.join(&s.name)).collect()
        } else {
            vec![self.output_dir.clone()]
        };
        fs::create_dir_all(&self.output_dir)?;
        for root in roots {
            for directory in [
                "tables",
                "views",
                "functions",
                "types",
                "aggregates",
                "sequences",
            ] {
                fs::create_dir_all(root.join(directory))?;
            }
        }
        Ok(())
    }

    /// Filter migration steps based on configuration
    fn filter_steps_by_config(&self, steps: Vec<MigrationStep>) -> Vec<MigrationStep> {
        steps
            .into_iter()
            .filter(|step| match step {
                MigrationStep::Grant(_) => self.config.include_grants,
                MigrationStep::Trigger(_) => self.config.include_triggers,
                MigrationStep::Extension(_) => self.config.include_extensions,
                _ => {
                    if let DbObjectId::Comment { .. } = step.id() {
                        self.config.include_comments
                    } else {
                        true
                    }
                }
            })
            .collect()
    }

    /// Organize migration steps into individual object files
    fn organize_steps_into_files(
        &self,
        steps: Vec<MigrationStep>,
    ) -> Result<BTreeMap<String, FileContent>> {
        // Phase 1: Assign steps to files and build object-to-file mapping
        let mut steps_by_file: BTreeMap<String, Vec<MigrationStep>> = BTreeMap::new();
        let mut object_to_file: BTreeMap<DbObjectId, String> = BTreeMap::new();

        for step in steps {
            let file_key = self.file_for_step(&step);
            let object_id = step.id();

            object_to_file.insert(object_id, file_key.clone());
            steps_by_file.entry(file_key).or_default().push(step);
        }

        // Phase 2: Create file content with dependencies resolved via mapping
        let mut files: BTreeMap<String, FileContent> = BTreeMap::new();
        for (file_key, file_steps) in steps_by_file {
            let file_content = self.create_file_content(file_key, file_steps, &object_to_file)?;
            files.insert(
                file_content.path.to_string_lossy().to_string(),
                file_content,
            );
        }

        Ok(files)
    }

    /// The schema file a step is written to: that of the object it creates, or
    /// for a comment or grant, of the object it is on.
    fn file_for_step(&self, step: &MigrationStep) -> String {
        match step {
            MigrationStep::Comment(op) => self.file_for_object(&op.target().object),
            MigrationStep::Grant(op) => self.file_for_object(&grant_target_object(op)),
            _ => self.file_for_object(&step.id()),
        }
    }

    /// The schema file an object is written to. What lives on a table is written
    /// with it: its indexes, constraints, triggers, policies, owned sequences and
    /// partitions.
    /// So is what lives on a view.
    fn file_for_object(&self, id: &DbObjectId) -> String {
        let (schema, path) = match id {
            DbObjectId::Schema { .. } => return "schemas.sql".to_string(),
            DbObjectId::Extension { .. } => return "extensions.sql".to_string(),
            // A cast can span two schemas, so it belongs to neither.
            DbObjectId::Cast { .. } => return "casts.sql".to_string(),
            DbObjectId::Type { schema, name } => (schema, format!("types/{name}")),
            DbObjectId::Domain { schema, name } => (schema, format!("domains/{name}")),
            DbObjectId::Collation { schema, name } => (schema, format!("collations/{name}")),
            DbObjectId::Table { schema, name } => match self.catalog.parents_of(id).pop() {
                Some(table) => return self.file_for_object(&table),
                None => (schema, format!("tables/{name}")),
            },
            DbObjectId::View { schema, name } | DbObjectId::MaterializedView { schema, name } => {
                (schema, format!("views/{name}"))
            }
            DbObjectId::Function { schema, name, .. }
            | DbObjectId::Procedure { schema, name, .. } => (schema, format!("functions/{name}")),
            DbObjectId::Aggregate { schema, name, .. } => (schema, format!("aggregates/{name}")),
            // An operator's name is a symbol such as `===`, which isn't a safe
            // file name.
            DbObjectId::Operator { schema, .. } => (schema, "operators".to_string()),
            DbObjectId::Constraint { schema, table, .. }
            | DbObjectId::Trigger { schema, table, .. }
            | DbObjectId::Policy { schema, table, .. } => {
                return self.file_for_relation(schema, table);
            }
            DbObjectId::Sequence { schema, name } => {
                match self.find_owning_table_for_sequence(schema, name) {
                    Some(table) => return self.file_for_object(&table),
                    None => (schema, format!("sequences/{name}")),
                }
            }
            DbObjectId::Index { schema, name } => match self.catalog.find_index(schema, name) {
                Some(index) => {
                    return self.file_for_relation(&index.table_schema, &index.table_name);
                }
                None => (schema, "tables/unknown".to_string()),
            },
            DbObjectId::Grant { .. } | DbObjectId::Comment { .. } => {
                unreachable!("a comment or grant is written with what it is on: {id:?}")
            }
        };
        format!("{}{path}.sql", self.schema_path_prefix(schema))
    }

    /// The schema file of the table or view that something is on.
    fn file_for_relation(&self, schema: &str, name: &str) -> String {
        let id = match self.catalog.find_view(schema, name) {
            Some(view) => view.id(),
            None => DbObjectId::Table {
                schema: schema.to_string(),
                name: name.to_string(),
            },
        };
        self.file_for_object(&id)
    }

    /// Create file content for a group of migration steps
    fn create_file_content(
        &self,
        file_key: String,
        steps: Vec<MigrationStep>,
        object_to_file: &BTreeMap<DbObjectId, String>,
    ) -> Result<FileContent> {
        let file_path = self.output_dir.join(&file_key);

        // Calculate dependencies for this file
        let dependencies = self.calculate_file_dependencies(&steps, object_to_file);

        let mut sql_statements = Vec::new();
        for step in steps {
            let rendered_sqls = step.to_sql();
            for rendered_sql in rendered_sqls {
                sql_statements.push(rendered_sql.sql);
            }
        }

        Ok(FileContent {
            path: file_path,
            dependencies,
            sql_statements,
        })
    }

    /// Calculate file dependencies from migration steps using the object-to-file mapping
    fn calculate_file_dependencies(
        &self,
        steps: &[MigrationStep],
        object_to_file: &BTreeMap<DbObjectId, String>,
    ) -> Vec<String> {
        let mut dependencies = BTreeSet::new();

        let current_file_path = if let Some(first_step) = steps.first() {
            self.file_for_step(first_step)
        } else {
            return vec![];
        };

        for step in steps {
            let step_deps = self.get_step_dependencies(step);
            for dep in step_deps {
                if let Some(file_path) = object_to_file.get(&dep)
                    && *file_path != current_file_path
                {
                    dependencies.insert(file_path.clone());
                }
            }
        }

        dependencies.into_iter().collect()
    }

    /// Get the objects a migration step depends on
    fn get_step_dependencies(&self, step: &MigrationStep) -> Vec<DbObjectId> {
        let recorded = self.catalog.dependencies_of(&step.id()).iter();
        recorded
            .map(|dependency| dependency.on.object.clone())
            .collect()
    }

    /// Write organized files to disk
    fn write_organized_files(&self, files: BTreeMap<String, FileContent>) -> Result<()> {
        for (_, file_content) in files {
            let mut content = String::new();

            if !file_content.dependencies.is_empty() {
                for dep in &file_content.dependencies {
                    content.push_str(&format!("-- require: {}\n", dep));
                }
                content.push('\n');
            }

            for (i, sql) in file_content.sql_statements.iter().enumerate() {
                if i > 0 {
                    content.push('\n');
                }
                content.push_str(sql);
                content.push('\n');
            }

            // Only write file if it has content
            if !content.trim().is_empty() {
                if let Some(parent) = file_content.path.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::write(&file_content.path, content)?;
            }
        }

        Ok(())
    }

    /// The table that owns a sequence, if one does.
    fn find_owning_table_for_sequence(&self, schema: &str, name: &str) -> Option<DbObjectId> {
        let sequence = self.catalog.find_sequence(schema, name)?;
        Some(sequence.owned_by.as_ref()?.object.clone())
    }
}
