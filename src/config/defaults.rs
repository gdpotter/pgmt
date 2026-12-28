use crate::config::types::{
    ColumnOrderMode, Directories, Migration, ObjectExclude, Schema, ShadowDockerConfig,
    TrackingTable,
};
use std::collections::HashMap;

// Config now derives Default
// Database connections have no defaults: dev/target are required (resolved at
// the command boundary, see config::connections), shadow defaults to Auto in
// ShadowUrlArgs::resolve.

impl Default for Directories {
    fn default() -> Self {
        Self {
            schema: "schema".to_string(),
            migrations: "migrations".to_string(),
            baselines: "schema_baselines".to_string(),
            roles: "roles.sql".to_string(),
        }
    }
}

// ObjectInclude can derive Default since it's just two empty Vecs
// Objects derives Default - uses ObjectInclude::default() and ObjectExclude::default()

impl Default for ObjectExclude {
    fn default() -> Self {
        Self {
            schemas: vec!["pg_*".to_string(), "information_schema".to_string()],
            tables: vec![],
        }
    }
}

impl Default for Migration {
    fn default() -> Self {
        Self {
            validate_baseline_consistency: true,
            create_baselines_by_default: false,
            tracking_table: TrackingTable::default(),
            column_order: ColumnOrderMode::Strict,
            filename_prefix: String::new(),
        }
    }
}

impl Default for TrackingTable {
    fn default() -> Self {
        Self {
            schema: "public".to_string(),
            name: "pgmt_migrations".to_string(),
        }
    }
}

impl Default for Schema {
    fn default() -> Self {
        Self {
            augment_dependencies_from_files: true,
        }
    }
}

impl Default for ShadowDockerConfig {
    fn default() -> Self {
        Self {
            version: None, // Will use default image if not specified
            image: "postgres:18-alpine".to_string(),
            platform: None, // Host-native platform unless explicitly requested
            environment: {
                let mut env = HashMap::new();
                env.insert(
                    "POSTGRES_PASSWORD".to_string(),
                    "pgmt_shadow_password".to_string(),
                );
                env
            },
            container_name: None,
            auto_cleanup: true,
        }
    }
}
