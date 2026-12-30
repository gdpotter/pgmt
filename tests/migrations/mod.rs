// Migration integration tests
// Tests for diff generation, rendering, and end-to-end migration workflows

pub mod aggregates;
pub mod baseline_validation;
pub mod casts;
pub mod collations;
pub mod column_default_lift;
pub mod column_order;
pub mod column_type_cascade;
pub mod comment_ordering;
pub mod comments_parameterized;
pub mod conflict_detection;
pub mod constraints;
pub mod custom_types;
pub mod dependency_gaps;
pub mod dependency_ordering;
pub mod desired_state;
pub mod domains;
pub mod error_cases;
pub mod every_kind;
pub mod extension_ordering;
pub mod extensions;
pub mod file_dependencies;
pub mod functions;
pub mod grants;
pub mod in_use;
pub mod indexes;
pub mod materialized_views;
pub mod namespace_ordering;
pub mod operators;
pub mod partitions;
pub mod policies;
pub mod range_types;
pub mod removal;
pub mod schemas;
pub mod sections;
pub mod sequences;
pub mod settings;
pub mod sql_snapshots;
pub mod subscription;
pub mod tables;
pub mod triggers;
pub mod views;

// Shared migration test infrastructure
// Re-export test helpers for convenience
pub use crate::helpers::harness::PgTestInstance;
