// Catalog integration tests
// Tests for fetching database objects from PostgreSQL and converting to catalog structs

pub mod aggregates;
pub mod casts;
pub mod collations;
pub mod constraints;
pub mod custom_types;
pub mod dependency_audit;
pub mod domains;
pub mod extension_filtering;
pub mod extensions;
pub mod file_dependencies;
pub mod functions;
pub mod grants;
pub mod identity_consistency;
pub mod indexes;
pub mod oid_firewall;
pub mod operators;
pub mod policies;
pub mod raw_exclusions;
pub mod raw_shared;
pub mod schemas;
pub mod sequences;
pub mod settings;
pub mod settings_audit;
pub mod tables;
pub mod triggers;
pub mod unmanaged;
pub mod views;
