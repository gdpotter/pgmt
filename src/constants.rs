use std::time::Duration;

// File watch timing constants
pub const WATCH_DEBOUNCE_DURATION: Duration = Duration::from_millis(500);

// Migration file naming conventions
pub const BASELINE_FILENAME_PREFIX: &str = "baseline_";

// Configuration file name
pub const CONFIG_FILENAME: &str = "pgmt.yaml";

// Schema organization subdirectories (used during project init)
pub const TABLES_SUBDIR: &str = "tables";
pub const VIEWS_SUBDIR: &str = "views";
pub const FUNCTIONS_SUBDIR: &str = "functions";
pub const TYPES_SUBDIR: &str = "types";
pub const SCHEMAS_SUBDIR: &str = "schemas";
