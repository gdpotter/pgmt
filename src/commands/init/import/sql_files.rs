use anyhow::Result;
use std::path::{Path, PathBuf};

use crate::catalog::Catalog;
use crate::config::types::{Objects, ShadowDatabase};
use crate::db::sql_executor::execute_sql_file;

/// Import the schema that `files`, run in order on a fresh shadow, create.
///
/// The catalog isn't filtered: which schemas are excluded is decided after the
/// import.
pub async fn import_from_sql_files(
    files: &[PathBuf],
    shadow: &ShadowDatabase,
    roles_file: Option<&Path>,
    objects: &Objects,
) -> Result<Catalog> {
    shadow
        .with_fresh(objects, roles_file, |pool| async move {
            for file in files {
                execute_sql_file(&pool, file).await?;
            }
            Catalog::load_unfiltered(&pool).await
        })
        .await
}

/// Validate that a SQL file exists and is readable
pub fn validate_sql_file(file_path: &PathBuf) -> Result<()> {
    if !file_path.exists() {
        return Err(anyhow::anyhow!(
            "SQL file does not exist: {}",
            file_path.display()
        ));
    }

    if !file_path.is_file() {
        return Err(anyhow::anyhow!(
            "Path is not a file: {}",
            file_path.display()
        ));
    }

    let content = std::fs::read_to_string(file_path)
        .map_err(|e| anyhow::anyhow!("Cannot read SQL file {}: {}", file_path.display(), e))?;

    if content.trim().is_empty() {
        return Err(anyhow::anyhow!(
            "SQL file is empty: {}",
            file_path.display()
        ));
    }

    // Basic SQL content validation
    let content_lower = content.to_lowercase();
    if !content_lower.contains("create")
        && !content_lower.contains("insert")
        && !content_lower.contains("alter")
    {
        eprintln!(
            "⚠️  Warning: SQL file '{}' may not contain valid SQL statements",
            file_path.display()
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    #[test]
    fn test_validate_sql_file() {
        let temp_dir = env::temp_dir().join("pgmt_test_sql_file_validation");
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();

        // Test valid SQL file
        let valid_file = temp_dir.join("valid.sql");
        std::fs::write(&valid_file, "CREATE TABLE test (id SERIAL);").unwrap();
        assert!(validate_sql_file(&valid_file).is_ok());

        // Test empty SQL file
        let empty_file = temp_dir.join("empty.sql");
        std::fs::write(&empty_file, "").unwrap();
        assert!(validate_sql_file(&empty_file).is_err());

        // Test non-existent file
        let missing_file = temp_dir.join("missing.sql");
        assert!(validate_sql_file(&missing_file).is_err());

        // Cleanup
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn test_validate_sql_file_with_warning() {
        let temp_dir = env::temp_dir().join("pgmt_test_sql_file_warning");
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();

        // Test file with non-SQL content (should pass but with warning)
        let questionable_file = temp_dir.join("questionable.sql");
        std::fs::write(&questionable_file, "This is not SQL content").unwrap();
        assert!(validate_sql_file(&questionable_file).is_ok());

        // Cleanup
        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
