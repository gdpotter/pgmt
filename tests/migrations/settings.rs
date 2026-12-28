//! Every setting of an object is created, and migrated when it changes.

use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::diff::operations::SqlRenderer;

/// The statements that migrate `setup` and `from` to `setup` and `to`.
async fn migrate(
    helper: &MigrationTestHelper,
    setup: &[&str],
    from: &[&str],
    to: &[&str],
) -> Result<Vec<String>> {
    let steps = helper
        .run_migration_test(setup, from, to, |_, _| Ok(()))
        .await?;
    Ok(steps
        .iter()
        .flat_map(|step| step.to_sql())
        .map(|rendered| rendered.sql)
        .collect())
}

/// Create each of these, and migrate from each to the next.
async fn migrate_through(setup: &[&str], alternatives: &[&str]) -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let mut previous = alternatives[alternatives.len() - 1];
    for alternative in alternatives {
        migrate(&helper, setup, &[], &[alternative]).await?;
        let sql = migrate(&helper, setup, &[previous], &[alternative]).await?;
        assert!(!sql.is_empty(), "nothing from {previous} to {alternative}");
        previous = alternative;
    }
    Ok(())
}

const TABLES: &[&str] = &[
    "CREATE TABLE parent (a int, b int, c text, UNIQUE (a, b))",
    "CREATE TABLE child (a int, b int, c text, during int4range)",
];

#[tokio::test]
async fn test_table_settings() -> Result<()> {
    migrate_through(
        &[],
        &[
            "CREATE TABLE t (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body text)",
            "CREATE UNLOGGED TABLE t (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body text)",
            "CREATE TABLE t (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body text)
               WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.01)",
            "CREATE TABLE t (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body text)
               WITH (fillfactor = 80, autovacuum_enabled = off, log_autovacuum_min_duration = -1,
                     toast.autovacuum_enabled = false, toast.vacuum_truncate)",
            "CREATE TABLE t (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body text)
               WITH (toast.autovacuum_enabled = true)",
        ],
    )
    .await
}

/// PostgreSQL refuses a foreign key from a logged table to an unlogged one, so
/// the order of the changes depends on their direction.
#[tokio::test]
async fn test_tables_with_foreign_keys_become_unlogged_and_logged() -> Result<()> {
    let tables = |kind: &str| {
        [
            format!("CREATE {kind} TABLE a (id int PRIMARY KEY, parent int REFERENCES a)"),
            format!("CREATE {kind} TABLE c (id int PRIMARY KEY, a int REFERENCES a)"),
            format!("CREATE {kind} TABLE b (id int PRIMARY KEY, c int REFERENCES c)"),
        ]
    };
    let [logged, unlogged] = [tables(""), tables("UNLOGGED")];
    let logged = logged.each_ref().map(String::as_str);
    let unlogged = unlogged.each_ref().map(String::as_str);
    let helper = MigrationTestHelper::new().await;
    migrate(&helper, &[], &logged, &unlogged).await?;
    migrate(&helper, &[], &unlogged, &logged).await?;

    // The key itself changes too, in each way.
    let without_key = [logged[0], "CREATE TABLE c (id int PRIMARY KEY, a int)"];
    let other_key = [
        unlogged[0],
        "CREATE UNLOGGED TABLE c (id int PRIMARY KEY, a int REFERENCES a ON DELETE CASCADE)",
    ];
    let only_referenced = [unlogged[0], without_key[1]];
    for (from, to) in [
        (&logged[..2], &other_key[..]),
        (&other_key, &logged[..2]),
        (&without_key, &unlogged[..2]),
        (&unlogged[..2], &without_key),
        (&logged[..2], &only_referenced),
        (&only_referenced, &logged[..2]),
    ] {
        migrate(&helper, &[], from, to).await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_unique_constraint_settings() -> Result<()> {
    let mut alternatives = vec![
        "ALTER TABLE child ADD CONSTRAINT k UNIQUE (a)",
        "ALTER TABLE child ADD CONSTRAINT k UNIQUE (a) INCLUDE (b, c)",
        "ALTER TABLE child ADD CONSTRAINT k UNIQUE (a) INCLUDE (c)",
        "ALTER TABLE child ADD CONSTRAINT k UNIQUE (a) DEFERRABLE",
        "ALTER TABLE child ADD CONSTRAINT k UNIQUE (a) DEFERRABLE INITIALLY DEFERRED",
    ];
    if MigrationTestHelper::new().await.pg_major_version().await >= 15 {
        alternatives.push("ALTER TABLE child ADD CONSTRAINT k UNIQUE NULLS NOT DISTINCT (a)");
    }
    migrate_through(TABLES, &alternatives).await
}

#[tokio::test]
async fn test_primary_key_settings() -> Result<()> {
    migrate_through(
        &["CREATE TABLE child (a int NOT NULL, b int)"],
        &[
            "ALTER TABLE child ADD CONSTRAINT k PRIMARY KEY (a)",
            "ALTER TABLE child ADD CONSTRAINT k PRIMARY KEY (a) INCLUDE (b)",
            "ALTER TABLE child ADD CONSTRAINT k PRIMARY KEY (a) DEFERRABLE",
            "ALTER TABLE child ADD CONSTRAINT k PRIMARY KEY (a) DEFERRABLE INITIALLY DEFERRED",
        ],
    )
    .await
}

#[tokio::test]
async fn test_foreign_key_settings() -> Result<()> {
    const KEY: &str =
        "ALTER TABLE child ADD CONSTRAINT k FOREIGN KEY (a, b) REFERENCES parent (a, b)";
    let version = MigrationTestHelper::new().await.pg_major_version().await;
    let mut settings = vec![
        "",
        "MATCH FULL",
        "ON DELETE SET NULL",
        "ON UPDATE CASCADE",
        "DEFERRABLE",
        "DEFERRABLE INITIALLY DEFERRED",
    ];
    if version >= 15 {
        settings.push("ON DELETE SET NULL (b)");
        settings.push("ON DELETE SET DEFAULT (b, a)");
    }
    if version >= 18 {
        settings.push("NOT ENFORCED");
    }
    let alternatives: Vec<String> = settings.iter().map(|s| format!("{KEY} {s}")).collect();
    let alternatives: Vec<&str> = alternatives.iter().map(String::as_str).collect();
    migrate_through(TABLES, &alternatives).await
}

#[tokio::test]
async fn test_check_settings() -> Result<()> {
    let mut alternatives = vec![
        "ALTER TABLE child ADD CONSTRAINT k CHECK (a > 0)",
        "ALTER TABLE child ADD CONSTRAINT k CHECK (a > 1)",
        "ALTER TABLE child ADD CONSTRAINT k CHECK (a > 1) NO INHERIT",
    ];
    if MigrationTestHelper::new().await.pg_major_version().await >= 18 {
        alternatives.push("ALTER TABLE child ADD CONSTRAINT k CHECK (a > 1) NOT ENFORCED");
    }
    migrate_through(TABLES, &alternatives).await
}

#[tokio::test]
async fn test_exclusion_constraint_settings() -> Result<()> {
    let setup = [
        TABLES,
        &[
            "CREATE SCHEMA app",
            "CREATE EXTENSION intarray SCHEMA app",
            "CREATE TABLE sets (a int[])",
            "CREATE COLLATION app.plain (locale = 'C')",
        ],
    ]
    .concat();
    migrate_through(
        &setup,
        &[
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING btree (c WITH =)",
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING btree (c text_pattern_ops WITH =)",
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING btree (c COLLATE app.plain WITH =)",
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING btree (c DESC WITH =)",
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING btree (c WITH =) INCLUDE (b)",
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING btree (c WITH =) WHERE (a > 0)",
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING btree (c WITH =) DEFERRABLE",
            "ALTER TABLE sets ADD CONSTRAINT k EXCLUDE USING gist (a app.gist__int_ops WITH OPERATOR(app.&&))",
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING gist (during WITH &&)",
            "ALTER TABLE child ADD CONSTRAINT k EXCLUDE USING gist (during WITH -|-)",
        ],
    )
    .await
}

#[tokio::test]
async fn test_index_settings() -> Result<()> {
    let mut alternatives = vec![
        "CREATE INDEX i ON child (a)",
        "CREATE INDEX i ON child (a NULLS FIRST)",
        "CREATE INDEX i ON child (a DESC)",
        "CREATE INDEX i ON child (a DESC NULLS LAST)",
        "CREATE UNIQUE INDEX i ON child (a)",
        "CREATE UNIQUE INDEX i ON child (a) INCLUDE (b)",
    ];
    if MigrationTestHelper::new().await.pg_major_version().await >= 15 {
        alternatives.push(
            "CREATE UNIQUE INDEX i ON child (a) INCLUDE (b) NULLS NOT DISTINCT \
             WITH (fillfactor = 70) WHERE a > 0",
        );
    }
    migrate_through(TABLES, &alternatives).await
}

#[tokio::test]
async fn test_view_options() -> Result<()> {
    let mut alternatives = vec![
        "CREATE VIEW v AS SELECT a, b FROM child WHERE a > 0",
        "CREATE VIEW v AS SELECT a, b FROM child WHERE a > 0 WITH LOCAL CHECK OPTION",
        "CREATE VIEW v AS SELECT a, b FROM child WHERE a > 0 WITH CHECK OPTION",
        "CREATE VIEW v AS SELECT a, b FROM child WHERE a > 1 WITH CHECK OPTION",
        "CREATE VIEW v WITH (security_barrier = yes) AS SELECT a, b FROM child WHERE a > 1",
    ];
    if MigrationTestHelper::new().await.pg_major_version().await >= 15 {
        alternatives.push("CREATE VIEW v WITH (security_invoker) AS SELECT a, b FROM child");
    }
    migrate_through(TABLES, &alternatives).await
}

#[tokio::test]
async fn test_generated_column_settings() -> Result<()> {
    let mut alternatives = vec![
        "CREATE TABLE t (a int, b int)",
        "CREATE TABLE t (a int, b int DEFAULT 1)",
        "CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a + 1) STORED)",
        "CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a + 2) STORED)",
    ];
    if MigrationTestHelper::new().await.pg_major_version().await >= 18 {
        alternatives.push("CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a + 2) VIRTUAL)");
        alternatives.push("CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a + 3))");
    }
    migrate_through(&[], &alternatives).await
}

#[tokio::test]
async fn test_extension_schema() -> Result<()> {
    migrate_through(
        &["CREATE SCHEMA app"],
        &[
            "CREATE EXTENSION hstore",
            "CREATE EXTENSION hstore SCHEMA app",
        ],
    )
    .await
}

/// What uses an extension keeps its data when the extension moves.
#[tokio::test]
async fn test_extension_in_use_changes_schema() -> Result<()> {
    let uses = |schema: &str| {
        [
            "CREATE TABLE t (h SCHEMA.hstore, CHECK (h OPERATOR(SCHEMA.<>) ''::SCHEMA.hstore))",
            "CREATE INDEX i ON t USING gin (h)",
            "CREATE VIEW v AS SELECT h OPERATOR(SCHEMA.->) 'a' AS a FROM t",
            "CREATE FUNCTION f(SCHEMA.hstore) RETURNS text LANGUAGE sql AS 'SELECT NULL::text'",
        ]
        .map(|sql| sql.replace("SCHEMA", schema))
    };
    let [public, app] = [uses("public"), uses("app")];
    let from: Vec<&str> = ["CREATE EXTENSION hstore"]
        .into_iter()
        .chain(public.iter().map(String::as_str))
        .collect();
    let to: Vec<&str> = ["CREATE EXTENSION hstore SCHEMA app"]
        .into_iter()
        .chain(app.iter().map(String::as_str))
        .collect();
    let helper = MigrationTestHelper::new().await;
    let sql = migrate(&helper, &["CREATE SCHEMA app"], &from, &to).await?;
    assert!(
        !sql.iter()
            .any(|s| s.contains("DROP TABLE") || s.contains("DROP COLUMN")),
        "{sql:#?}"
    );
    Ok(())
}

/// PostgreSQL 18 can keep the periods of a key from overlapping.
#[tokio::test]
async fn test_keys_with_periods() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    if helper.pg_major_version().await < 18 {
        return Ok(());
    }
    migrate(
        &helper,
        &[],
        &[],
        &[
            "CREATE EXTENSION btree_gist",
            "CREATE TABLE room (id int, during daterange, PRIMARY KEY (id, during WITHOUT OVERLAPS))",
            "CREATE TABLE lease (id int, during daterange, UNIQUE (id, during WITHOUT OVERLAPS))",
            "ALTER TABLE lease ADD FOREIGN KEY (id, PERIOD during) REFERENCES room (id, PERIOD during)",
        ],
    )
    .await?;
    Ok(())
}

/// Validating checks the rows without the lock that adding the constraint again
/// takes.
#[tokio::test]
async fn test_not_valid_constraint_is_validated() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    for constraint in [
        "ALTER TABLE child ADD CONSTRAINT k CHECK (a > 0)",
        "ALTER TABLE child ADD CONSTRAINT k FOREIGN KEY (a, b) REFERENCES parent (a, b)",
    ] {
        let not_valid = format!("{constraint} NOT VALID");
        let sql = migrate(&helper, TABLES, &[&not_valid], &[constraint]).await?;
        assert_eq!(
            sql,
            ["ALTER TABLE \"public\".\"child\" VALIDATE CONSTRAINT \"k\";"]
        );
        migrate(&helper, TABLES, &[], &[&not_valid]).await?;
    }
    Ok(())
}
