use crate::helpers::cli::{CliTestHelper, next_version_tick, with_cli_helper};
use anyhow::Result;
use predicates::prelude::*;

const EVENTS: &str = "CREATE TABLE events (id int NOT NULL, at date NOT NULL, note text) \
    PARTITION BY RANGE (at);";
const E26: &str = "CREATE TABLE events_2026 PARTITION OF events \
    FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');";

fn allow_extra_partitions(helper: &CliTestHelper) -> Result<()> {
    let path = helper.project_root.join("pgmt.yaml");
    let config = std::fs::read_to_string(&path)?;
    let setting = "objects:\n  allow_extra_partitions: ['ev*']\n";
    std::fs::write(&path, config.replace("objects:\n", setting))?;
    Ok(())
}

/// The partitions that something else made in a live database are left alone, and
/// still follow the partitioned table.
#[tokio::test]
async fn test_extra_partitions_can_be_allowed() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_schema_file("events.sql", &format!("{EVENTS}\n{E26}"))?;
        let run = |args: &[&str]| helper.command().args(args).assert();
        run(&["apply", "--force"]).success();

        let pool = helper.connect_to_dev_db().await?;
        for statement in [
            "CREATE TABLE events_2027 PARTITION OF events
                FOR VALUES FROM ('2027-01-01') TO ('2028-01-01') PARTITION BY LIST (id)",
            "CREATE TABLE events_2027_1 PARTITION OF events_2027 FOR VALUES IN (1)",
            "CREATE INDEX own ON events_2027_1 (note)",
            "COMMENT ON TABLE events_2027_1 IS 'made by a job'",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&pool)
                .await?;
        }
        run(&["diff"])
            .code(1)
            .stdout(predicate::str::contains("events_2027"));

        allow_extra_partitions(helper)?;
        run(&["diff"]).success();
        run(&["validate"]).success();
        let url = helper.dev_database_url.clone();
        run(&["migrate", "diff", "--target-url", &url]).success();

        let wider = EVENTS.replace("note text", "note text, added int");
        helper.write_schema_file("events.sql", &format!("{wider}\n{E26}"))?;
        run(&["apply", "--force"]).success();
        run(&["diff"]).success();
        sqlx::query("SELECT added FROM events_2027_1")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    })
    .await
}

/// A migration compares the schema files with the other migrations, which don't
/// have partitions that something else made.
#[tokio::test]
async fn test_removed_partition_is_dropped_when_extra_ones_are_allowed() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        allow_extra_partitions(helper)?;
        helper.write_schema_file("events.sql", &format!("{EVENTS}\n{E26}"))?;
        let new = |name: &str| {
            let mut command = helper.command();
            command.args(["migrate", "new", name]).assert()
        };
        new("events").success();
        next_version_tick();
        helper.write_schema_file("events.sql", EVENTS)?;
        new("drop_2026").success();
        let files = helper.list_migration_files()?;
        let last = helper.read_migration_file(files.last().expect("migrations"))?;
        assert!(
            last.contains("DROP TABLE \"public\".\"events_2026\""),
            "{last}"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_changed_partition_key_is_refused() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        helper.write_schema_file("events.sql", "CREATE TABLE events (id int, at date);")?;
        let apply = || helper.command().args(["apply", "--force"]).assert();
        apply().success();
        helper.write_schema_file(
            "events.sql",
            "CREATE TABLE events (id int, at date) PARTITION BY RANGE (at);",
        )?;
        apply().failure().stderr(predicate::str::contains(
            "Table public.events is not partitioned, and your schema files have it \
             partitioned by RANGE (at).",
        ));
        Ok(())
    })
    .await
}

/// PostgreSQL keeps the parentheses of an expression that it reads for the first
/// time, and leaves some out when it reads what it printed.
#[tokio::test]
async fn test_partition_key_with_other_parentheses() -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        let table = "CREATE TABLE parted (a int, b int) \
            PARTITION BY LIST ((b BETWEEN 0 AND 10 AND a >= 0));";
        helper.write_schema_file("parted.sql", table)?;
        let pool = helper.connect_to_dev_db().await?;
        sqlx::query(table).execute(&pool).await?;
        pool.close().await;

        helper.command().args(["diff"]).assert().success();
        helper
            .command()
            .args(["apply", "--force"])
            .assert()
            .success();

        let other = table.replace("a >= 0", "a >= 1");
        helper.write_schema_file("parted.sql", &other)?;
        let refused = helper.command().args(["diff"]).assert().failure();
        refused.stderr(predicate::str::contains(
            "how an existing table is partitioned",
        ));
        Ok(())
    })
    .await
}
