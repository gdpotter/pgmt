use crate::helpers::harness::with_test_db;
use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::view::{Materialized, ViewKind};
use pgmt::diff::operations::{MigrationStep, SqlRenderer};
use pgmt::diff::{plan, plan_annotated};
use std::collections::BTreeSet;

fn sql(steps: &[MigrationStep]) -> Vec<String> {
    let rendered = steps.iter().flat_map(|step| step.to_sql());
    rendered.map(|r| r.sql.replace('\n', " ")).collect()
}

/// The statements that start with one of these.
fn starting_with<'a>(statements: &'a [String], starts: &[&str]) -> Vec<&'a str> {
    let matching = statements
        .iter()
        .filter(|sql| starts.iter().any(|start| sql.starts_with(start)));
    matching.map(String::as_str).collect()
}

async fn catalog(statements: &[&str]) -> Result<Catalog> {
    with_test_db(async |db| {
        for statement in statements {
            db.execute(statement).await;
        }
        Catalog::load_unfiltered(db.pool()).await
    })
    .await
}

const TABLE: &str = "CREATE TABLE orders (id int PRIMARY KEY, placed date, total numeric)";
const DAILY: &str = "CREATE MATERIALIZED VIEW daily AS
    SELECT placed, sum(total) AS total FROM orders GROUP BY placed";

/// PostgreSQL can't replace one, so everything on it and over it is made again.
#[tokio::test]
async fn test_changed_query_recreates_it_with_what_is_on_it() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let around = [
        "CREATE UNIQUE INDEX daily_placed ON daily (placed)",
        "COMMENT ON MATERIALIZED VIEW daily IS 'per day'",
        "COMMENT ON COLUMN daily.total IS 'sum'",
        "COMMENT ON INDEX daily_placed IS 'one row per day'",
        "GRANT SELECT ON daily TO test_app_user",
        "CREATE VIEW recent AS SELECT placed FROM daily",
    ];
    let schema = |daily| [&[TABLE, daily], around.as_slice()].concat();
    let changed = "CREATE MATERIALIZED VIEW daily AS
        SELECT placed, sum(total) AS total FROM orders WHERE total > 0 GROUP BY placed";
    let steps = helper
        .run_migration_test(&[], &schema(DAILY), &schema(changed), |_, _| Ok(()))
        .await?;
    let statements = sql(&steps);
    assert_eq!(
        starting_with(&statements, &["DROP", "REFRESH"]),
        [
            "DROP INDEX \"public\".\"daily_placed\";",
            "DROP VIEW \"public\".\"recent\";",
            "DROP MATERIALIZED VIEW \"public\".\"daily\";"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn test_column_it_reads_can_change_its_type() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let table = "CREATE TABLE orders (id int PRIMARY KEY, placed date, total bigint)";
    let index = "CREATE INDEX daily_placed ON daily (placed)";
    let steps = helper
        .run_migration_test(
            &[],
            &[TABLE, DAILY, index],
            &[table, DAILY, index],
            |_, _| Ok(()),
        )
        .await?;
    let statements = sql(&steps);
    let order = starting_with(
        &statements,
        &["DROP MAT", "ALTER", "CREATE MAT", "CREATE INDEX"],
    );
    let order: Vec<&str> = order.iter().map(|sql| &sql[..12]).collect();
    assert_eq!(
        order,
        [
            "DROP MATERIA",
            "ALTER TABLE ",
            "CREATE MATER",
            "CREATE INDEX"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn test_view_becomes_materialized_and_back() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let plain = DAILY.replace("MATERIALIZED ", "");
    let over = "CREATE VIEW recent AS SELECT placed FROM daily";
    for (before, after) in [(plain.as_str(), DAILY), (DAILY, plain.as_str())] {
        helper
            .run_migration_test(
                &[],
                &[TABLE, before, over],
                &[TABLE, after, over],
                |_, _| Ok(()),
            )
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_storage_parameters_change_in_place() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let with = |parameters: &str| {
        format!("CREATE MATERIALIZED VIEW labels {parameters} AS SELECT 'a'::text AS label")
    };
    let steps = helper
        .run_migration_test(
            &[],
            &[&with(
                "WITH (fillfactor = 70, toast.autovacuum_enabled = false)",
            )],
            &[&with("WITH (fillfactor = 80)")],
            |_, _| Ok(()),
        )
        .await?;
    assert_eq!(
        sql(&steps),
        [
            "ALTER MATERIALIZED VIEW \"public\".\"labels\" RESET (toast.autovacuum_enabled);",
            "ALTER MATERIALIZED VIEW \"public\".\"labels\" SET (fillfactor = 80);",
        ]
    );
    Ok(())
}

/// The schema says whether it has data, as it does whether a constraint is valid.
/// One that is only ahead of the schema is left alone.
#[tokio::test]
async fn test_with_no_data() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let empty = format!("{DAILY} WITH NO DATA");
    let refresh = "REFRESH MATERIALIZED VIEW \"public\".\"daily\";";

    let filled = helper
        .run_migration_test(&[], &[TABLE, &empty], &[TABLE, DAILY], |_, _| Ok(()))
        .await?;
    assert_eq!(sql(&filled), [refresh]);

    let filled = catalog(&[TABLE, DAILY]).await?;
    let without_data = catalog(&[TABLE, &empty]).await?;
    assert_eq!(sql(&plan(&filled, &without_data)?), Vec::<String>::new());

    helper
        .run_migration_test(&[], &[TABLE], &[TABLE, &empty], |_, created| {
            let ViewKind::Materialized(Materialized { populated, .. }) = &created.views[0].kind
            else {
                panic!("not materialized");
            };
            assert!(!populated);
            Ok(())
        })
        .await?;
    Ok(())
}

/// Recreating one that the schema declares empty leaves it empty, even if it has
/// been refreshed since.
#[tokio::test]
async fn test_changed_query_of_one_declared_with_no_data() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let index = "CREATE UNIQUE INDEX daily_placed ON daily (placed)";
    let empty = format!("{DAILY} WITH NO DATA");
    let changed = empty.replace("GROUP BY", "WHERE total > 0 GROUP BY");
    let refresh = "REFRESH MATERIALIZED VIEW daily";
    for before in [
        vec![TABLE, &empty, index],
        vec![TABLE, &empty, index, refresh],
    ] {
        helper
            .run_migration_test(&[], &before, &[TABLE, &changed, index], |_, migrated| {
                let ViewKind::Materialized(daily) = &migrated.views[0].kind else {
                    panic!("not materialized");
                };
                assert!(!daily.populated);
                assert_eq!(migrated.indexes.len(), 1);
                Ok(())
            })
            .await?;
    }
    Ok(())
}

/// Its query runs while the migration does, so a function it only reaches
/// through a view has to be in its new form, and what it reads has to have data.
/// Checked on what the step waits for, since the order can be right by chance.
#[tokio::test]
async fn test_everything_its_query_reaches_is_ready_first() -> Result<()> {
    let rate =
        |n: u32| format!("CREATE FUNCTION rate() RETURNS int LANGUAGE sql STABLE AS 'SELECT {n}'");
    let rates = "CREATE VIEW rates AS SELECT rate() AS rate";
    let base = "CREATE MATERIALIZED VIEW base AS SELECT 1 AS a";
    let over_base = "CREATE VIEW over_base AS SELECT a FROM base";
    let all = "CREATE MATERIALIZED VIEW everything AS SELECT rate, a FROM rates, over_base";
    let old = catalog(&[&rate(1), rates, &format!("{base} WITH NO DATA"), over_base]).await?;
    let new = catalog(&[&rate(2), rates, base, over_base, all]).await?;

    let planned = plan_annotated(&old, &new, &mut |_| Ok(None))?;
    let id = |step: &MigrationStep| step.id().to_string();
    let create = planned
        .iter()
        .find(|p| id(&p.step) == "materialized view public.everything")
        .expect("it is created");
    let waits_for: BTreeSet<String> = create.deps.iter().map(|&i| id(&planned[i].step)).collect();
    assert_eq!(
        Vec::from_iter(waits_for),
        ["function public.rate()", "materialized view public.base"]
    );
    Ok(())
}
