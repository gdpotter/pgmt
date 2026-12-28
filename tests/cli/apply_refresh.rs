//! `pgmt apply` can be asked for a new plan at its prompt. The plan it then runs
//! has to be the one made last.

use crate::helpers::cli::with_cli_helper;
use anyhow::Result;
use expectrl::session::OsSession;
use expectrl::{Eof, Expect};

const MENU: &str = "How would you like to proceed?";
const DOWN: &str = "\x1b[B";

/// Pick "Refresh" in the menu and confirm it.
fn refresh(session: &mut OsSession) -> Result<()> {
    session.send(DOWN.repeat(3))?;
    session.send("\r")?;
    session.expect("Ready to refresh")?;
    session.send("y")?;
    session.expect("Refreshing schema analysis")?;
    Ok(())
}

async fn refresh_twice_then_apply(
    args: &[&str],
    stop: impl Fn(&mut OsSession) -> Result<()>,
) -> Result<()> {
    with_cli_helper(async |helper| {
        helper.init_project()?;
        let pool = helper.connect_to_dev_db().await?;
        for table in ["first", "second", "third"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TABLE {table} (id INT)"
            )))
            .execute(&pool)
            .await?;
        }

        // Each refresh keeps one more of the tables the first plan drops.
        let mut session = helper.interactive_command(args).await?;
        session.expect(MENU)?;
        helper.write_schema_file("first.sql", "CREATE TABLE first (id INT);")?;
        refresh(&mut session)?;
        session.expect(MENU)?;
        helper.write_schema_file("second.sql", "CREATE TABLE second (id INT);")?;
        refresh(&mut session)?;
        session.expect(MENU)?;
        session.send("\r")?;
        session.expect("Applied 1 changes")?;
        stop(&mut session)?;

        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT tablename::text FROM pg_tables WHERE schemaname = 'public' ORDER BY 1",
        )
        .fetch_all(&pool)
        .await?;
        pool.close().await;
        assert_eq!(tables, ["first", "second"]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_apply_runs_the_plan_of_the_last_refresh() -> Result<()> {
    refresh_twice_then_apply(&["apply"], |session| {
        session.expect(Eof)?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn test_watch_can_refresh() -> Result<()> {
    refresh_twice_then_apply(&["apply", "--watch"], |session| {
        session.send("\x03")?;
        session.expect(Eof)?;
        Ok(())
    })
    .await
}
