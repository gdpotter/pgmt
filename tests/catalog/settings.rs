//! What pgmt reports as a setting it doesn't carry over.

use crate::helpers::every_kind;
use crate::helpers::harness::with_test_db;
use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::settings::{Settings, list};

/// What a database made with `written` has and one made with `kept` lacks.
async fn lost(written: &[&str], kept: &[&str]) -> Result<String> {
    with_test_db(async |a| {
        with_test_db(async |b| {
            for sql in written {
                a.execute(sql).await;
            }
            for sql in kept {
                b.execute(sql).await;
            }
            let written = Settings::load(a.pool()).await?;
            Ok(list(&written.lost_in(&Settings::load(b.pool()).await?)))
        })
        .await
    })
    .await
}

async fn pg_version() -> u32 {
    MigrationTestHelper::new().await.pg_major_version().await
}

#[tokio::test]
async fn test_lost_settings_are_named_with_what_has_them() -> Result<()> {
    if pg_version().await < 14 {
        return Ok(());
    }
    let schema = [
        "CREATE TABLE parent (id int)",
        "CREATE TABLE doc (id int PRIMARY KEY, body text)",
        "CREATE INDEX doc_body ON doc (lower(body))",
    ];
    let mut written = schema.to_vec();
    written.extend([
        "CREATE TABLE child (extra int) INHERITS (parent)",
        "ALTER TABLE doc REPLICA IDENTITY FULL",
        "ALTER TABLE doc CLUSTER ON doc_pkey",
        "ALTER TABLE doc ALTER COLUMN body SET STORAGE EXTERNAL",
        "ALTER TABLE doc ALTER COLUMN body SET STATISTICS 500",
        "ALTER TABLE doc ALTER COLUMN body SET (n_distinct = 5)",
        "CREATE AGGREGATE biggest(int) (SFUNC = int4larger, STYPE = int, SORTOP = >)",
        "CREATE STATISTICS unsupported ON id, body FROM doc",
    ]);
    let mut kept = schema.to_vec();
    kept.extend([
        "CREATE TABLE child (id int, extra int)",
        "CREATE AGGREGATE biggest(int) (SFUNC = int4larger, STYPE = int)",
    ]);
    assert_eq!(
        lost(&written, &kept).await?,
        "  - pg_aggregate.aggsortop: aggregate public.biggest(integer)\n  \
         - pg_attribute.attoptions: column body of table public.doc\n  \
         - pg_attribute.attstattarget: column body of table public.doc\n  \
         - pg_attribute.attstorage: column body of table public.doc\n  \
         - pg_class.relreplident: table public.doc\n  \
         - pg_index.indisclustered: index public.doc_pkey\n  \
         - pg_inherits: table public.child"
    );
    Ok(())
}

/// pgmt only has the grants on objects of its own.
#[tokio::test]
async fn test_lost_privileges() -> Result<()> {
    if pg_version().await < 14 {
        return Ok(());
    }
    let schema = [
        "CREATE EXTENSION hstore",
        "CREATE EXTENSION pg_stat_statements",
        "CREATE TABLE t (a int, b int)",
    ];
    let mut written = schema.to_vec();
    written.extend([
        "REVOKE EXECUTE ON FUNCTION akeys(hstore) FROM PUBLIC",
        "GRANT SELECT (query) ON pg_stat_statements TO test_app_user",
        "GRANT EXECUTE ON FUNCTION avals(hstore) TO PUBLIC",
        "REVOKE DELETE ON t FROM CURRENT_USER",
    ]);
    assert_eq!(
        lost(&written, &schema).await?,
        "  - pg_attribute.attacl: column query of view public.pg_stat_statements\n  \
         - pg_class.relacl: table public.t\n  \
         - pg_proc.proacl: function public.akeys(public.hstore)"
    );
    Ok(())
}

/// `public` is as `initdb` made it in one shadow database and created again in
/// another, depending on how pgmt resets them.
#[tokio::test]
async fn test_lost_privileges_on_the_public_schema() -> Result<()> {
    if pg_version().await < 14 {
        return Ok(());
    }
    let recreate = "DROP SCHEMA public; CREATE SCHEMA public; GRANT ALL ON SCHEMA public TO PUBLIC";
    for schema in [vec![], vec![recreate]] {
        for change in [
            "REVOKE ALL ON SCHEMA public FROM PUBLIC",
            "GRANT USAGE ON SCHEMA public TO test_app_user",
        ] {
            let mut written = schema.clone();
            written.push(change);
            let lost = lost(&written, &schema).await?;
            assert_eq!(lost, "  - pg_namespace.nspacl: schema public", "{change}");
        }
    }
    Ok(())
}

/// The same schema, made another way.
#[tokio::test]
async fn test_how_a_schema_was_made_is_not_a_setting() -> Result<()> {
    let written = [
        "CREATE TABLE filler (id serial)",
        "CREATE TYPE mood AS ENUM ('sad', 'happy')",
        "ALTER TYPE mood ADD VALUE 'ok' BEFORE 'happy'",
        "CREATE TABLE t (gone int, a int) WITH (autovacuum_enabled = off, fillfactor = 70)",
        "INSERT INTO t VALUES (1, 1)",
        "ALTER TABLE t DROP COLUMN gone",
        "ALTER TABLE t ADD COLUMN b text NOT NULL DEFAULT 'x'",
        "ALTER TABLE t ADD CONSTRAINT t_key UNIQUE (b, a)",
        // It leaves an ACL that says what no ACL does.
        "REVOKE ALL ON t FROM PUBLIC",
    ];
    let kept = [
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
        "CREATE TABLE t (a int, b text DEFAULT 'x' NOT NULL, CONSTRAINT t_key UNIQUE (b, a))
           WITH (fillfactor = 70, autovacuum_enabled = false)",
    ];
    assert_eq!(lost(&written, &kept).await?, "");
    Ok(())
}

#[tokio::test]
async fn test_only_a_few_objects_are_named_for_each_setting() -> Result<()> {
    if pg_version().await < 14 {
        return Ok(());
    }
    let tables: Vec<String> = (1..=7)
        .map(|n| format!("CREATE TABLE t{n} (id int)"))
        .collect();
    let full = (1..=7).map(|n| format!("ALTER TABLE t{n} REPLICA IDENTITY FULL"));
    let written: Vec<String> = tables.iter().cloned().chain(full).collect();
    let written: Vec<&str> = written.iter().map(String::as_str).collect();
    let kept: Vec<&str> = tables.iter().map(String::as_str).collect();
    assert_eq!(
        lost(&written, &kept).await?,
        "  - pg_class.relreplident: table public.t1, table public.t2, table public.t3, \
         table public.t4, table public.t5, and 2 more"
    );
    Ok(())
}

#[tokio::test]
async fn test_a_schema_loses_nothing_to_itself() -> Result<()> {
    assert_eq!(lost(every_kind::SCHEMA, every_kind::SCHEMA).await?, "");
    Ok(())
}
