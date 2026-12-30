//! What has to work for every kind of object: creating it, dropping it, and
//! keeping its comments and privileges.

use crate::helpers::every_kind;
use crate::helpers::harness::with_test_db;
use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::diff::grants::default_public_privileges;
use pgmt::diff::operations::{CommentOperation, SqlRenderer};

/// The schema, and a comment on everything in it that can have one.
async fn commented(schema: &[&str]) -> Result<Vec<String>> {
    let mut sql: Vec<String> = schema.iter().map(|s| s.to_string()).collect();
    let catalog = with_test_db(async |db| {
        for statement in &sql {
            db.execute(statement).await;
        }
        Catalog::load_unfiltered(db.pool()).await
    })
    .await?;
    every_kind::assert_present(&catalog);
    for (target, _) in catalog.objects().iter().flat_map(|o| o.comment_targets()) {
        let comment = format!("about {target:?}");
        let set = CommentOperation::Set { target, comment };
        sql.extend(set.to_sql().into_iter().map(|rendered| rendered.sql));
    }
    Ok(sql)
}

#[tokio::test]
async fn test_every_kind_is_created_with_its_comments_and_privileges() -> Result<()> {
    let schema = commented(every_kind::SCHEMA).await?;
    let schema: Vec<&str> = schema.iter().map(String::as_str).collect();
    let helper = MigrationTestHelper::new().await;
    helper
        .run_migration_test(&[], &[], &schema, |_, created| {
            every_kind::assert_present(created);
            for object in created.objects() {
                for (target, comment) in object.comment_targets() {
                    let expected = format!("about {target:?}");
                    assert_eq!(comment, Some(expected), "comment on {target:?}");
                }
                // PostgreSQL gives an owner privileges on whatever can have any.
                let id = object.id();
                let has_privileges = created.grants.iter().any(|g| g.target.object == id);
                let public = id.to_string() == "schema public";
                assert_eq!(
                    has_privileges,
                    default_public_privileges(&id).is_some() && !public,
                    "privileges on {id}"
                );
            }
            Ok(())
        })
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_every_kind_is_dropped() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    helper
        .run_migration_test(&[], every_kind::SCHEMA, &[], |_, left| {
            let left: Vec<String> = left.objects().iter().map(|o| o.id().to_string()).collect();
            assert_eq!(left, ["schema public"]);
            Ok(())
        })
        .await?;
    Ok(())
}

/// One object of every kind whose own name can be anything, with names that mean
/// something else unless they are quoted: capitals, a dot, a quote and a keyword.
const AWKWARD_NAMES: &[&str] = &[
    "CREATE EXTENSION \"uuid-ossp\"",
    r#"CREATE SCHEMA "My.App""#,
    r#"CREATE TYPE "My.App"."Sta.tus" AS ENUM ('It''s "on"', 'off')"#,
    r#"CREATE COLLATION "My.App"."Co.ll" (locale = 'C')"#,
    r#"CREATE TYPE "My.App"."Po.int" AS ("user" integer, "Mixed.Case" text COLLATE "My.App"."Co.ll", "qu""ote" "My.App"."Sta.tus")"#,
    r#"CREATE TYPE "My.App"."Sp.an" AS RANGE (SUBTYPE = text, COLLATION = "My.App"."Co.ll")"#,
    r#"CREATE DOMAIN "My.App"."E.mail" AS text COLLATE "My.App"."Co.ll" DEFAULT 'a@b' CONSTRAINT "Has.At" CHECK (VALUE LIKE '%@%')"#,
    r#"CREATE SEQUENCE "My.App"."Coun.ter""#,
    r#"CREATE TABLE "My.App"."Us.ers" (
        "I.d" serial,
        "user" "My.App"."E.mail" NOT NULL,
        "Sta.te" "My.App"."Sta.tus" NOT NULL DEFAULT 'off',
        "Nex.t" bigint DEFAULT nextval('"My.App"."Coun.ter"'),
        "Tw.ice" bigint GENERATED ALWAYS AS ("I.d" * 2) STORED,
        CONSTRAINT "P.k" PRIMARY KEY ("I.d"),
        CONSTRAINT "Posi.tive" CHECK ("I.d" > 0),
        CONSTRAINT "Uni.que" UNIQUE ("user", "Sta.te")
    )"#,
    r#"CREATE TABLE "My.App"."Or.ders" (
        "User.Id" integer CONSTRAINT "F.k" REFERENCES "My.App"."Us.ers" ("I.d") ON DELETE CASCADE,
        CONSTRAINT "Ex.cl" EXCLUDE USING btree ("User.Id" WITH =)
    )"#,
    r#"CREATE TABLE "My.App"."Vis.its" ("Da.y" date PRIMARY KEY, "No.te" text) PARTITION BY RANGE ("Da.y")"#,
    r#"CREATE TABLE "My.App"."Vis.its 2026" PARTITION OF "My.App"."Vis.its" FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')"#,
    r#"CREATE INDEX "I.dx" ON "My.App"."Us.ers" ("Sta.te" DESC, lower("user")) INCLUDE ("I.d") WHERE "I.d" > 5"#,
    r#"CREATE VIEW "My.App"."Vi.ew" AS SELECT "I.d", "user" AS "order" FROM "My.App"."Us.ers""#,
    r#"CREATE MATERIALIZED VIEW "My.App"."Mat.view" AS SELECT "I.d", "user" AS "order" FROM "My.App"."Us.ers""#,
    r#"CREATE UNIQUE INDEX "Mat.idx" ON "My.App"."Mat.view" ("order")"#,
    r#"GRANT SELECT ("order") ON "My.App"."Mat.view" TO test_read_only"#,
    r#"CREATE FUNCTION "My.App"."To.uch"() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'"#,
    r#"CREATE TRIGGER "Tri.g" BEFORE UPDATE OF "user" ON "My.App"."Us.ers" FOR EACH ROW EXECUTE FUNCTION "My.App"."To.uch"()"#,
    r#"ALTER TABLE "My.App"."Us.ers" ENABLE ROW LEVEL SECURITY"#,
    r#"CREATE POLICY "Pol.icy" ON "My.App"."Us.ers" USING ("I.d" > 0)"#,
    r#"CREATE PROCEDURE "My.App"."No.op"("Ar.g" "My.App"."Sta.tus") LANGUAGE plpgsql AS 'BEGIN END'"#,
    r#"CREATE FUNCTION "My.App"."Com.bine"("Le.ft" integer, "right" integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT $1 + $2'"#,
    r#"CREATE OPERATOR "My.App".=== (LEFTARG = integer, RIGHTARG = integer, FUNCTION = "My.App"."Com.bine")"#,
    r#"CREATE AGGREGATE "My.App"."To.tal" (integer) (SFUNC = "My.App"."Com.bine", STYPE = integer, INITCOND = '0')"#,
    r#"CREATE FUNCTION "My.App"."Ca.st"("My.App"."E.mail") RETURNS "My.App"."Sta.tus" LANGUAGE sql IMMUTABLE AS $$ SELECT 'off'::"My.App"."Sta.tus" $$"#,
    r#"CREATE CAST ("My.App"."E.mail" AS "My.App"."Sta.tus") WITH FUNCTION "My.App"."Ca.st"("My.App"."E.mail")"#,
    r#"GRANT SELECT ("user"), UPDATE ("Sta.te") ON "My.App"."Us.ers" TO test_read_only"#,
    r#"GRANT USAGE ON SCHEMA "My.App" TO test_read_only"#,
    r#"GRANT EXECUTE ON FUNCTION "My.App"."Com.bine"(integer, integer) TO test_read_only"#,
];

/// Settling the target fails if pgmt's SQL creates anything under another name.
#[tokio::test]
async fn test_names_that_need_quotes_are_kept() -> Result<()> {
    let schema = commented(AWKWARD_NAMES).await?;
    let schema: Vec<&str> = schema.iter().map(String::as_str).collect();
    let helper = MigrationTestHelper::new().await;
    helper
        .run_migration_test(&[], &[], &schema, |_, created| {
            every_kind::assert_present(created);
            let names: Vec<&str> = created.types.iter().map(|t| t.name.as_str()).collect();
            assert_eq!(names, ["Po.int", "Sp.an", "Sta.tus"]);
            Ok(())
        })
        .await?;
    helper
        .run_migration_test(&[], &schema, &[], |_, _| Ok(()))
        .await?;
    Ok(())
}
