//! What has to work for every kind of object: creating it, dropping it, and
//! keeping its comments and privileges.

use crate::helpers::every_kind;
use crate::helpers::harness::with_test_db;
use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::diff::grants::default_public_privileges;
use pgmt::diff::operations::{CommentOperation, SqlRenderer};

/// The fixture, and a comment on everything in it that can have one.
async fn commented_schema() -> Result<Vec<String>> {
    let mut sql: Vec<String> = every_kind::SCHEMA.iter().map(|s| s.to_string()).collect();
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
    let schema = commented_schema().await?;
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
