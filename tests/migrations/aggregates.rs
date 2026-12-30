use crate::helpers::harness::with_test_db;
use crate::helpers::migration::MigrationTestHelper;
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::catalog::grant::GranteeType;
use pgmt::catalog::id::DbObjectId;
use pgmt::diff::operations::{AggregateOperation, MigrationStep};
use pgmt::diff::plan;

/// Helper SQL to create a state transition function for testing
fn create_sfunc_sql(schema: &str, name: &str) -> String {
    format!(
        "CREATE FUNCTION {schema}.{name}(state text, val text) RETURNS text AS $$
         BEGIN
             IF state IS NULL OR state = '' THEN
                 RETURN val;
             ELSE
                 RETURN state || ', ' || val;
             END IF;
         END;
         $$ LANGUAGE plpgsql"
    )
}

#[tokio::test]
async fn test_create_aggregate_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema and sfunc
            &[
                "CREATE SCHEMA test_schema",
                &create_sfunc_sql("test_schema", "concat_sfunc"),
            ],
            // Initial DB: nothing extra
            &[],
            // Target DB: create aggregate
            &[
                "CREATE AGGREGATE test_schema.group_concat(text) (
                    SFUNC = test_schema.concat_sfunc,
                    STYPE = text,
                    INITCOND = ''
                )",
            ],
            |steps, final_catalog| -> Result<()> {
                // Should have a Create step for the aggregate
                let create_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Aggregate(AggregateOperation::Create { aggregate })
                            if aggregate.name == "group_concat")
                    })
                    .expect("Should have Create Aggregate step");

                match create_step {
                    MigrationStep::Aggregate(AggregateOperation::Create { aggregate }) => {
                        assert_eq!(aggregate.schema, "test_schema");
                        assert_eq!(aggregate.name, "group_concat");
                        assert_eq!(aggregate.arguments, "text");
                        assert!(aggregate.definition.contains("SFUNC"));
                        assert!(aggregate.definition.contains("STYPE"));
                    }
                    _ => panic!("Expected Create Aggregate step"),
                }

                // Verify final state
                assert_eq!(final_catalog.aggregates.len(), 1);
                let created_agg = &final_catalog.aggregates[0];
                assert_eq!(created_agg.schema, "test_schema");
                assert_eq!(created_agg.name, "group_concat");

                Ok(())
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_drop_aggregate_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema and sfunc
            &[
                "CREATE SCHEMA test_schema",
                &create_sfunc_sql("test_schema", "concat_sfunc"),
            ],
            // Initial DB: has aggregate
            &[
                "CREATE AGGREGATE test_schema.group_concat(text) (
                    SFUNC = test_schema.concat_sfunc,
                    STYPE = text
                )",
            ],
            // Target DB: aggregate removed
            &[],
            |steps, final_catalog| -> Result<()> {
                // Should have a Drop step
                let drop_step = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Aggregate(AggregateOperation::Drop { identifier })
                            if identifier.name == "group_concat")
                    })
                    .expect("Should have Drop Aggregate step");

                match drop_step {
                    MigrationStep::Aggregate(AggregateOperation::Drop { identifier }) => {
                        assert_eq!(identifier.schema, "test_schema");
                        assert_eq!(identifier.name, "group_concat");
                        assert_eq!(identifier.arguments, "text");
                    }
                    _ => panic!("Expected Drop Aggregate step"),
                }

                // Aggregates can be recreated from schema, so DROP is not destructive
                assert!(!drop_step.has_destructive_sql());

                // Verify final state - no aggregates
                assert_eq!(final_catalog.aggregates.len(), 0);

                Ok(())
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_replace_aggregate_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema and sfunc
            &[
                "CREATE SCHEMA test_schema",
                &create_sfunc_sql("test_schema", "concat_sfunc"),
            ],
            // Initial DB: aggregate with empty INITCOND
            &["CREATE AGGREGATE test_schema.group_concat(text) (
                    SFUNC = test_schema.concat_sfunc,
                    STYPE = text,
                    INITCOND = ''
                )"],
            // Target DB: aggregate with different INITCOND (same name, same args)
            // Note: We create a new aggregate with INITCOND = 'N/A' - the test helper
            // handles this by comparing initial and target catalogs
            &["CREATE AGGREGATE test_schema.group_concat(text) (
                    SFUNC = test_schema.concat_sfunc,
                    STYPE = text,
                    INITCOND = 'N/A'
                )"],
            |steps, final_catalog| -> Result<()> {
                assert!(
                    matches!(
                        steps,
                        [
                            MigrationStep::Aggregate(AggregateOperation::Drop { .. }),
                            MigrationStep::Aggregate(AggregateOperation::Create { .. }),
                            // The drop discards the privileges, so they are stated again.
                            MigrationStep::Grant(_),
                        ]
                    ),
                    "expected a drop and a create, got: {steps:#?}"
                );

                // Verify final state
                assert_eq!(final_catalog.aggregates.len(), 1);
                assert_eq!(
                    final_catalog.aggregates[0].initial_value,
                    Some("N/A".to_string())
                );

                Ok(())
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_aggregate_comment_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema, sfunc, and aggregate
            &[
                "CREATE SCHEMA test_schema",
                &create_sfunc_sql("test_schema", "concat_sfunc"),
                "CREATE AGGREGATE test_schema.group_concat(text) (
                    SFUNC = test_schema.concat_sfunc,
                    STYPE = text
                )",
            ],
            // Initial DB: nothing extra
            &[],
            // Target DB: add comment
            &["COMMENT ON AGGREGATE test_schema.group_concat(text) IS 'Concatenates text values'"],
            |steps, final_catalog| -> Result<()> {
                // Should have a Comment step
                let comment_step = steps
                    .iter()
                    .find(|s| matches!(s, MigrationStep::Comment(_)))
                    .expect("Should have Comment Aggregate step");

                match comment_step {
                    MigrationStep::Comment(_) => {
                        // Comment operation found
                    }
                    _ => panic!("Expected Comment Aggregate step"),
                }

                // Verify final state
                assert_eq!(final_catalog.aggregates.len(), 1);
                assert_eq!(
                    final_catalog.aggregates[0].comment,
                    Some("Concatenates text values".to_string())
                );

                Ok(())
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_aggregate_with_finalfunc_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema only
            &["CREATE SCHEMA test_schema"],
            // Initial DB: nothing
            &[],
            // Target DB: aggregate with sfunc and finalfunc
            &[
                "CREATE FUNCTION test_schema.sum_sfunc(state integer, val integer) RETURNS integer AS $$
                 BEGIN RETURN COALESCE(state, 0) + COALESCE(val, 0); END;
                 $$ LANGUAGE plpgsql",
                "CREATE FUNCTION test_schema.avg_final(state integer) RETURNS numeric AS $$
                 BEGIN RETURN state::numeric / 2; END;
                 $$ LANGUAGE plpgsql",
                "CREATE AGGREGATE test_schema.custom_avg(integer) (
                    SFUNC = test_schema.sum_sfunc,
                    STYPE = integer,
                    FINALFUNC = test_schema.avg_final,
                    INITCOND = '0'
                )",
            ],
            |steps, final_catalog| -> Result<()> {
                // Should have Create steps for functions and aggregate
                let agg_create = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Aggregate(AggregateOperation::Create { aggregate })
                            if aggregate.name == "custom_avg")
                    })
                    .expect("Should have Create Aggregate step");

                match agg_create {
                    MigrationStep::Aggregate(AggregateOperation::Create { aggregate }) => {
                        assert_eq!(aggregate.final_func, Some("avg_final".to_string()));
                        assert!(aggregate.definition.contains("FINALFUNC"));
                    }
                    _ => panic!("Expected Create Aggregate step"),
                }

                // Verify final state
                assert_eq!(final_catalog.aggregates.len(), 1);
                let agg = &final_catalog.aggregates[0];
                assert_eq!(agg.final_func, Some("avg_final".to_string()));

                Ok(())
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_aggregate_dependency_ordering() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            // Both DBs: schema only
            &["CREATE SCHEMA test_schema"],
            // Initial DB: nothing
            &[],
            // Target DB: sfunc and aggregate (aggregate depends on sfunc)
            &[
                &create_sfunc_sql("test_schema", "my_sfunc"),
                "CREATE AGGREGATE test_schema.my_agg(text) (
                    SFUNC = test_schema.my_sfunc,
                    STYPE = text
                )",
            ],
            |steps, _final_catalog| -> Result<()> {
                // Find indices of function create and aggregate create
                let func_idx = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::Function(op)
                            if matches!(op, pgmt::diff::operations::FunctionOperation::Create { name, .. }
                                if name == "my_sfunc"))
                    })
                    .expect("Should have Create Function step");

                let agg_idx = steps
                    .iter()
                    .position(|s| {
                        matches!(s, MigrationStep::Aggregate(AggregateOperation::Create { aggregate })
                            if aggregate.name == "my_agg")
                    })
                    .expect("Should have Create Aggregate step");

                // Function should come before aggregate
                assert!(
                    func_idx < agg_idx,
                    "Function (index {}) should be created before aggregate (index {})",
                    func_idx,
                    agg_idx
                );

                Ok(())
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_aggregate_with_array_state_type_migration() -> Result<()> {
    let helper = MigrationTestHelper::new().await;

    helper
        .run_migration_test(
            &["CREATE SCHEMA test_schema"],
            &[],
            &[
                "CREATE TYPE test_schema.item AS (id integer, name text)",
                "CREATE FUNCTION test_schema.item_collect_sfunc(state test_schema.item[], val test_schema.item) RETURNS test_schema.item[] AS $$
                 BEGIN RETURN COALESCE(state, ARRAY[]::test_schema.item[]) || val; END;
                 $$ LANGUAGE plpgsql",
                "CREATE AGGREGATE test_schema.collect_items(test_schema.item) (
                    SFUNC = test_schema.item_collect_sfunc,
                    STYPE = test_schema.item[]
                )",
            ],
            |steps, final_catalog| -> Result<()> {
                let agg_create = steps
                    .iter()
                    .find(|s| {
                        matches!(s, MigrationStep::Aggregate(AggregateOperation::Create { aggregate })
                            if aggregate.name == "collect_items")
                    })
                    .expect("Should have Create Aggregate step");

                match agg_create {
                    MigrationStep::Aggregate(AggregateOperation::Create { aggregate }) => {
                        assert!(aggregate.definition.contains(r#"STYPE = "test_schema"."item"[]"#));
                    }
                    _ => panic!("Expected Create Aggregate step"),
                }

                assert_eq!(final_catalog.aggregates.len(), 1);
                let agg = &final_catalog.aggregates[0];
                assert_eq!(agg.state_type, "item");
                assert!(agg.state_type_formatted.contains("item[]"));

                Ok(())
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn test_aggregate_cascade_on_function_drop() -> Result<()> {
    with_test_db(async |initial_db| {
        with_test_db(async |target_db| {
            // Initial: composite type, function using it, aggregate using that function
            initial_db
                .execute("CREATE TYPE item AS (id INT, score SMALLINT)")
                .await;
            initial_db
                .execute(
                    "CREATE FUNCTION sum_scores(state BIGINT, next item) RETURNS BIGINT
                     AS $$ SELECT state + next.score; $$ LANGUAGE sql",
                )
                .await;
            initial_db
                .execute("CREATE AGGREGATE total_score(item) (SFUNC = sum_scores, STYPE = BIGINT)")
                .await;

            // Target: an attribute changes its type → type drops/recreates →
            // function cascades → aggregate should cascade
            target_db
                .execute("CREATE TYPE item AS (id INT, score INT)")
                .await;
            target_db
                .execute(
                    "CREATE FUNCTION sum_scores(state BIGINT, next item) RETURNS BIGINT
                     AS $$ SELECT state + next.score; $$ LANGUAGE sql",
                )
                .await;
            target_db
                .execute("CREATE AGGREGATE total_score(item) (SFUNC = sum_scores, STYPE = BIGINT)")
                .await;

            let initial_catalog = Catalog::load_unfiltered(initial_db.pool()).await?;
            let target_catalog = Catalog::load_unfiltered(target_db.pool()).await?;

            let steps = plan(&initial_catalog, &target_catalog)?;

            // The aggregate should cascade (depends on function, which depends on type)
            let drop_agg = steps.iter().any(|s| {
                matches!(s, MigrationStep::Aggregate(AggregateOperation::Drop { identifier })
                    if identifier.name == "total_score")
            });
            let create_agg = steps.iter().any(|s| {
                matches!(s, MigrationStep::Aggregate(AggregateOperation::Create { aggregate })
                    if aggregate.name == "total_score")
            });
            assert!(drop_agg, "Should have DROP AGGREGATE for total_score");
            assert!(create_agg, "Should have CREATE AGGREGATE for total_score");

            Ok(())
        })
        .await
    })
    .await
}

/// Changing an aggregate drops and creates it. The drop discards its
/// privileges, so the plan restores them.
#[tokio::test]
async fn test_replaced_aggregate_keeps_its_grants() -> Result<()> {
    let helper = MigrationTestHelper::new().await;
    let sfunc = create_sfunc_sql("test_schema", "concat_sfunc");
    let aggregate = |initcond: &str| {
        format!(
            "CREATE AGGREGATE test_schema.group_concat(text) (
                SFUNC = test_schema.concat_sfunc, STYPE = text, INITCOND = '{initcond}')"
        )
    };
    let revoke = "REVOKE ALL ON FUNCTION test_schema.group_concat(text) FROM PUBLIC";
    let grant = "GRANT EXECUTE ON FUNCTION test_schema.group_concat(text) TO test_app_user";

    // The helper checks that the migrated catalog matches the target.
    helper
        .run_migration_test(
            &["CREATE SCHEMA test_schema", &sfunc],
            &[&aggregate(""), revoke, grant],
            &[&aggregate("N/A"), revoke, grant],
            |_, final_catalog| {
                let grantees: Vec<_> = final_catalog
                    .grants
                    .iter()
                    .filter(|g| matches!(g.target.object, DbObjectId::Aggregate { .. }))
                    .map(|g| g.grantee.clone())
                    .collect();
                assert!(grantees.contains(&GranteeType::Role("test_app_user".to_string())));
                assert!(!grantees.contains(&GranteeType::Public));
                Ok(())
            },
        )
        .await?;
    Ok(())
}

/// Over whole rows, or with `ORDER BY` between its arguments, an aggregate is
/// written in another way than a function, except in a `GRANT`.
#[tokio::test]
async fn test_aggregates_over_rows_and_ordered_sets() -> Result<()> {
    let aggregates = [
        "CREATE FUNCTION keep(state anyelement, value anyelement) RETURNS anyelement
         LANGUAGE sql IMMUTABLE AS 'SELECT value'",
        "CREATE FUNCTION keep_any(state int, VARIADIC \"any\") RETURNS int
         LANGUAGE internal IMMUTABLE AS 'int4pl'",
        "CREATE AGGREGATE rows(*) (SFUNC = int8inc, STYPE = int8, INITCOND = '0')",
        "CREATE AGGREGATE last(ORDER BY anyelement) (SFUNC = keep, STYPE = anyelement)",
        "CREATE AGGREGATE ranked(int, VARIADIC \"any\" ORDER BY VARIADIC \"any\")
         (SFUNC = keep_any, STYPE = int)",
        "CREATE AGGREGATE mode_of(int ORDER BY int) (SFUNC = int4_sum_two, STYPE = int)",
    ];
    let sum = "CREATE FUNCTION int4_sum_two(int, int) RETURNS int LANGUAGE sql IMMUTABLE
               AS 'SELECT $1 + $2'";
    let mut schema = vec![sum];
    schema.extend(aggregates);
    let attached = [
        "COMMENT ON AGGREGATE rows(*) IS 'rows'",
        "COMMENT ON AGGREGATE last(ORDER BY anyelement) IS 'last'",
        "COMMENT ON AGGREGATE ranked(int, VARIADIC \"any\" ORDER BY VARIADIC \"any\") IS 'ranked'",
        "COMMENT ON AGGREGATE mode_of(int ORDER BY int) IS 'mode'",
        "GRANT EXECUTE ON FUNCTION rows() TO test_read_only",
        "GRANT EXECUTE ON FUNCTION last(anyelement) TO test_read_only",
        "GRANT EXECUTE ON FUNCTION ranked(int, VARIADIC \"any\") TO test_read_only",
        "GRANT EXECUTE ON FUNCTION mode_of(int, int) TO test_read_only",
    ];
    let with_attached = [schema.as_slice(), attached.as_slice()].concat();
    for (old, new) in [
        (&[][..], with_attached.as_slice()),
        (&schema, &with_attached),
        (&with_attached, &schema),
        (&with_attached, &[]),
    ] {
        MigrationTestHelper::new()
            .await
            .run_migration_test(&[], old, new, |_, _| Ok(()))
            .await?;
    }
    Ok(())
}
