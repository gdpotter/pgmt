use crate::helpers::harness::with_test_db;
use crate::helpers::migration::{MigrationTestHelper, reordered};
use anyhow::Result;
use pgmt::catalog::Catalog;
use pgmt::diff::operations::{MigrationStep, SqlRenderer};
use pgmt::diff::{plan, plan_annotated};

fn sql(steps: &[MigrationStep]) -> Vec<String> {
    let rendered = steps.iter().flat_map(|step| step.to_sql());
    rendered.map(|r| r.sql.replace('\n', " ")).collect()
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

/// The statements that get a database from one schema to the other, which are run.
async fn migrate(old: &[&str], new: &[&str]) -> Result<Vec<String>> {
    let helper = MigrationTestHelper::new().await;
    let steps = helper
        .run_migration_test(&[], old, new, |_, _| Ok(()))
        .await?;
    migrate_in_another_order(old, new).await?;
    Ok(sql(&steps))
}

/// The planned order can be right although a dependency is missing.
async fn migrate_in_another_order(old: &[&str], new: &[&str]) -> Result<()> {
    let new = catalog(new).await?;
    with_test_db(async |db| {
        for statement in old {
            db.execute(statement).await;
        }
        let old = Catalog::load_unfiltered(db.pool()).await?;
        let planned = plan_annotated(&old, &new, &mut |_| Ok(None))?;
        for step in reordered(&planned) {
            for rendered in step.to_sql() {
                db.execute(&rendered.sql).await;
            }
        }
        let left = plan(&Catalog::load_unfiltered(db.pool()).await?, &new)?;
        assert!(left.is_empty(), "{:#?}", sql(&left));
        Ok(())
    })
    .await
}

const EVENTS: &str = "CREATE TABLE events (id int NOT NULL, at date NOT NULL, note text,
    PRIMARY KEY (id, at)) PARTITION BY RANGE (at)";
const E26: &str = "CREATE TABLE events_2026 PARTITION OF events
    FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')";
const E27: &str = "CREATE TABLE events_2027 PARTITION OF events
    FOR VALUES FROM ('2027-01-01') TO ('2028-01-01')";
const REST: &str = "CREATE TABLE events_rest PARTITION OF events DEFAULT";

#[tokio::test]
async fn test_create_with_partitions_of_every_kind() -> Result<()> {
    let statements = migrate(
        &[],
        &[
            EVENTS,
            E26,
            REST,
            "CREATE INDEX events_note ON events (note)",
            "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
            "CREATE TRIGGER t BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION f()",
            "CREATE TABLE refs (id int, at date, FOREIGN KEY (id, at) REFERENCES events)",
            "CREATE TABLE regions (region text, id int) PARTITION BY LIST (region)",
            "CREATE TABLE regions_eu PARTITION OF regions FOR VALUES IN ('de', NULL)
                PARTITION BY HASH (id)",
            "CREATE TABLE regions_eu_0 PARTITION OF regions_eu
                FOR VALUES WITH (MODULUS 2, REMAINDER 0)",
            "CREATE FUNCTION bucket(int) RETURNS int IMMUTABLE LANGUAGE sql AS 'SELECT $1 / 10'",
            "CREATE TABLE buckets (id int) PARTITION BY RANGE (bucket(id))",
        ],
    )
    .await?;
    for once in [
        "CREATE INDEX",
        "CREATE TRIGGER",
        "PRIMARY KEY",
        "FOREIGN KEY",
    ] {
        let count = statements.iter().filter(|sql| sql.contains(once)).count();
        assert_eq!(count, 1, "{once}: {statements:#?}");
    }
    Ok(())
}

/// What a partition has of its own is kept, and set again when a change to the
/// parent goes over it.
#[tokio::test]
async fn test_partition_keeps_what_is_its_own() -> Result<()> {
    let parent = |default| {
        format!(
            "CREATE TABLE t (id int DEFAULT {default}, at date, note text) PARTITION BY RANGE (at)"
        )
    };
    let (one, two) = (parent(1), parent(2));
    let own = [
        "CREATE TABLE t_26 PARTITION OF t (CONSTRAINT own CHECK (id > 0))
            FOR VALUES FROM ('2026-01-01') TO ('2027-01-01') WITH (fillfactor = 70)",
        "CREATE TABLE t_27 PARTITION OF t FOR VALUES FROM ('2027-01-01') TO ('2028-01-01')",
        "ALTER TABLE t_26 ALTER id SET DEFAULT 7, ALTER note SET NOT NULL",
        "CREATE INDEX t_26_note ON t_26 (note)",
        "COMMENT ON TABLE t_26 IS 'this year'",
        "GRANT SELECT ON t_26 TO test_app_user",
    ];
    let old: Vec<&str> = [&[one.as_str()], own.as_slice()].concat();
    let new: Vec<&str> = [&[two.as_str()], own.as_slice()].concat();
    migrate(&[], &old).await?;
    assert_eq!(
        migrate(&old, &new).await?,
        [
            "ALTER TABLE \"public\".\"t\" ALTER COLUMN \"id\" SET DEFAULT 2;",
            "ALTER TABLE \"public\".\"t_26\" ALTER COLUMN \"id\" SET DEFAULT 7;",
        ]
    );
    Ok(())
}

/// Two levels down, the default is set by a change to the top, set back by one in
/// the middle, and that one reaches the bottom too.
#[tokio::test]
async fn test_changes_reach_partitions_of_partitions() -> Result<()> {
    let schema = |top: i32| {
        [
            format!("CREATE TABLE t (id int DEFAULT {top}, k int) PARTITION BY LIST (k)"),
            "CREATE TABLE t_1 PARTITION OF t FOR VALUES IN (1) PARTITION BY LIST (k)".to_string(),
            "CREATE TABLE t_1_1 PARTITION OF t_1 FOR VALUES IN (1)".to_string(),
            "ALTER TABLE t_1 ALTER id SET DEFAULT 5".to_string(),
            "ALTER TABLE t_1_1 ALTER id SET DEFAULT 9".to_string(),
        ]
    };
    let (old, new) = (schema(1), schema(2));
    let statements = migrate(
        &old.each_ref().map(String::as_str),
        &new.each_ref().map(String::as_str),
    )
    .await?;
    assert_eq!(statements.len(), 3, "{statements:#?}");
    Ok(())
}

/// One statement for all partitions, and what is in its way on any of them is
/// recreated.
#[tokio::test]
async fn test_columns_change_through_the_parent() -> Result<()> {
    let on_partition = [
        "CREATE VIEW notes AS SELECT note FROM t_26",
        "CREATE INDEX t_26_note ON t_26 (note)",
    ];
    let partition = "CREATE TABLE t_26 PARTITION OF t FOR VALUES IN (26)";
    let old = "CREATE TABLE t (year int, note varchar(10), gone int) PARTITION BY LIST (year)";
    let new = "CREATE TABLE t (year int, note text, added int NOT NULL DEFAULT 3)
        PARTITION BY LIST (year)";
    let statements = migrate(
        &[&[old, partition], on_partition.as_slice()].concat(),
        &[&[new, partition], on_partition.as_slice()].concat(),
    )
    .await?;
    let on_t26 = |sql: &&String| sql.starts_with("ALTER TABLE \"public\".\"t_26\"");
    assert_eq!(
        statements.iter().filter(on_t26).count(),
        0,
        "{statements:#?}"
    );
    let drops = statements.iter().filter(|sql| sql.starts_with("DROP"));
    assert_eq!(
        drops.collect::<Vec<_>>(),
        ["DROP VIEW \"public\".\"notes\";"]
    );
    Ok(())
}

#[tokio::test]
async fn test_add_and_drop_partitions() -> Result<()> {
    let index = "CREATE INDEX events_2026_note ON events_2026 (note)";
    assert_eq!(
        migrate(&[EVENTS, E26, index], &[EVENTS, E27]).await?,
        [
            "DROP TABLE \"public\".\"events_2026\";",
            "CREATE TABLE \"public\".\"events_2027\" PARTITION OF \"public\".\"events\" \
             FOR VALUES FROM ('2027-01-01') TO ('2028-01-01');",
        ]
    );
    assert_eq!(
        migrate(&[EVENTS, E26, index, E27], &[]).await?,
        ["DROP TABLE \"public\".\"events\";"]
    );
    Ok(())
}

/// The rows stay, and nothing is built again.
#[tokio::test]
async fn test_changed_bounds() -> Result<()> {
    let wider = E26.replace("2027", "2028");
    let index = "CREATE INDEX events_note ON events (note)";
    assert_eq!(
        migrate(&[EVENTS, index, E26], &[EVENTS, index, &wider]).await?,
        [
            "ALTER TABLE \"public\".\"events\" DETACH PARTITION \"public\".\"events_2026\";",
            "ALTER TABLE \"public\".\"events\" ATTACH PARTITION \"public\".\"events_2026\" \
             FOR VALUES FROM ('2026-01-01') TO ('2028-01-01');",
        ]
    );
    Ok(())
}

/// A detached table has the keys and indexes it got from its parent as its own,
/// and one that is attached needs what the parent has.
#[tokio::test]
async fn test_detach_and_attach() -> Result<()> {
    let parent = [
        "CREATE TABLE owners (id int PRIMARY KEY)",
        "CREATE TABLE events (id int NOT NULL, at date NOT NULL, note text,
            owner int CONSTRAINT owned REFERENCES owners, CONSTRAINT positive CHECK (id > 0),
            PRIMARY KEY (id, at)) PARTITION BY RANGE (at)",
        "CREATE INDEX events_note ON events (note)",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
        "CREATE TRIGGER t BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION f()",
    ];
    let partition = [parent.as_slice(), &[E26]].concat();
    let alone = |table: &'static str| [parent.as_slice(), &[table]].concat();

    let bare =
        alone("CREATE TABLE events_2026 (id int NOT NULL, at date NOT NULL, note text, owner int)");
    let detached = migrate(&partition, &bare).await?;
    assert!(detached[0].contains("DETACH PARTITION"), "{detached:#?}");
    let attached = migrate(&bare, &partition).await?;
    let last = attached.last().expect("statements");
    assert!(last.contains("ATTACH PARTITION"), "{attached:#?}");

    let same = [
        parent.as_slice(),
        &[
            "CREATE TABLE events_2026 (id int NOT NULL, at date NOT NULL, note text,
            owner int CONSTRAINT owned REFERENCES owners, CONSTRAINT positive CHECK (id > 0),
            PRIMARY KEY (id, at))",
            "CREATE INDEX events_2026_note_idx ON events_2026 (note)",
        ],
    ]
    .concat();
    assert_eq!(migrate(&partition, &same).await?.len(), 1);
    assert_eq!(migrate(&same, &partition).await?.len(), 1);
    Ok(())
}

/// The parent changes too, and has to be done with the table first or not reach
/// it any more.
#[tokio::test]
async fn test_detach_and_attach_while_the_parent_changes() -> Result<()> {
    let old = "CREATE TABLE t (k int, a int DEFAULT 1, gone int) PARTITION BY LIST (k)";
    let new = "CREATE TABLE t (k int, a bigint DEFAULT 2, added int) PARTITION BY LIST (k)";
    let index = "CREATE INDEX t_added ON t (added)";
    let partition = "CREATE TABLE t_1 PARTITION OF t FOR VALUES IN (1)";
    let old_alone = "CREATE TABLE t_1 (k int, a int DEFAULT 1, gone int)";
    migrate(&[old, partition], &[new, index, old_alone]).await?;
    migrate(&[old, old_alone], &[new, index, partition]).await?;
    // The parent of the detached table goes.
    migrate(&[old, partition], &[old_alone]).await?;
    // It moves to another one.
    let other = "CREATE TABLE u (k int, a int DEFAULT 1, gone int) PARTITION BY LIST (k)";
    let moved = "CREATE TABLE t_1 PARTITION OF u FOR VALUES IN (2)";
    migrate(&[old, partition], &[old, other, moved]).await?;
    Ok(())
}

/// Something on or using a partition's own copy of a key needs the partition.
#[tokio::test]
async fn test_a_key_of_one_partition_can_be_referenced() -> Result<()> {
    let statements = migrate(
        &[],
        &[
            EVENTS,
            E26,
            "CREATE TABLE refs (id int, at date, FOREIGN KEY (id, at) REFERENCES events_2026)",
            "CREATE VIEW grouped AS SELECT id, at, note FROM events_2026 GROUP BY id, at",
        ],
    )
    .await?;
    assert_eq!(statements.len(), 5, "{statements:#?}");
    Ok(())
}

#[tokio::test]
async fn test_identity_and_types_of_a_partitioned_table() -> Result<()> {
    let schema = |label: &str, identity: &str| {
        [
            format!("CREATE TYPE kind AS ENUM ('a'{label})"),
            format!(
                "CREATE TABLE t (id int GENERATED {identity} AS IDENTITY, k int,
                    kind kind DEFAULT 'a') PARTITION BY LIST (k)"
            ),
            "CREATE TABLE t_1 PARTITION OF t FOR VALUES IN (1)".to_string(),
        ]
    };
    let (old, new) = (schema("", "ALWAYS"), schema(", 'b'", "BY DEFAULT"));
    let statements = migrate(
        &old.each_ref().map(String::as_str),
        &new.each_ref().map(String::as_str),
    )
    .await?;
    assert_eq!(statements.len(), 2, "{statements:#?}");
    Ok(())
}

/// A function that both the parent's and the partition's defaults call can't be
/// dropped before either stops.
#[tokio::test]
async fn test_function_in_the_defaults_is_recreated() -> Result<()> {
    let schema = |returns: &str| {
        [
            format!("CREATE FUNCTION f() RETURNS {returns} LANGUAGE sql AS 'SELECT 1'"),
            "CREATE TABLE t (k int, a bigint DEFAULT f()) PARTITION BY LIST (k)".to_string(),
            "CREATE TABLE t_1 PARTITION OF t FOR VALUES IN (1)".to_string(),
            "CREATE TABLE t_2 PARTITION OF t FOR VALUES IN (2)".to_string(),
            "ALTER TABLE t_2 ALTER a SET DEFAULT f() + 1".to_string(),
        ]
    };
    let (old, new) = (schema("int"), schema("bigint"));
    migrate(
        &old.each_ref().map(String::as_str),
        &new.each_ref().map(String::as_str),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn test_changed_partition_key_is_refused() -> Result<()> {
    let list = "CREATE TABLE t (a int, b int) PARTITION BY LIST (a)";
    let other = "CREATE TABLE t (a int, b int) PARTITION BY LIST (b)";
    let plain = "CREATE TABLE t (a int, b int)";
    let list = catalog(&[list]).await?;
    for changed in [other, plain] {
        let changed = catalog(&[changed]).await?;
        for (old, new) in [(&list, &changed), (&changed, &list)] {
            let error = plan(old, new).expect_err("must be refused").to_string();
            assert!(error.contains("Table public.t is"), "{error}");
        }
    }
    assert!(plan(&list, &catalog(&[]).await?).is_ok());
    Ok(())
}

/// Grouping by the primary key of a partition depends on the partition's own copy
/// of its parent's key.
#[tokio::test]
async fn test_view_grouped_by_the_key_of_a_partition() -> Result<()> {
    let view = "CREATE VIEW notes AS SELECT id, at, note FROM events_2026 GROUP BY id, at";
    let keyed = [EVENTS, E26, view];
    let created = migrate(&[], &keyed).await?;
    assert!(
        created.last().is_some_and(|sql| sql.contains("VIEW")),
        "{created:#?}"
    );

    let bare = EVENTS.replace("PRIMARY KEY (id, at)", "UNIQUE (id, at)");
    migrate(&keyed, &[&bare, E26]).await?;
    migrate(&[&bare, E26], &keyed).await?;

    let renamed = EVENTS.replace("PRIMARY KEY", "CONSTRAINT other PRIMARY KEY");
    migrate(&keyed, &[&renamed, E26, view]).await?;

    let alone = "CREATE TABLE events_2026 (id int, at date, note text, PRIMARY KEY (id, at))";
    migrate(&keyed, &[EVENTS, alone, view]).await?;
    migrate(&[EVENTS, alone, view], &keyed).await?;
    Ok(())
}

/// How to index a partitioned table without holding up writes.
#[tokio::test]
async fn test_index_attached_partition_by_partition() -> Result<()> {
    let at_once = catalog(&[EVENTS, E26, "CREATE INDEX events_note ON events (note)"]).await?;
    let attached = catalog(&[
        EVENTS,
        E26,
        "CREATE INDEX events_note ON ONLY events (note)",
        "CREATE INDEX CONCURRENTLY by_hand ON events_2026 (note)",
        "ALTER INDEX events_note ATTACH PARTITION by_hand",
    ])
    .await?;
    assert_eq!(sql(&plan(&attached, &at_once)?), [] as [String; 0]);
    assert_eq!(sql(&plan(&at_once, &attached)?), [] as [String; 0]);
    Ok(())
}

const REFS: &str = "CREATE TABLE refs (id int, at date, FOREIGN KEY (id, at) REFERENCES events)";

/// PostgreSQL drops a partition that a foreign key uses only once it is
/// detached, which checks that none of its rows is referenced.
#[tokio::test]
async fn test_drop_a_partition_of_a_referenced_table() -> Result<()> {
    let refs = REFS;
    let drop_26 = [
        "ALTER TABLE \"public\".\"events\" DETACH PARTITION \"public\".\"events_2026\";",
        "DROP TABLE \"public\".\"events_2026\";",
    ];
    assert_eq!(
        migrate(&[EVENTS, E26, E27, refs], &[EVENTS, E27, refs]).await?,
        drop_26
    );

    // Nothing is in the way when the foreign key goes too.
    let bare = "CREATE TABLE refs (id int, at date)";
    let statements = migrate(&[EVENTS, E26, refs], &[EVENTS, bare]).await?;
    assert_eq!(statements.len(), 2, "{statements:#?}");
    assert!(statements[0].contains("DROP CONSTRAINT"), "{statements:#?}");
    migrate(&[EVENTS, E26, refs], &[EVENTS]).await?;
    migrate(&[EVENTS, E26, refs], &[]).await?;
    Ok(())
}

#[tokio::test]
async fn test_change_nested_partitions_of_a_referenced_table() -> Result<()> {
    let refs = REFS;
    let split = format!("{E26} PARTITION BY LIST (id)");
    let one = "CREATE TABLE events_2026_1 PARTITION OF events_2026 FOR VALUES IN (1)";
    let nested = [EVENTS, &split, one, refs];
    migrate(&nested, &[EVENTS, &split, refs]).await?;
    migrate(&nested, &[EVENTS, refs]).await?;
    migrate(&[EVENTS, refs], &nested).await?;
    Ok(())
}

#[tokio::test]
async fn test_change_a_table_that_references_partitions() -> Result<()> {
    let refs = REFS;
    let wider = E26.replace("2027", "2028");
    let moved = migrate(&[EVENTS, E26, refs], &[EVENTS, &wider, refs]).await?;
    assert_eq!(moved.len(), 2, "{moved:#?}");

    let cascading = refs.replace("events)", "events ON DELETE CASCADE)");
    migrate(&[EVENTS, E26, E27, refs], &[EVENTS, E27, &cascading]).await?;

    let to_self = EVENTS.replace(
        "PRIMARY KEY (id, at)",
        "up int, PRIMARY KEY (id, at), FOREIGN KEY (up, at) REFERENCES events",
    );
    migrate(&[&to_self, E26, E27], &[&to_self, E27]).await?;
    migrate(&[], &[&to_self, E26]).await?;
    Ok(())
}

#[tokio::test]
async fn test_change_the_type_of_a_column_that_a_generated_one_reads() -> Result<()> {
    let schema = |price: &str, total: &str| {
        [
            format!(
                "CREATE TABLE t (k int, price {price} DEFAULT 1,
                 total bigint GENERATED ALWAYS AS ({total}) STORED) PARTITION BY LIST (k)"
            ),
            "CREATE TABLE t_1 PARTITION OF t FOR VALUES IN (1) PARTITION BY LIST (k)".to_string(),
            "CREATE TABLE t_1_1 PARTITION OF t_1 FOR VALUES IN (1)".to_string(),
            "CREATE INDEX total ON t_1_1 (total)".to_string(),
            "CREATE VIEW v AS SELECT total FROM t_1_1".to_string(),
        ]
    };
    let old = schema("int", "price * 2");
    let new = schema("bigint", "price * 2");
    let text = schema("text", "price::int * 2");
    let cases = [(&old, &new), (&text, &old)];
    for (old, new) in cases {
        let old: Vec<&str> = old.iter().map(String::as_str).collect();
        let new: Vec<&str> = new.iter().map(String::as_str).collect();
        migrate(&old, &new).await?;
    }
    Ok(())
}
