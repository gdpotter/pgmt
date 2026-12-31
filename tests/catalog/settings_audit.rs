//! Every column of the PostgreSQL catalogs a load reads must be accounted for.
//!
//! A setting that isn't loaded is lost: an object is created without it, and a
//! change to it plans nothing. Here each column is either loaded or left
//! out for a reason, so that one nobody thought of, or one a new version of
//! PostgreSQL adds, fails the test.
//!
//! One catalog can hold several kinds of object, and what is loaded for one kind
//! may not be for another, so the columns are listed for each.

use crate::helpers::harness::with_test_db;
use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Columns, separated by spaces, and why they are left out.
type LeftOut = (&'static str, &'static str);

/// One kind of row in a catalog.
struct Rows {
    catalog: &'static str,
    of: &'static str,
    /// Columns a query in `catalog::raw` reads.
    loaded: &'static str,
    /// Columns that reach the catalog in what a `pg_get_*` function prints.
    printed: &'static str,
    left_out: &'static [LeftOut],
}

const OWNER: &str = "pgmt doesn't manage ownership";
const STATE: &str = "state or statistics, not part of the definition";
const DERIVED: &str = "follows from the rest of the definition";
const INHERITANCE: &str = "inheritance isn't supported, and a partition's follows from being one";
const FROM_PARENT: &str = "only says whether a partition has it from its parent";
const NOT_HERE: &str = "this kind can't have it";
const UNSUPPORTED: &str = "not supported: it is lost, with a warning";

/// Columns left out for every kind of row in a catalog.
const LEFT_OUT_EVERYWHERE: &[(&str, &[LeftOut])] = &[
    (
        "pg_class",
        &[
            ("relowner", OWNER),
            (
                "relfilenode relpages reltuples relallvisible relallfrozen relfrozenxid \
                 relminmxid relrewrite",
                STATE,
            ),
            (
                "reltype reltoastrelid relhasindex relhasrules relhastriggers relhassubclass \
                 relchecks relnatts relisshared",
                DERIVED,
            ),
            ("reloftype", "typed tables aren't supported"),
        ],
    ),
    (
        "pg_attribute",
        &[
            ("attcacheoff atthasmissing attmissingval", STATE),
            ("attlen attbyval attalign atthasdef", DERIVED),
            ("attinhcount attislocal", INHERITANCE),
            ("attfdwoptions", "foreign tables aren't supported"),
        ],
    ),
    (
        "pg_constraint",
        &[
            ("connamespace conpfeqop conppeqop conffeqop", DERIVED),
            ("conislocal", INHERITANCE),
            ("coninhcount conparentid", FROM_PARENT),
        ],
    ),
    (
        "pg_index",
        &[
            ("indislive indisready indcheckxmin", STATE),
            ("indisexclusion indisprimary indimmediate", DERIVED),
        ],
    ),
    (
        "pg_type",
        &[
            ("typowner", OWNER),
            (
                "typlen typbyval typalign typstorage typarray typelem typisdefined typcategory \
                 typispreferred typdelim typinput typoutput typreceive typsend typmodin \
                 typmodout typanalyze typsubscript",
                DERIVED,
            ),
        ],
    ),
    ("pg_proc", &[("proowner", OWNER)]),
];

const ROWS: &[Rows] = &[
    Rows {
        catalog: "pg_namespace",
        of: "schemas",
        loaded: "oid nspname nspacl",
        printed: "",
        left_out: &[("nspowner", OWNER)],
    },
    Rows {
        catalog: "pg_class",
        of: "tables",
        loaded: "oid relname relnamespace relkind relacl relrowsecurity relforcerowsecurity \
                 relpersistence reloptions relispartition relpartbound",
        printed: "",
        left_out: &[
            ("reltablespace relam relreplident", UNSUPPORTED),
            ("relispopulated", NOT_HERE),
        ],
    },
    Rows {
        catalog: "pg_class",
        of: "views",
        loaded: "oid relname relnamespace relkind relacl reloptions",
        printed: "",
        left_out: &[
            ("relispartition relpartbound", NOT_HERE),
            (
                "relpersistence reltablespace relam relreplident relrowsecurity relforcerowsecurity \
             relispopulated",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_class",
        of: "materialized views",
        loaded: "oid relname relnamespace relkind relacl reloptions relispopulated",
        printed: "",
        left_out: &[
            ("relispartition relpartbound", NOT_HERE),
            ("reltablespace relam relreplident", UNSUPPORTED),
            (
                "relpersistence relrowsecurity relforcerowsecurity",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_class",
        of: "sequences",
        loaded: "oid relname relnamespace relkind relacl",
        printed: "",
        left_out: &[
            ("relispartition relpartbound", NOT_HERE),
            ("relpersistence", UNSUPPORTED),
            (
                "reloptions reltablespace relam relreplident relrowsecurity relforcerowsecurity \
             relispopulated",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_class",
        of: "indexes",
        loaded: "oid relname relnamespace relam reloptions reltablespace",
        printed: "",
        left_out: &[
            ("relpartbound", NOT_HERE),
            ("relispartition", FROM_PARENT),
            ("relkind relpersistence", DERIVED),
            (
                "relacl relreplident relrowsecurity relforcerowsecurity \
             relispopulated",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_class",
        of: "indexes of constraints",
        loaded: "oid relname relam",
        printed: "",
        left_out: &[
            ("relpartbound", NOT_HERE),
            ("relispartition", FROM_PARENT),
            ("reloptions reltablespace", UNSUPPORTED),
            ("relnamespace relkind relpersistence", DERIVED),
            (
                "relacl relreplident relrowsecurity relforcerowsecurity \
             relispopulated",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_attribute",
        of: "table columns",
        loaded: "attrelid attnum attname atttypid atttypmod attnotnull attidentity \
                 attgenerated attcollation attacl attisdropped",
        printed: "",
        left_out: &[
            ("attndims", DERIVED),
            (
                "attstorage attcompression attstattarget attoptions",
                UNSUPPORTED,
            ),
        ],
    },
    Rows {
        catalog: "pg_attribute",
        of: "view columns",
        loaded: "attrelid attnum attname atttypid atttypmod attndims attacl attisdropped",
        printed: "",
        left_out: &[
            ("attcollation", DERIVED),
            (
                "attnotnull attidentity attgenerated attstorage attcompression attstattarget \
                 attoptions",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_attribute",
        of: "materialized view columns",
        loaded: "attrelid attnum attname atttypid atttypmod attndims attacl attisdropped",
        printed: "",
        left_out: &[
            ("attcollation", DERIVED),
            (
                "attstorage attcompression attstattarget attoptions",
                UNSUPPORTED,
            ),
            ("attnotnull attidentity attgenerated", NOT_HERE),
        ],
    },
    Rows {
        catalog: "pg_attribute",
        of: "index columns",
        loaded: "",
        printed: "",
        left_out: &[
            ("attstattarget attoptions", UNSUPPORTED),
            (
                "attrelid attnum attname atttypid atttypmod attndims attcollation attstorage \
                 attcompression",
                DERIVED,
            ),
            (
                "attnotnull attidentity attgenerated attacl attisdropped",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_attribute",
        of: "composite type attributes",
        loaded: "attrelid attnum attname atttypid atttypmod attcollation attisdropped",
        printed: "",
        left_out: &[
            ("attndims attstorage", DERIVED),
            (
                "attnotnull attidentity attgenerated attacl attcompression attstattarget \
                 attoptions",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_attrdef",
        of: "defaults of table columns",
        loaded: "oid adrelid adnum adbin",
        printed: "",
        left_out: &[],
    },
    Rows {
        catalog: "pg_attrdef",
        of: "defaults of view columns",
        loaded: "",
        printed: "",
        left_out: &[("oid adrelid adnum adbin", UNSUPPORTED)],
    },
    Rows {
        catalog: "pg_constraint",
        of: "primary keys",
        loaded: "oid conname contype conrelid conkey conindid condeferrable condeferred conperiod",
        printed: "",
        left_out: &[
            ("convalidated conenforced connoinherit", DERIVED),
            (
                "contypid confrelid confkey confupdtype confdeltype confdelsetcols \
                 confmatchtype conexclop conbin",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_constraint",
        of: "unique constraints",
        loaded: "oid conname contype conrelid conkey conindid condeferrable condeferred conperiod",
        printed: "",
        left_out: &[
            ("convalidated conenforced connoinherit", DERIVED),
            (
                "contypid confrelid confkey confupdtype confdeltype confdelsetcols \
                 confmatchtype conexclop conbin",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_constraint",
        of: "foreign keys",
        loaded: "oid conname contype conrelid conkey confrelid confkey confupdtype confdeltype \
                 condeferrable condeferred conindid confmatchtype confdelsetcols convalidated \
                 conenforced conperiod",
        printed: "",
        left_out: &[
            ("connoinherit", DERIVED),
            ("contypid conexclop conbin", NOT_HERE),
        ],
    },
    Rows {
        catalog: "pg_constraint",
        of: "exclusion constraints",
        loaded: "oid conname contype conrelid conindid conexclop condeferrable condeferred",
        printed: "",
        left_out: &[
            (
                "conkey convalidated conenforced connoinherit conperiod",
                DERIVED,
            ),
            (
                "contypid confrelid confkey confupdtype confdeltype confdelsetcols \
                 confmatchtype conbin",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_constraint",
        of: "table checks",
        loaded: "oid conname contype conrelid conbin connoinherit convalidated conenforced",
        printed: "",
        left_out: &[
            ("conkey", DERIVED),
            (
                "contypid condeferrable condeferred conindid confrelid confkey confupdtype \
                 confdeltype confdelsetcols confmatchtype conexclop conperiod",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_constraint",
        of: "domain checks",
        loaded: "oid conname contype contypid",
        printed: "conbin convalidated",
        left_out: &[(
            "conrelid conkey connoinherit conenforced condeferrable condeferred conindid \
             confrelid confkey confupdtype confdeltype confdelsetcols confmatchtype conexclop \
             conperiod",
            NOT_HERE,
        )],
    },
    // PostgreSQL 18 added these. The column has whether it is NOT NULL.
    Rows {
        catalog: "pg_constraint",
        of: "not-null constraints",
        loaded: "",
        printed: "",
        left_out: &[
            ("conname connoinherit convalidated", UNSUPPORTED),
            ("oid contype conrelid contypid conkey", DERIVED),
            (
                "conenforced condeferrable condeferred conindid confrelid confkey confupdtype \
                 confdeltype confdelsetcols confmatchtype conexclop conperiod conbin",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_index",
        of: "indexes",
        loaded: "indexrelid indrelid indisunique indisclustered indisvalid indkey indclass \
                 indcollation indoption indpred indnatts indnkeyatts indnullsnotdistinct",
        printed: "indexprs",
        left_out: &[("indisreplident", UNSUPPORTED)],
    },
    Rows {
        catalog: "pg_index",
        of: "indexes of primary keys and unique constraints",
        loaded: "indexrelid indkey indnatts indnkeyatts indnullsnotdistinct",
        printed: "",
        left_out: &[
            ("indisclustered indisreplident", UNSUPPORTED),
            ("indisvalid", STATE),
            (
                "indrelid indisunique indclass indcollation indoption",
                DERIVED,
            ),
            ("indpred indexprs", NOT_HERE),
        ],
    },
    Rows {
        catalog: "pg_index",
        of: "indexes of exclusion constraints",
        loaded: "indexrelid indrelid indpred indkey indclass indcollation indoption indnatts \
                 indnkeyatts",
        printed: "indexprs",
        left_out: &[
            ("indisclustered", UNSUPPORTED),
            ("indisvalid", STATE),
            ("indisunique indnullsnotdistinct indisreplident", NOT_HERE),
        ],
    },
    Rows {
        catalog: "pg_type",
        of: "enums, composite types and ranges",
        loaded: "oid typname typnamespace typtype typrelid typacl",
        printed: "",
        left_out: &[(
            "typbasetype typtypmod typnotnull typdefaultbin typdefault typcollation typndims",
            NOT_HERE,
        )],
    },
    Rows {
        catalog: "pg_type",
        of: "domains",
        loaded: "oid typname typnamespace typtype typacl typbasetype typtypmod typnotnull \
                 typdefaultbin typcollation",
        printed: "",
        left_out: &[("typdefault typndims", DERIVED), ("typrelid", NOT_HERE)],
    },
    Rows {
        catalog: "pg_enum",
        of: "enum values",
        loaded: "oid enumtypid enumlabel enumsortorder",
        printed: "",
        left_out: &[],
    },
    Rows {
        catalog: "pg_range",
        of: "ranges",
        loaded: "rngtypid rngsubtype rngsubopc rngcollation rngcanonical rngsubdiff rngmultitypid",
        printed: "",
        left_out: &[(
            "rngconstruct2 rngconstruct3 rngmltconstruct0 rngmltconstruct1 rngmltconstruct2",
            DERIVED,
        )],
    },
    Rows {
        catalog: "pg_proc",
        of: "functions and procedures",
        loaded: "oid proname pronamespace prokind prolang provolatile proisstrict prosecdef \
                 prorettype pronargs pronargdefaults proargtypes proargnames proargmodes proacl",
        printed: "prosrc probin prosqlbody proargdefaults procost prorows prosupport proleakproof \
                  proparallel proretset proconfig protrftypes provariadic proallargtypes",
        left_out: &[],
    },
    Rows {
        catalog: "pg_proc",
        of: "aggregates",
        loaded: "oid proname pronamespace prokind proacl",
        printed: "proargtypes proargnames proargmodes proallargtypes provariadic",
        left_out: &[
            ("proparallel", UNSUPPORTED),
            ("prorettype pronargs prolang prosrc", DERIVED),
            (
                "provolatile proisstrict prosecdef probin prosqlbody proargdefaults \
                 pronargdefaults procost prorows prosupport proleakproof proretset proconfig \
                 protrftypes",
                NOT_HERE,
            ),
        ],
    },
    Rows {
        catalog: "pg_aggregate",
        of: "aggregates",
        loaded: "aggfnoid aggtransfn aggtranstype aggfinalfn aggcombinefn agginitval",
        printed: "",
        left_out: &[(
            "aggkind aggnumdirectargs aggfinalextra aggfinalmodify aggserialfn aggdeserialfn \
             aggsortop aggtransspace aggmtransfn aggminvtransfn aggmtranstype aggmtransspace \
             aggmfinalfn aggmfinalextra aggmfinalmodify aggminitval",
            UNSUPPORTED,
        )],
    },
    Rows {
        catalog: "pg_operator",
        of: "operators",
        loaded: "oid oprname oprnamespace oprleft oprright oprcode oprcom oprnegate oprrest \
                 oprjoin oprcanhash oprcanmerge",
        printed: "",
        left_out: &[("oprowner", OWNER), ("oprkind oprresult", DERIVED)],
    },
    Rows {
        catalog: "pg_cast",
        of: "casts",
        loaded: "oid castsource casttarget castfunc castcontext castmethod",
        printed: "",
        left_out: &[],
    },
    Rows {
        catalog: "pg_collation",
        of: "collations",
        loaded: "oid collname collnamespace collprovider collisdeterministic collcollate \
                 collctype colllocale colliculocale collicurules",
        printed: "",
        left_out: &[
            ("collowner", OWNER),
            ("collencoding", DERIVED),
            ("collversion", STATE),
        ],
    },
    Rows {
        catalog: "pg_extension",
        of: "extensions",
        loaded: "oid extname extnamespace extversion extrelocatable",
        printed: "",
        left_out: &[
            ("extowner", OWNER),
            ("extconfig extcondition", "the extension's script sets it"),
        ],
    },
    Rows {
        catalog: "pg_sequence",
        of: "sequences",
        loaded: "seqrelid seqtypid seqstart seqmin seqmax seqincrement seqcache seqcycle",
        printed: "",
        left_out: &[],
    },
    Rows {
        catalog: "pg_sequence",
        of: "sequences of identity columns",
        loaded: "seqrelid seqtypid seqstart seqmin seqmax seqincrement seqcache seqcycle",
        printed: "",
        left_out: &[],
    },
    Rows {
        catalog: "pg_trigger",
        of: "triggers",
        loaded: "oid tgname tgrelid tgfoid tgisinternal tgconstrrelid tgenabled",
        printed: "tgtype tgattr tgargs tgnargs tgqual tgoldtable tgnewtable tgconstraint \
                  tgdeferrable tginitdeferred",
        left_out: &[("tgconstrindid", DERIVED), ("tgparentid", FROM_PARENT)],
    },
    Rows {
        catalog: "pg_inherits",
        of: "partitions",
        loaded: "inhrelid inhparent",
        printed: "",
        left_out: &[("inhseqno", DERIVED), ("inhdetachpending", STATE)],
    },
    Rows {
        catalog: "pg_policy",
        of: "policies",
        loaded: "oid polname polrelid polcmd polpermissive polroles polqual polwithcheck",
        printed: "",
        left_out: &[],
    },
];

/// Catalogs that are read only to name something, or for what is attached to an
/// object, rather than for objects of their own.
const LOOKED_UP: &[&str] = &[
    "pg_am",
    "pg_available_extensions",
    "pg_depend",
    "pg_description",
    "pg_language",
    "pg_opclass",
    "pg_rewrite",
    "pg_roles",
    "pg_tablespace",
];

fn left_out(rows: &Rows) -> impl Iterator<Item = &'static LeftOut> {
    LEFT_OUT_EVERYWHERE
        .iter()
        .filter(|(catalog, _)| *catalog == rows.catalog)
        .flat_map(|(_, left_out)| *left_out)
        .chain(rows.left_out)
}

/// The source of every query a load runs.
fn loaders() -> Result<String> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/catalog/raw");
    let mut source = String::new();
    for entry in std::fs::read_dir(dir)? {
        source.push_str(&std::fs::read_to_string(entry?.path())?);
    }
    Ok(source)
}

fn words(source: &str) -> impl Iterator<Item = &str> {
    source.split(|c: char| !c.is_alphanumeric() && c != '_')
}

#[tokio::test]
async fn test_every_catalog_column_is_loaded_or_left_out() -> Result<()> {
    let columns: Vec<(String, String)> = with_test_db(async |db| {
        sqlx::query_as(
            "SELECT c.relname::text, a.attname::text
               FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
              WHERE c.relnamespace = 'pg_catalog'::regnamespace
                AND a.attnum > 0 AND NOT a.attisdropped",
        )
        .fetch_all(db.pool())
        .await
    })
    .await?;
    let mut actual: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (catalog, column) in &columns {
        actual.entry(catalog).or_default().insert(column);
    }

    let mut problems = Vec::new();
    for rows in ROWS {
        let mut listed: BTreeSet<&str> = BTreeSet::new();
        let lists = [rows.loaded, rows.printed];
        for list in lists
            .into_iter()
            .chain(left_out(rows).map(|(list, _)| *list))
        {
            for column in list.split_whitespace() {
                if !listed.insert(column) {
                    problems.push(format!("{}.{column} ({}): twice", rows.catalog, rows.of));
                }
            }
        }
        for column in actual[rows.catalog].difference(&listed) {
            problems.push(format!(
                "{}.{column} ({}): not listed",
                rows.catalog, rows.of
            ));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
    Ok(())
}

#[test]
fn test_columns_listed_as_loaded_are_read() -> Result<()> {
    let source = loaders()?;
    let read: BTreeSet<&str> = words(&source).collect();
    let unread: Vec<String> = ROWS
        .iter()
        .flat_map(|rows| rows.loaded.split_whitespace().map(move |c| (rows, c)))
        .filter(|(_, column)| !read.contains(column))
        .map(|(rows, column)| format!("{}.{column} ({})", rows.catalog, rows.of))
        .collect();
    assert!(unread.is_empty(), "no query reads: {unread:#?}");
    Ok(())
}

#[test]
fn test_every_catalog_a_query_reads_is_listed() -> Result<()> {
    let source = loaders()?;
    let words: Vec<&str> = words(&source).filter(|w| !w.is_empty()).collect();
    let read: BTreeSet<&str> = words
        .windows(3)
        .filter(|w| matches!(w[0], "FROM" | "JOIN"))
        .map(|w| if w[1] == "pg_catalog" { w[2] } else { w[1] })
        .filter(|name| name.starts_with("pg_"))
        .collect();
    let listed: BTreeSet<&str> = ROWS
        .iter()
        .map(|rows| rows.catalog)
        .chain(LOOKED_UP.iter().copied())
        .collect();
    assert_eq!(read, listed);
    Ok(())
}
