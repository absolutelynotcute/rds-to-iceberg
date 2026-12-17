use super::*;
use arrow_array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use futures::TryStreamExt;
use iceberg::{Catalog, TableIdent};
use serde_json::{Value, json};

// Only this explicitly selected test process can arm an exit. No environment
// switch or injection code exists in the normal writer binary.
static CRASH: std::sync::OnceLock<String> = std::sync::OnceLock::new();

pub fn crash_point(point: &str) {
    if CRASH.get().is_some_and(|selected| selected == point) {
        // Bypass Rust destructors, including SQLx transaction rollback.
        std::process::exit(86);
    }
}

// Apply only to the isolated crash child, after startup and any earlier files.
// Linux short-writes the prefix, then sends SIGXFSZ on the next write.
pub fn limit_file(point: &str) -> Result<()> {
    use rustix::process::{Resource, getrlimit, setrlimit};
    if CRASH.get().is_some_and(|selected| selected == point) {
        for (resource, bytes) in [(Resource::Core, 0), (Resource::Fsize, 64)] {
            let mut limit = getrlimit(resource);
            limit.current = Some(bytes);
            setrlimit(resource, limit)?;
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "child process driven by tests/crash_recovery.py"]
async fn crash_writer() -> Result<()> {
    let args: Vec<String> = serde_json::from_str(&std::env::var("ICE1_TEST_ARGS")?)?;
    let opts = Options::try_parse_from(args)?;
    let offline = matches!(
        &opts.command,
        Some(inspect::Command::Backup { .. } | inspect::Command::Restore { .. })
    );
    anyhow::ensure!(
        !opts.initialize
            && opts.warehouse_id.is_some()
            && (opts.apply_expiration
                || opts.apply_compaction
                || offline
                || (opts.command.is_none() && opts.ordered && opts.listen.is_some()))
    );
    CRASH.set(std::env::var("ICE1_TEST_POINT")?).unwrap();
    let mut operation = "configuration";
    run(opts, &mut operation).await
}

#[tokio::test]
async fn unsafe_sqlite_settings_block_receipts_until_corrected() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sink =
        sink::open_with_mode(dir.path(), rules::Rules::default(), true, true, None, false).await?;
    sink.db.close().await;
    sink.db = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new().filename(dir.path().join("catalog.db")),
        )
        .await?;
    let groups = sink.decode(Value::Null)?;
    for (setting, unsafe_value, safe_value) in [
        ("synchronous", "NORMAL", "FULL"),
        ("read_uncommitted", "ON", "OFF"),
        ("foreign_keys", "OFF", "ON"),
        ("journal_mode", "MEMORY", "DELETE"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA {setting}={unsafe_value}"
        )))
        .execute(&sink.db)
        .await?;
        let err = sink::ingest(&sink, groups.clone(), Some("1"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains(setting), "{err:#}");
        let state: (i64, i64) = sqlx::query_as(
            "SELECT last_seq,(SELECT count(*) FROM ice1_deliveries) FROM ice1_stream",
        )
        .fetch_one(&sink.db)
        .await?;
        assert_eq!(state, (0, 0));
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA {setting}={safe_value}"
        )))
        .execute(&sink.db)
        .await?;
    }
    sink::ingest(&sink, groups, Some("1")).await?;
    let last: i64 = sqlx::query_scalar("SELECT last_seq FROM ice1_stream")
        .fetch_one(&sink.db)
        .await?;
    assert_eq!(last, 1);
    Ok(())
}

#[tokio::test]
async fn schema_checksum_failure_allows_live_retry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sink =
        sink::open_with_mode(dir.path(), rules::Rules::default(), true, true, None, false).await?;
    let event = |row| json!({"source":{"table":"orders"},"op":"c","after":row});
    sink::ingest(&sink, sink.decode(event(json!({"id":1})))?, Some("1")).await?;
    sqlx::query("CREATE TRIGGER fault BEFORE INSERT ON ice1_checksums BEGIN SELECT RAISE(ABORT, 'schema fault'); END").execute(&sink.db).await?;
    let change = event(json!({"id":2,"extra":true}));
    let err = sink::ingest(&sink, sink.decode(change.clone())?, Some("2"))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("schema fault"));
    sqlx::query("DROP TRIGGER fault").execute(&sink.db).await?;
    let progress: (i64, i64) =
        sqlx::query_as("SELECT last_seq,(SELECT count(*) FROM ice1_deliveries) FROM ice1_stream")
            .fetch_one(&sink.db)
            .await?;
    assert_eq!(progress, (1, 1));
    assert_eq!(
        sink::ingest(&sink, sink.decode(change)?, Some("2")).await?,
        1
    );
    Ok(())
}

#[tokio::test]
async fn sqlite_full_rolls_back_publication_and_allows_retry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sink =
        sink::open_with_mode(dir.path(), rules::Rules::default(), true, true, None, false).await?;
    let event = |id| json!({"source":{"table":"orders"},"op":"c","after":{"id":id}});
    sink::ingest(&sink, sink.decode(event(1))?, Some("1")).await?;
    // max_page_count applies to a connection. Keep publication on one connection
    // and force allocation after the receipt and checkpoint writes.
    sink.db.close().await;
    sink.db = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new().filename(dir.path().join("catalog.db")),
        )
        .await?;
    sqlx::query("CREATE TABLE pressure(payload BLOB)")
        .execute(&sink.db)
        .await?;
    sqlx::query("CREATE TRIGGER fill_disk BEFORE UPDATE ON iceberg_tables BEGIN INSERT INTO pressure VALUES(zeroblob(1048576)); END").execute(&sink.db).await?;
    let state = || {
        sqlx::query_as::<_,(i64,i64,i64,String)>("SELECT last_seq,(SELECT count(*) FROM ice1_deliveries),(SELECT count(*) FROM ice1_checksums),(SELECT metadata_location FROM iceberg_tables) FROM ice1_stream").fetch_one(&sink.db)
    };
    let before = state().await?;
    let pages: i64 = sqlx::query_scalar("PRAGMA page_count")
        .fetch_one(&sink.db)
        .await?;
    let limit: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "PRAGMA max_page_count={}",
        pages + 4
    )))
    .fetch_one(&sink.db)
    .await?;
    assert_eq!(limit, pages + 4);
    let err = sink::ingest(&sink, sink.decode(event(2))?, Some("2"))
        .await
        .unwrap_err();
    let database = err
        .downcast_ref::<sqlx::Error>()
        .and_then(|e| e.as_database_error())
        .expect("SQLite error");
    assert_eq!(database.code().as_deref(), Some("13"), "{err:#}");
    assert_eq!(state().await?, before);
    sqlx::query("PRAGMA max_page_count=1000000")
        .execute(&sink.db)
        .await?;
    sqlx::query("DROP TRIGGER fill_disk")
        .execute(&sink.db)
        .await?;
    assert_eq!(
        sink::ingest(&sink, sink.decode(event(2))?, Some("2")).await?,
        1
    );
    assert_eq!(
        sink::ingest(&sink, sink.decode(event(2))?, Some("2")).await?,
        0
    );
    let after = state().await?;
    assert_eq!((after.0, after.1), (2, 2));
    assert_ne!(before.3, after.3);
    drop(sink);
    sink::open_with_mode(dir.path(), rules::Rules::default(), true, false, None, true).await?;
    Ok(())
}

#[tokio::test]
async fn restart_and_evolve() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let catalog = sink::open(dir.path(), vec![]).await?;
    let events = include_str!("../examples/orders.ndjson")
        .lines()
        .map(serde_json::from_str)
        .collect::<serde_json::Result<Vec<Value>>>()?;
    assert_eq!(
        sink::ingest(&catalog, catalog.decode(Value::Array(events))?, None).await?,
        3
    );
    drop(catalog);
    let catalog = sink::open(dir.path(), vec![]).await?;
    let mut create = json!({"op":"c", "source":{"name":"shop","db":"sales","schema":"public","table":"orders"},"after":{"id":2,"qty":10}});
    sink::ingest(&catalog, catalog.decode(create.clone())?, None).await?;
    let ident = TableIdent::from_strs(["cdc", "cdc_shop__sales__public__orders"])?;
    let table = catalog.catalog.load_table(&ident).await?;
    let batches: Vec<_> = table
        .scan()
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;
    let mut result = Vec::new();
    for batch in batches {
        let ops = batch
            .column_by_name("__op")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let qty = batch
            .column_by_name("qty")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            result.push((
                ops.value(i).to_owned(),
                ids.value(i),
                qty.is_valid(i).then(|| qty.value(i)),
            ));
        }
    }
    result.sort();
    assert_eq!(
        result,
        vec![
            ("c".into(), 2, Some(10)),
            ("d".into(), 1, None),
            ("r".into(), 1, None),
            ("u".into(), 1, None)
        ]
    );
    create["after"]["id"] = json!("bad");
    assert!(
        sink::ingest(&catalog, catalog.decode(create)?, None)
            .await
            .is_err()
    );
    assert_eq!(
        table.metadata().current_snapshot_id(),
        catalog
            .catalog
            .load_table(&ident)
            .await?
            .metadata()
            .current_snapshot_id()
    );
    Ok(())
}

#[test]
fn reject_field_identity_drift() -> Result<()> {
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    let long = Type::Primitive(PrimitiveType::Long);
    let schema = |field| Schema::builder().with_fields([Arc::new(field)]).build();
    let old = schema(NestedField::optional(1, "id", long.clone()))?;
    for changed in [
        NestedField::optional(2, "id", long.clone()),
        NestedField::optional(1, "other", long.clone()),
        NestedField::required(1, "id", long),
        NestedField::optional(1, "id", Type::Primitive(PrimitiveType::String)),
    ] {
        assert!(sink::validate_transition(&old, &schema(changed)?).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn scalar_evolution_readback() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = json!({"table":"scalar"});
    let ident = TableIdent::from_strs(["cdc", &event::destination(&source)?])?;
    let mut ids = std::collections::BTreeMap::<String, i32>::new();
    let text = "雪 ☃ café\n\t\"\\\u{0000} 🦀";
    for (i, row) in [
        json!({"id":i64::MIN,"late":null,"note":text}),
        json!({"id":0,"late":null,"enabled":false,"ratio":-1.25}),
        json!({"id":i64::MAX,"late":"known","enabled":true,"ratio":0.5,"note":""}),
    ]
    .into_iter()
    .enumerate()
    {
        let sink = sink::open(dir.path(), vec![]).await?;
        let input = json!({"op":"c","source":source,"after":row});
        sink::ingest(&sink, sink.decode(input)?, None).await?;
        let table = sink.catalog.load_table(&ident).await?;
        let schema = table.metadata().current_schema();
        assert_eq!(schema.field_by_name("late").is_some(), i == 2);
        for (name, id) in &ids {
            assert_eq!(schema.field_by_name(name).unwrap().id, *id);
        }
        for field in schema.as_struct().fields() {
            ids.insert(field.name.clone(), field.id);
        }
    }
    let sink = sink::open_with_mode(
        dir.path(),
        rules::Rules::default(),
        false,
        false,
        None,
        true,
    )
    .await?;
    let table = sink.catalog.load_table(&ident).await?;
    let batches: Vec<_> = table
        .scan()
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;
    let mut rows = vec![];
    for batch in batches {
        macro_rules! col {
            ($name:literal,$ty:ty) => {
                batch
                    .column_by_name($name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<$ty>()
                    .unwrap()
            };
        }
        for i in 0..batch.num_rows() {
            let string = |a: &StringArray| a.is_valid(i).then(|| a.value(i).to_owned());
            let enabled = col!("enabled", BooleanArray);
            let ratio = col!("ratio", Float64Array);
            rows.push((
                col!("id", Int64Array).value(i),
                string(col!("note", StringArray)),
                string(col!("late", StringArray)),
                enabled.is_valid(i).then(|| enabled.value(i)),
                ratio.is_valid(i).then(|| ratio.value(i)),
            ));
        }
    }
    rows.sort_by_key(|r| r.0);
    assert_eq!(
        rows,
        vec![
            (i64::MIN, Some(text.to_owned()), None, None, None),
            (0, None, None, Some(false), Some(-1.25)),
            (
                i64::MAX,
                Some(String::new()),
                Some("known".into()),
                Some(true),
                Some(0.5)
            )
        ]
    );
    Ok(())
}

#[tokio::test]
async fn incompatible_batch_does_not_publish_earlier_additions() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sink =
        sink::open_with_mode(dir.path(), rules::Rules::default(), true, true, None, false).await?;
    let event = |name: &str, row: Value| json!({"source":{"table":name},"op":"c","after":row});
    let initial = json!([event("a", json!({"id":1})), event("z", json!({"id":1}))]);
    sink::ingest(&sink, sink.decode(initial)?, Some("1")).await?;
    let pointers = || {
        sqlx::query_scalar::<_, String>(
            "SELECT metadata_location FROM iceberg_tables ORDER BY table_name",
        )
        .fetch_all(&sink.db)
    };
    let before = pointers().await?;
    let mut batch = json!([
        event("a", json!({"id":2,"added":true})),
        event("b", json!({"id":2})),
        event("z", json!({"id":"wrong"}))
    ]);
    let err = sink::ingest(&sink, sink.decode(batch.clone())?, Some("2"))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("type changed for id"));
    assert_eq!(pointers().await?, before);
    let progress: (i64, i64) =
        sqlx::query_as("SELECT last_seq,(SELECT count(*) FROM ice1_deliveries) FROM ice1_stream")
            .fetch_one(&sink.db)
            .await?;
    assert_eq!(progress, (1, 1));
    batch[2]["after"]["id"] = json!(2);
    assert_eq!(
        sink::ingest(&sink, sink.decode(batch)?, Some("2")).await?,
        3
    );
    Ok(())
}

#[test]
fn distinct_routes_and_invalid_images() {
    let decode = |input| event::group(input, &rules::Rules::default(), event::UNAVAILABLE);
    let mut row = json!({"op":"c","source":{"table":"a/b"},"after":{"id":1}});
    let other = row.clone();
    row["source"]["table"] = json!("a_2fb");
    assert_eq!(decode(json!([row, other])).unwrap().rows.len(), 2);
    row["after"]["__op"] = json!("fake");
    assert!(decode(row.clone()).is_err());
    row["op"] = json!("d");
    assert!(decode(row).is_err());
}

#[tokio::test]
async fn keyed_changes_and_replay() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let keys = vec!["tenant".to_string(), "id".to_string()];
    let sink = sink::open(dir.path(), keys.clone()).await?;
    let row = |tenant: &str, n: i64| json!({"op":"u","source":{"table":"items"},"after":{"tenant":tenant,"id":1,"n":n}});
    let initial = json!([row("a", 1), row("b", 2)]);
    sink::ingest(&sink, sink.decode(initial.clone())?, Some("first")).await?;
    let ident = TableIdent::new(
        iceberg::NamespaceIdent::new("cdc".into()),
        sink.decode(row("a", 1))?.rows.into_keys().next().unwrap(),
    );
    let changes = json!([row("a",3),row("a",4),{"op":"d","source":{"table":"items"},"before":{"tenant":"b","id":1}}]);
    assert_eq!(
        sink::ingest(&sink, sink.decode(changes)?, Some("second")).await?,
        2
    );
    drop(sink);
    let sink = sink::open(dir.path(), keys).await?;
    assert_eq!(
        sink::ingest(&sink, sink.decode(initial)?, Some("first")).await?,
        0
    );
    assert!(
        sink::ingest(&sink, sink.decode(row("a", 7))?, Some("first"))
            .await
            .unwrap_err()
            .is::<publish::ReusedId>()
    );
    let table = sink.catalog.load_table(&ident).await?;
    assert_eq!(table.metadata().snapshots().len(), 2);
    let batches: Vec<_> = table
        .scan()
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;
    let mut values = vec![];
    for batch in batches {
        let nums = batch
            .column_by_name("n")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        values.extend(nums.iter());
    }
    assert_eq!(values, vec![Some(4)]);
    let delete = json!({"op":"d","source":{"table":"items"},"before":{"tenant":"a","id":1}});
    sink::ingest(&sink, sink.decode(delete)?, None).await?;
    let table = sink.catalog.load_table(&ident).await?;
    let batches: Vec<_> = table
        .scan()
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
    assert!(sink::open(dir.path(), vec![]).await.is_err());
    drop(sink);
    let append = sink::open(dir.path(), vec![]).await?;
    assert!(
        sink::ingest(&append, append.decode(row("a", 8))?, None)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn composite_key_moves_survive_replay_and_reuse() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let keys = vec!["tenant".to_owned(), "id".to_owned()];
    let sink = sink::open(dir.path(), keys.clone()).await?;
    let create = |tenant: &str, id: i64, amount: i64| json!({"op":"c","source":{"table":"orders"},"after":{"tenant":tenant,"id":id,"amount":amount}});
    let move_key = |tenant: &str, id: i64, next: &str, n: i64| json!({"op":"u","source":{"table":"orders"},"before":{"tenant":tenant,"id":id},"after":{"tenant":next,"id":n,"amount":50}});
    let start = sink.decode(json!([create("a", 1, 10), create("b", 1, 20)]))?;
    let ident = TableIdent::new(
        iceberg::NamespaceIdent::new("cdc".into()),
        start.rows.keys().next().unwrap().clone(),
    );
    sink::ingest(&sink, start, None).await?;
    let mut invalid = move_key("a", 1, "a", 2);
    invalid["before"] = json!({"id":1});
    assert!(sink.decode(invalid).is_err());
    assert!(
        sink.decode(move_key(event::UNAVAILABLE, 1, "a", 2))
            .is_err()
    );
    let change = move_key("a", 1, "a", 2);
    sink::ingest(&sink, sink.decode(change.clone())?, Some("move")).await?;
    drop(sink);
    let sink = sink::open(dir.path(), keys).await?;
    assert_eq!(
        sink::ingest(&sink, sink.decode(change)?, Some("move")).await?,
        0
    );
    assert!(
        sink::ingest(&sink, sink.decode(move_key("b", 1, "a", 2))?, Some("move"))
            .await
            .unwrap_err()
            .is::<publish::ReusedId>()
    );

    async fn read(sink: &Sink, ident: &TableIdent) -> Result<Vec<(String, i64, i64)>> {
        let table = sink.catalog.load_table(ident).await?;
        let batches: Vec<_> = table
            .scan()
            .build()?
            .to_arrow()
            .await?
            .try_collect()
            .await?;
        let mut rows = vec![];
        for batch in batches {
            let tenants = batch
                .column_by_name("tenant")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let numbers = |name: &str| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            };
            for i in 0..batch.num_rows() {
                rows.push((
                    tenants.value(i).to_owned(),
                    numbers("id").value(i),
                    numbers("amount").value(i),
                ));
            }
        }
        rows.sort();
        Ok(rows)
    }
    assert_eq!(
        read(&sink, &ident).await?,
        vec![("a".into(), 2, 50), ("b".into(), 1, 20)]
    );
    let chain = json!([
        move_key("a", 2, "c", 2),
        move_key("c", 2, "d", 3),
        create("a", 2, 70)
    ]);
    sink::ingest(&sink, sink.decode(chain)?, None).await?;
    assert_eq!(
        read(&sink, &ident).await?,
        vec![
            ("a".into(), 2, 70),
            ("b".into(), 1, 20),
            ("d".into(), 3, 50)
        ]
    );
    let split = json!([{"op":"d","source":{"table":"orders"},"before":{"tenant":"d","id":3,"amount":event::UNAVAILABLE}},null,{"schema":{},"payload":create("d",4,60)}]);
    sink::ingest(&sink, sink.decode(split)?, None).await?;
    assert_eq!(
        read(&sink, &ident).await?,
        vec![
            ("a".into(), 2, 70),
            ("b".into(), 1, 20),
            ("d".into(), 4, 60)
        ]
    );
    Ok(())
}

#[test]
fn history_keeps_single_update_and_never_stores_unavailable_text() -> Result<()> {
    let input = json!({"op":"u","source":{"table":"orders"},"before":{"id":1},"after":{"id":2,"notes":null}});
    let rules = rules::Rules::default();
    let groups = event::group(input.clone(), &rules, "CUSTOM")?;
    assert_eq!(groups.rows.values().next().unwrap().len(), 1);
    let unavailable =
        json!({"op":"d","source":{"table":"orders"},"before":{"id":2,"notes":"CUSTOM"}});
    assert!(event::group(json!([input, unavailable]), &rules, "CUSTOM").is_err());
    Ok(())
}

#[tokio::test]
async fn mixed_table_rules_and_filtered_retries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let document = json!({"version":1,"default":"exclude","tables":[
        {"source":{"db":"sales","table":"orders"},"include":true,"key":["tenant","number"]},
        {"source":{"db":"sales","table":"customers"},"include":true},
        {"source":{"db":"sales","table":"history"},"include":true,"key":[]}
    ]});
    let rules = |doc| rules::Rules::new(vec!["id".into()], Some(doc));
    let sink = sink::open_with_mode(
        dir.path(),
        rules(document.clone())?,
        true,
        true,
        None,
        false,
    )
    .await?;
    let order = |db: &str, tenant: &str, n: i64| json!({"source":{"db":db,"table":"orders"},"op":"u","after":{"tenant":tenant,"number":1,"n":n}});
    let simple = |table: &str, n: i64| json!({"source":{"db":"sales","table":table},"op":"c","after":{"id":10,"n":n}});
    let first = json!([
        order("sales", "a", 1),
        order("sales", "b", 2),
        simple("customers", 3),
        simple("history", 4),
        order("other", "a", 5)
    ]);
    let groups = sink.decode(first)?;
    assert_eq!(groups.skipped, 1);
    assert_eq!(sink::ingest(&sink, groups, Some("1")).await?, 4);
    let second = json!([
        order("sales", "a", 6),
        simple("customers", 7),
        simple("history", 8)
    ]);
    sink::ingest(&sink, sink.decode(second)?, Some("2")).await?;
    let filtered = order("other", "a", 9);
    assert_eq!(
        sink::ingest(&sink, sink.decode(filtered.clone())?, Some("3")).await?,
        0
    );
    drop(sink);
    let mut reordered = document.clone();
    reordered["tables"].as_array_mut().unwrap().reverse();
    let sink = sink::open_with_mode(dir.path(), rules(reordered)?, true, false, None, true).await?;
    assert_eq!(
        sink::ingest(&sink, sink.decode(filtered)?, Some("3")).await?,
        0
    );
    assert!(
        sink::ingest(&sink, sink.decode(order("other", "a", 10))?, Some("3"))
            .await
            .unwrap_err()
            .is::<publish::ReusedId>()
    );
    let last: i64 = sqlx::query_scalar("SELECT last_seq FROM ice1_stream")
        .fetch_one(&sink.db)
        .await?;
    assert_eq!(last, 3);
    let tables = sink
        .catalog
        .list_tables(&iceberg::NamespaceIdent::new("cdc".into()))
        .await?;
    assert_eq!(tables.len(), 3);
    for ident in tables {
        let table = sink.catalog.load_table(&ident).await?;
        let batches: Vec<_> = table
            .scan()
            .build()?
            .to_arrow()
            .await?
            .try_collect()
            .await?;
        let mut nums = Vec::new();
        for batch in batches {
            let n = batch
                .column_by_name("n")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            nums.extend(n.iter().map(Option::unwrap));
        }
        nums.sort();
        let expected = match table.metadata().properties()["ice1.keys"].as_str() {
            "tenant,number" => vec![2, 6],
            "id" => vec![7],
            "" => vec![4, 8],
            _ => panic!("unexpected key policy"),
        };
        assert_eq!(nums, expected);
    }
    drop(sink);
    let mut changed = document;
    changed["default"] = json!("include");
    assert!(
        sink::open_with_mode(dir.path(), rules(changed)?, true, false, None, false)
            .await
            .is_err()
    );
    Ok(())
}

#[test]
fn column_validation_and_target_reservation() -> Result<()> {
    let parse = |columns: Value| {
        rules::Rules::new(
            vec!["id".into()],
            Some(
                json!({"version":1,"default":"include","tables":[{"source":{"table":"orders"},"include":true,"columns":columns}]}),
            ),
        )
    };
    for invalid in [
        json!({"include":["x"]}),
        json!({"exclude":["id"]}),
        json!({"include":["id","id"]}),
        json!({"include":["id"],"exclude":["x"]}),
        json!({"exclude":["x"],"rename":{"x":"y"}}),
        json!({"rename":{"id":"__op"}}),
        json!({"rename":{"x":"id"}}),
        json!({"rename":{"x":"y","id":"y"}}),
        json!({"include":["id","x"],"rename":{"id":"x"}}),
        json!({"other":true}),
    ] {
        assert!(parse(invalid.clone()).is_err(), "accepted {invalid}");
    }
    let rules = parse(json!({"exclude":["secret"],"rename":{"id":"pk"}}))?;
    let event = |row: Value| json!({"op":"c","source":{"table":"orders"},"after":row});
    for row in [
        json!({"pk":1}),
        json!({"id":2,"pk":1}),
        json!({"id":"CUSTOM"}),
    ] {
        assert!(event::group(event(row), &rules, "CUSTOM").is_err());
    }
    let groups = event::group(
        event(json!({"id":3,"secret":"CUSTOM","note":"ok"})),
        &rules,
        "CUSTOM",
    )?;
    let row = &groups.rows.values().next().unwrap()[0];
    assert_eq!(row["pk"], 3);
    assert_eq!(row["note"], "ok");
    assert!(!row.contains_key("secret"));
    Ok(())
}

#[tokio::test]
async fn projected_keys_and_replay() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let rules = |names: Value| {
        rules::Rules::new(
            vec!["id".into()],
            Some(
                json!({"version":1,"default":"include","tables":[{"source":{"table":"orders"},"include":true,"columns":{"include":names,"rename":{"id":"pk","qty":"count"}}}]}),
            ),
        )
    };
    let sink = sink::open_with_mode(
        dir.path(),
        rules(json!(["id", "qty"]))?,
        true,
        true,
        None,
        false,
    )
    .await?;
    let source = json!({"table":"orders"});
    let first = json!({"source":source,"op":"r","after":{"id":1,"qty":4,"secret":{"a":1}}});
    sink::ingest(&sink, sink.decode(first)?, Some("1")).await?;
    let mut moved = json!({"source":source,"op":"u","before":{"id":1},"after":{"id":2,"qty":9,"secret":"hidden"}});
    sink::ingest(&sink, sink.decode(moved.clone())?, Some("2")).await?;
    drop(sink);
    let sink = sink::open_with_mode(
        dir.path(),
        rules(json!(["qty", "id"]))?,
        true,
        false,
        None,
        true,
    )
    .await?;
    assert_eq!(
        sink::ingest(&sink, sink.decode(moved.clone())?, Some("2")).await?,
        0
    );
    moved["after"]["secret"] = json!("changed");
    assert!(
        sink::ingest(&sink, sink.decode(moved)?, Some("2"))
            .await
            .unwrap_err()
            .is::<publish::ReusedId>()
    );
    let ident = TableIdent::new(
        iceberg::NamespaceIdent::new("cdc".into()),
        event::destination(&source)?,
    );
    for deleted in [false, true] {
        if deleted {
            let delete = json!({"source":source,"op":"d","before":{"id":2}});
            sink::ingest(&sink, sink.decode(delete)?, Some("3")).await?;
        }
        let table = sink.catalog.load_table(&ident).await?;
        assert_eq!(table.metadata().properties()["ice1.keys"], "pk");
        let batches: Vec<_> = table
            .scan()
            .build()?
            .to_arrow()
            .await?
            .try_collect()
            .await?;
        let mut rows = vec![];
        for batch in batches {
            for name in ["id", "qty", "secret"] {
                assert!(batch.column_by_name(name).is_none());
            }
            let col = |name: &str| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            };
            rows.extend(col("pk").iter().zip(col("count").iter()));
        }
        assert_eq!(
            rows,
            if deleted {
                vec![]
            } else {
                vec![(Some(2), Some(9))]
            }
        );
    }
    drop(sink);
    assert!(
        sink::open_with_mode(
            dir.path(),
            rules(json!(["qty", "id", "extra"]))?,
            true,
            false,
            None,
            false
        )
        .await
        .is_err()
    );
    Ok(())
}

#[test]
fn table_rule_validation_and_exact_exclusions() -> Result<()> {
    let rule = json!({"source":{"db":"sales","table":"audit"},"include":false});
    let parse = |entries: Value| {
        rules::Rules::new(
            vec![],
            Some(json!({"version":1,"default":"include","tables":entries})),
        )
    };
    let rules = parse(json!([rule]))?;
    let audit = |db: &str| json!({"op":"c","source":{"db":db,"table":"audit"},"after":{"id":1}});
    let batch = event::group(
        json!([audit("sales"), audit("other")]),
        &rules,
        event::UNAVAILABLE,
    )?;
    assert_eq!((batch.rows.len(), batch.skipped), (1, 1));
    assert!(parse(json!([rule, rule])).is_err());
    for invalid in [
        json!({"source":{"table":"t","databse":"typo"},"include":true}),
        json!({"source":{"table":"t"},"include":false,"key":[]}),
        json!({"source":{"table":"t"},"include":true,"key":["id","id"]}),
    ] {
        assert!(parse(json!([invalid])).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn stale_pointer_rolls_back_entire_publication() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sink = sink::open(dir.path(), vec![]).await?;
    let groups = sink.decode(
        json!([{"op":"c","source":{"table":"one"},"after":{"id":1}},{"op":"c","source":{"table":"two"},"after":{"id":1}}]),
    )?;
    sink::ingest(&sink, groups.clone(), None).await?;
    let mut pending = vec![];
    for name in groups.rows.keys() {
        let ident = TableIdent::new(iceberg::NamespaceIdent::new("cdc".into()), name.clone());
        let table = sink.catalog.load_table(&ident).await?;
        pending.push(publish::Pending {
            name: name.clone(),
            old: Some(table.metadata_location_result()?.into()),
            new: "not-visible".into(),
        });
    }
    pending[1].old = Some("stale".into());
    let token = || publish::token(Some("failed"), &json!([]), &groups);
    assert!(
        publish::commit(&sink.db, pending, token()?, vec![])
            .await
            .is_err()
    );
    assert!(!publish::seen(&sink.db, &token()?).await?);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM iceberg_tables WHERE metadata_location='not-visible'",
    )
    .fetch_one(&sink.db)
    .await?;
    assert_eq!(count, 0);
    Ok(())
}

#[tokio::test]
async fn partial_replacement_cannot_erase_values_or_consume_receipts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sink = sink::open(dir.path(), vec!["id".into()]).await?;
    let full = json!({"op":"u","source":{"table":"t"},"after":{"id":1,"n":42}});
    let partial = json!({"op":"u","source":{"table":"t"},"after":{"id":1}});
    let mut with_before = partial.clone();
    with_before["before"] = full["after"].clone();
    assert!(sink.decode(with_before).is_err());
    let batch = sink.decode(json!([full, partial, full]))?;
    let ident = TableIdent::new(
        iceberg::NamespaceIdent::new("cdc".into()),
        batch.rows.keys().next().unwrap().clone(),
    );
    assert!(sink::ingest(&sink, batch, Some("one")).await.is_err());
    assert!(!sink.catalog.table_exists(&ident).await?);
    sink::ingest(&sink, sink.decode(full.clone())?, Some("one")).await?;
    let prior = sink.catalog.load_table(&ident).await?;
    drop(sink);
    let sink = sink::open(dir.path(), vec!["id".into()]).await?;
    let err = sink::ingest(&sink, sink.decode(partial)?, Some("two"))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("missing column n"));
    assert_eq!(
        prior.metadata_location(),
        sink.catalog.load_table(&ident).await?.metadata_location()
    );
    let mut clear = full;
    clear["after"]["n"] = Value::Null;
    assert_eq!(
        sink::ingest(&sink, sink.decode(clear)?, Some("two")).await?,
        1
    );
    Ok(())
}

#[tokio::test]
async fn projected_null_only_contract_survives_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let rules = || {
        rules::Rules::new(
            vec!["id".into()],
            Some(
                json!({"version":1,"default":"exclude","tables":[{"source":{"table":"orders"},"include":true,"columns":{"exclude":["secret"],"rename":{"note":"comment"}}}]}),
            ),
        )
    };
    let sink = sink::open_with_mode(dir.path(), rules()?, true, true, None, false).await?;
    let event = |row| json!({"source":{"table":"orders"},"op":"u","after":row});
    let wrapper = |row| json!({"schema":{"type":"struct","fields":[{"field":"after","type":"struct","fields":[{"field":"id","type":"int64"},{"field":"note","type":"string","optional":true},{"field":"secret","type":"string"}]}]},"payload":event(row)});
    assert!(sink.decode(wrapper(json!({"id":1}))).is_err());
    let first = wrapper(json!({"id":1,"note":null}));
    sink::ingest(&sink, sink.decode(first.clone())?, Some("1")).await?;
    drop(sink);
    let sink = sink::open_with_mode(dir.path(), rules()?, true, false, None, true).await?;
    assert_eq!(
        sink::ingest(&sink, sink.decode(first)?, Some("1")).await?,
        0
    );
    let err = sink::ingest(&sink, sink.decode(event(json!({"id":1})))?, Some("2"))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("missing column comment"));
    sink::ingest(
        &sink,
        sink.decode(wrapper(json!({"id":1,"note":"ready"})))?,
        Some("2"),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn first_delete_and_null_only_addition_preserve_schema_history() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sink = sink::open(dir.path(), vec!["id".into()]).await?;
    let delete = json!({"op":"d","source":{"table":"t"},"before":{"id":1}});
    let groups = sink.decode(delete)?;
    let ident = TableIdent::new(
        iceberg::NamespaceIdent::new("cdc".into()),
        groups.rows.keys().next().unwrap().clone(),
    );
    sink::ingest(&sink, groups, Some("delete")).await?;
    let empty = sink.catalog.load_table(&ident).await?;
    assert_eq!(empty.metadata().snapshots().len(), 0);
    let insert = json!({"op":"c","source":{"table":"t"},"after":{"id":1,"later":null}});
    sink::ingest(&sink, sink.decode(insert)?, Some("insert")).await?;
    let table = sink.catalog.load_table(&ident).await?;
    assert_eq!(table.metadata().schemas_iter().count(), 1);
    assert_eq!(table.metadata().snapshots().len(), 1);
    assert_eq!(
        table.metadata().properties()["ice1.image-fields-v1"],
        r#"["id","later"]"#
    );
    inspect::report(
        &sink.db,
        dir.path(),
        Some(sink.id),
        &inspect::Command::Verify,
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn failed_second_create_rolls_back_all_catalog_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sink = sink::open(dir.path(), vec![]).await?;
    let events = json!([{"op":"c","source":{"table":"a"},"after":{"id":1}},{"op":"c","source":{"table":"b"},"after":{"id":2}}]);
    sqlx::query("CREATE TRIGGER abort_second BEFORE INSERT ON iceberg_tables WHEN (SELECT count(*) FROM iceberg_tables)=1 BEGIN SELECT RAISE(ABORT,'second create'); END").execute(&sink.db).await?;
    let err = sink::ingest(&sink, sink.decode(events.clone())?, Some("first"))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("second create"));
    let counts: (i64,i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM iceberg_tables),(SELECT count(*) FROM ice1_checksums),(SELECT count(*) FROM ice1_deliveries)").fetch_one(&sink.db).await?;
    assert_eq!(counts, (0, 0, 0));
    sqlx::query("DROP TRIGGER abort_second")
        .execute(&sink.db)
        .await?;
    assert_eq!(
        sink::ingest(&sink, sink.decode(events)?, Some("first")).await?,
        2
    );
    Ok(())
}

#[tokio::test]
async fn retained_delete_requires_complete_images_and_stable_policy() -> Result<()> {
    let rules = |keep: Value, key: Value| {
        rules::Rules::new(
            vec![],
            Some(
                json!({"version":1,"default":"exclude","tables":[{"source":{"table":"t"},"include":true,"key":key,"keep_deletes":keep}]}),
            ),
        )
    };
    assert!(rules(json!(true), json!([])).is_err());
    assert!(rules(json!("true"), json!(["id"])).is_err());
    let dir = tempfile::tempdir()?;
    let sink = sink::open_with_mode(
        dir.path(),
        rules(json!(true), json!(["id"]))?,
        true,
        true,
        None,
        false,
    )
    .await?;
    let created = json!({"op":"c","source":{"table":"t"},"after":{"id":1,"name":"first"}});
    sink::ingest(&sink, sink.decode(created)?, Some("1")).await?;
    let mut delete = json!({"op":"d","source":{"table":"t"},"before":{"id":1}});
    assert!(
        sink::ingest(&sink, sink.decode(delete.clone())?, Some("2"))
            .await
            .is_err()
    );
    delete["before"]["name"] = json!(event::UNAVAILABLE);
    assert!(sink.decode(delete.clone()).is_err());
    delete["before"]["name"] = json!("first");
    assert_eq!(
        sink::ingest(&sink, sink.decode(delete.clone())?, Some("2")).await?,
        1
    );
    assert_eq!(
        sink::ingest(&sink, sink.decode(delete)?, Some("2")).await?,
        0
    );
    drop(sink);
    assert!(
        sink::open_with_mode(
            dir.path(),
            rules(json!(false), json!(["id"]))?,
            true,
            false,
            None,
            true
        )
        .await
        .is_err()
    );
    Ok(())
}
