//! The SQL facet on the `Local` level (entity-facets §5.3): WAL frames commit with the
//! command, a read or a command without SQL commits nothing, the handler's
//! statements are guarded, an abandoned command rolls back, the checkpoint
//! plus frames replay nondeterministic SQL across hibernation (E12, E20), and a
//! transaction that crosses its type's bounds rolls back whole while a database
//! at its bound still activates, snapshots, and replays.
#![cfg(feature = "sql")]

mod support;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use actor::CallError;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityError;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::NoEvent;
use entity::facet::MAX_QUERY_ROWS;
use entity::facet::Sql;
use entity::facet::SqlBounds;
use entity::facet::SqlError;
use entity::facet::SqlValue;
use serde::Deserialize;
use serde::Serialize;

use support::ledger::Add;
use support::ledger::AddRandom;
use support::ledger::Ledger;
use support::ledger::Total;
use support::ledger::ensure_schema;

fn integer(row: Vec<SqlValue>) -> i64 {
    match row[0] {
        SqlValue::Integer(n) => n,
        ref other => panic!("not an integer: {other:?}"),
    }
}

/// A command that never touches SQL.
#[derive(Clone, Serialize, Deserialize)]
struct Noop;
impl Message for Noop {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.SqlNoop");
}
impl EntityHandler<Noop> for Ledger {
    async fn handle(&self, _state: &(), _msg: Noop, _ctx: &EntityCtx<Self>) -> (Vec<NoEvent>, ()) {
        (vec![], ())
    }
}

/// What the guards of the handler surface answered.
#[derive(Debug, Serialize, Deserialize)]
struct Guarded {
    columns: Vec<String>,
    one_of_zero: String,
    one_of_two: String,
    over_cap: String,
    rows_at_cap: usize,
    /// Verbs that ran, or failed other than by the authorizer.
    misbehaviors: Vec<String>,
}

/// Probe every guard of the handler surface inside one command, writing rows
/// named `guard` before and after the denied statements.
#[derive(Clone, Serialize, Deserialize)]
struct Guards;
impl Message for Guards {
    type Reply = Guarded;
    const MANIFEST: Manifest = Manifest::new("test.SqlGuards");
}
impl EntityHandler<Guards> for Ledger {
    async fn handle(
        &self,
        _state: &(),
        _msg: Guards,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Guarded) {
        ensure_schema(ctx);
        let sql = ctx.sql();
        let err = |q: &str| sql.query_one(q, &[]).expect_err(q).to_string();
        sql.execute("INSERT INTO entries VALUES ('guard', 1), ('guard', 2)", &[])
            .expect("insert");
        let columns = sql
            .query("SELECT name, cents FROM entries", &[])
            .expect("query")
            .columns;
        let one_of_zero = err("SELECT cents FROM entries WHERE name = 'none'");
        let one_of_two = err("SELECT cents FROM entries WHERE name = 'guard'");

        sql.execute(
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < ?1) \
             INSERT INTO entries (name, cents) SELECT 'bulk', x FROM cnt",
            &[SqlValue::Integer(MAX_QUERY_ROWS as i64 + 1)],
        )
        .expect("bulk insert");
        let bulk = "SELECT cents FROM entries WHERE name = 'bulk'";
        let over_cap = sql.query(bulk, &[]).expect_err("over the cap").to_string();
        let rows_at_cap = sql
            .query(&format!("{bulk} LIMIT {MAX_QUERY_ROWS}"), &[])
            .expect("at the cap")
            .rows
            .len();

        let mut misbehaviors = Vec::new();
        for stmt in [
            "ATTACH DATABASE 'side.db' AS side",
            "DETACH DATABASE side",
            "PRAGMA journal_mode=DELETE",
            "PRAGMA synchronous=FULL",
            "PRAGMA wal_checkpoint(TRUNCATE)",
            "BEGIN",
            "COMMIT",
            "ROLLBACK",
            "SAVEPOINT sp",
            "RELEASE sp",
            "CREATE TEMP TABLE scratch (x)",
            "CREATE TABLE temp.scratch (x)",
            "CREATE TEMP VIEW recent AS SELECT 1",
            "CREATE VIRTUAL TABLE temp.pages USING dbstat(main)",
        ] {
            match sql.execute(stmt, &[]) {
                Ok(_) => misbehaviors.push(format!("{stmt}: ran")),
                Err(e) if !e.to_string().contains("authorized") => {
                    misbehaviors.push(format!("{stmt}: {e}"));
                }
                Err(_) => {}
            }
        }
        // The denials must not poison the transaction the facet commits at seal.
        sql.execute("INSERT INTO entries VALUES ('guard', 3)", &[])
            .expect("insert after the denials");
        let guarded = Guarded {
            columns,
            one_of_zero,
            one_of_two,
            over_cap,
            rows_at_cap,
            misbehaviors,
        };
        (vec![], guarded)
    }
}

/// The rows a prior command committed under `guard`.
#[derive(Clone, Serialize, Deserialize)]
struct CountGuard;
impl Message for CountGuard {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("test.SqlCountGuard");
}
impl EntityHandler<CountGuard> for Ledger {
    async fn handle(
        &self,
        _state: &(),
        _msg: CountGuard,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, i64) {
        let row = ctx
            .sql()
            .query_one("SELECT COUNT(*) FROM entries WHERE name = 'guard'", &[])
            .expect("count");
        (vec![], integer(row))
    }
}

// --- An entity whose event cannot encode: the abandoned-command path ------------

/// Fails to encode, so the host abandons the command after its SQL ran and
/// before `seal`, leaving the transaction open.
#[derive(Clone, Debug)]
struct Unencodable;

impl Serialize for Unencodable {
    fn serialize<S: serde::Serializer>(&self, _s: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("unencodable by design"))
    }
}

impl<'de> Deserialize<'de> for Unencodable {
    fn deserialize<D: serde::Deserializer<'de>>(_d: D) -> Result<Unencodable, D::Error> {
        Err(serde::de::Error::custom("never encoded"))
    }
}

#[derive(Default)]
struct Flaky;

impl Entity for Flaky {
    type System = SimSystem;
    type State = ();
    type Event = Unencodable;
    type Facets = (Sql,);
    const ENTITY_TYPE: &'static str = "test.SqlFlaky";

    fn apply(_state: &mut (), _event: &Unencodable) {
        unreachable!("an Unencodable event never commits");
    }
}

/// Insert a row, then emit an `Unencodable` if the flag is set; reply with the
/// committed row count seen before the insert.
#[derive(Clone, Serialize, Deserialize)]
struct FlakyInsert(bool);
impl Message for FlakyInsert {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("test.SqlFlakyInsert");
}
impl EntityHandler<FlakyInsert> for Flaky {
    async fn handle(
        &self,
        _state: &(),
        msg: FlakyInsert,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Unencodable>, i64) {
        let sql = ctx.sql();
        sql.execute("CREATE TABLE IF NOT EXISTS t (x INTEGER)", &[])
            .expect("ddl");
        let before = integer(sql.query_one("SELECT COUNT(*) FROM t", &[]).expect("count"));
        sql.execute("INSERT INTO t (x) VALUES (1)", &[])
            .expect("insert");
        let events = if msg.0 { vec![Unencodable] } else { vec![] };
        (events, before)
    }
}

fn rig<G: Entity<System = SimSystem> + Default>(
    seed: u64,
    dir: &Path,
    cfg: EntityConfig,
) -> (Simulation, Recorder, Entities<G>) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: Arc::new(recorder.clone()),
            ..LocalConfig::default()
        },
    );
    let entities = system.entity_node().facets_dir(dir).entities::<G>(cfg);
    (sim, recorder, entities)
}

fn count(recorder: &Recorder, pred: fn(&EntityEvent) -> bool) -> usize {
    recorder
        .events()
        .iter()
        .filter(|e| e.as_app::<EntityEvent>().is_some_and(pred))
        .count()
}

fn committed(e: &EntityEvent) -> bool {
    matches!(e, EntityEvent::Committed { .. })
}

/// The `*.db` files under `dir`: whether the facet ever opened a connection.
fn db_files(dir: &Path) -> usize {
    let mut found = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for path in std::fs::read_dir(d)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
        {
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|e| e == "db") {
                found += 1;
            }
        }
    }
    found
}

/// No hibernation during the test.
fn resident() -> EntityConfig {
    EntityConfig {
        idle_after: Duration::from_secs(60),
        ..EntityConfig::default()
    }
}

/// A command that runs no SQL opens no connection and commits no record; the
/// next one that does opens the transaction as usual.
#[test]
fn a_command_that_runs_no_sql_opens_no_connection_and_commits_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (sim, recorder, ledgers) = rig::<Ledger>(7, dir.path(), resident());
    let entity = ledgers.entity("lazy/0");
    sim.block_on(async move { entity.ask(Noop).await.expect("noop") });
    assert_eq!((count(&recorder, committed), db_files(dir.path())), (0, 0));

    let entity = ledgers.entity("lazy/0");
    let add = Add {
        name: "a".into(),
        cents: 1,
    };
    assert_eq!(
        sim.block_on(async move { entity.ask(add).await.expect("add") }),
        1
    );
    assert_eq!((count(&recorder, committed), db_files(dir.path())), (1, 1));
}

/// `select` names its columns, `query_one` wants exactly one row, `select` and
/// `query` error past the row cap instead of truncating, and the authorizer
/// denies every file-escape, pragma, and transaction verb without poisoning
/// the command's transaction.
#[test]
fn the_handler_surface_is_guarded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (sim, _, ledgers) = rig::<Ledger>(11, dir.path(), resident());
    let entity = ledgers.entity("guards/0");
    let (guarded, rows) = sim.block_on(async move {
        let guarded = entity.ask(Guards).await.expect("guards");
        (guarded, entity.ask(CountGuard).await.expect("count"))
    });
    assert_eq!(guarded.columns, ["name", "cents"]);
    assert!(
        guarded.one_of_zero.contains("expected one row, got 0"),
        "{guarded:?}"
    );
    assert!(
        guarded.one_of_two.contains("expected one row, got 2"),
        "{guarded:?}"
    );
    assert!(guarded.over_cap.contains("more than"), "{guarded:?}");
    assert_eq!(guarded.rows_at_cap, MAX_QUERY_ROWS);
    assert!(
        guarded.misbehaviors.is_empty(),
        "{:#?}",
        guarded.misbehaviors
    );
    assert_eq!(rows, 3, "the writes around the denials committed");
}

/// The next command's `begin` rolls back the transaction an abandoned command
/// left open, so its insert is never visible, and the facet stays usable.
#[test]
fn an_abandoned_command_rolls_back_its_transaction_before_the_next_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (sim, _, flaky) = rig::<Flaky>(17, dir.path(), resident());
    let entity = flaky.entity("flaky/0");
    sim.block_on(async move {
        assert_eq!(entity.ask(FlakyInsert(false)).await, Ok(0));
        let err = entity.ask(FlakyInsert(true)).await.expect_err("abandoned");
        assert!(
            matches!(err, EntityError::Call(CallError::Serialization(_))),
            "{err:?}"
        );
        assert_eq!(
            entity.ask(FlakyInsert(false)).await,
            Ok(1),
            "the abandoned insert rolled back"
        );
        assert_eq!(entity.ask(FlakyInsert(false)).await, Ok(2));
    });
}

/// Writes commit one record each and reads none (§7); after hibernation the
/// database rematerializes byte for byte, including the row SQLite drew with
/// `random()`, and takes new writes.
#[test]
fn sql_writes_survive_hibernation_and_reads_commit_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (sim, recorder, ledgers) = rig::<Ledger>(
        23,
        dir.path(),
        EntityConfig {
            idle_after: Duration::from_millis(10),
            snapshot_every: 2, // rehydration exercises the checkpoint and the frames
            ..EntityConfig::default()
        },
    );
    let entity = ledgers.entity("ledger/0");
    let random = sim.block_on(async move {
        assert_eq!(
            entity
                .ask(Add {
                    name: "a".into(),
                    cents: 250
                })
                .await,
            Ok(1)
        );
        assert_eq!(
            entity
                .ask(Add {
                    name: "b".into(),
                    cents: 500
                })
                .await,
            Ok(2)
        );
        let random = entity.ask(AddRandom).await.expect("add random");
        assert_eq!(entity.ask(Total).await, Ok(750 + random));
        assert_eq!(entity.ask(Total).await, Ok(750 + random));
        random
    });
    assert_eq!(count(&recorder, committed), 3, "reads appended nothing");

    sim.run();
    assert_eq!(
        count(&recorder, |e| matches!(e, EntityEvent::Deactivated { .. })),
        1
    );

    let entity = ledgers.entity("ledger/0");
    sim.block_on(async move {
        assert_eq!(entity.ask(Total).await, Ok(750 + random));
        assert_eq!(
            entity
                .ask(Add {
                    name: "c".into(),
                    cents: 1
                })
                .await,
            Ok(4)
        );
    });
}

// --- The bounds (entity-facets §5.3) -------------------------------------------

const PAGE: u64 = 4096;

/// Bounds a test reaches in a few commands: a 32-page database, and 12 pages
/// per transaction.
struct Small;
impl SqlBounds for Small {
    const MAX_DATABASE_BYTES: u64 = 32 * PAGE;
    const MAX_TRANSACTION_BYTES: u64 = 12 * PAGE;
}

/// Rows of 3,000 bytes, one to a page, under [`Small`]'s bounds.
#[derive(Default)]
struct Bin;

impl Entity for Bin {
    type System = SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Sql<Small>,);
    const ENTITY_TYPE: &'static str = "test.SqlBin";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

/// What a write command saw: its first failure, and what a statement after
/// that failure answered.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Wrote {
    failed: Option<SqlError>,
    then: Option<SqlError>,
}

/// Run `statements` in one command, stopping at the first failure; then run
/// one more read, which a transaction over a bound must refuse.
fn write(ctx: &EntityCtx<Bin>, statements: &[&str]) -> Wrote {
    let sql = ctx.sql();
    sql.execute(
        "CREATE TABLE IF NOT EXISTS rows (id INTEGER PRIMARY KEY, b BLOB NOT NULL)",
        &[],
    )
    .expect("ddl");
    for statement in statements {
        if let Err(failed) = sql.execute(statement, &[]) {
            let then = sql.query("SELECT COUNT(*) FROM rows", &[]).err();
            return Wrote {
                failed: Some(failed),
                then,
            };
        }
    }
    Wrote {
        failed: None,
        then: None,
    }
}

/// Insert this many rows, a statement each.
#[derive(Clone, Serialize, Deserialize)]
struct Fill(usize);
impl Message for Fill {
    type Reply = Wrote;
    const MANIFEST: Manifest = Manifest::new("test.SqlFill");
}
impl EntityHandler<Fill> for Bin {
    async fn handle(&self, _state: &(), msg: Fill, ctx: &EntityCtx<Self>) -> (Vec<NoEvent>, Wrote) {
        let insert = "INSERT INTO rows (b) VALUES (randomblob(3000))";
        (vec![], write(ctx, &vec![insert; msg.0]))
    }
}

/// Rewrite the first this many rows in place, in one statement: pages
/// written, none added.
#[derive(Clone, Serialize, Deserialize)]
struct Rewrite(i64);
impl Message for Rewrite {
    type Reply = Wrote;
    const MANIFEST: Manifest = Manifest::new("test.SqlRewrite");
}
impl EntityHandler<Rewrite> for Bin {
    async fn handle(
        &self,
        _state: &(),
        msg: Rewrite,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Wrote) {
        let update = format!("UPDATE rows SET b = randomblob(3000) WHERE id <= {}", msg.0);
        (vec![], write(ctx, &[&update]))
    }
}

/// Every row's id and the hex of its first eight bytes: the database's
/// content, as far as a test tells two apart.
#[derive(Clone, Serialize, Deserialize)]
struct Look;
impl Message for Look {
    type Reply = Vec<(i64, String)>;
    const MANIFEST: Manifest = Manifest::new("test.SqlLook");
}
impl EntityHandler<Look> for Bin {
    async fn handle(
        &self,
        _state: &(),
        _msg: Look,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Vec<(i64, String)>) {
        let sql = ctx.sql();
        let tables = sql
            .query_one(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'rows'",
                &[],
            )
            .expect("tables");
        if integer(tables) == 0 {
            return (vec![], vec![]);
        }
        let rows = sql
            .query("SELECT id, hex(substr(b, 1, 8)) FROM rows ORDER BY id", &[])
            .expect("look")
            .rows
            .into_iter()
            .map(|row| match (&row[0], &row[1]) {
                (SqlValue::Integer(id), SqlValue::Text(head)) => (*id, head.clone()),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        (vec![], rows)
    }
}

const DATABASE_FULL: SqlError = SqlError::DatabaseTooLarge {
    cap: Small::MAX_DATABASE_BYTES,
};

/// Fill until a command crosses the database's bound; reply with that
/// command's answer and the content and commits from just before it.
async fn fill_to_the_bound(
    entity: &entity::EntityRef<Bin>,
    recorder: &Recorder,
) -> (Wrote, Vec<(i64, String)>, usize) {
    for _ in 0..20 {
        let before = entity.ask(Look).await.expect("look");
        let commits = count(recorder, committed);
        let wrote = entity.ask(Fill(3)).await.expect("fill");
        if wrote.failed.is_some() {
            return (wrote, before, commits);
        }
    }
    panic!("twenty fills of three pages never reached a 32-page bound");
}

/// A command whose inserts would grow the database past its bound fails with
/// the bound's error, every later statement in it fails the same way, and
/// nothing of it commits: not the inserts that fit before the one that did
/// not. The entity keeps serving, and a write that grows nothing commits.
#[test]
fn a_transaction_that_would_grow_the_database_past_its_bound_rolls_back_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (sim, recorder, bins) = rig::<Bin>(29, dir.path(), resident());
    let entity = bins.entity("bin/0");
    let probe = recorder.clone();
    let (wrote, before, commits, after, rewrote) = sim.block_on(async move {
        let (wrote, before, commits) = fill_to_the_bound(&entity, &probe).await;
        let after = entity.ask(Look).await.expect("look");
        let rewrote = entity.ask(Rewrite(1)).await.expect("rewrite");
        (wrote, before, commits, after, rewrote)
    });
    assert_eq!(
        wrote,
        Wrote {
            failed: Some(DATABASE_FULL),
            then: Some(DATABASE_FULL),
        }
    );
    assert!(wrote.failed.as_ref().is_some_and(SqlError::is_bound));
    assert_eq!(after, before, "the database is as the last commit left it");
    assert_eq!(
        rewrote,
        Wrote {
            failed: None,
            then: None
        },
        "a write that adds no page still commits"
    );
    assert_eq!(
        count(&recorder, committed),
        commits + 1,
        "the failed command journaled nothing"
    );
}

/// A statement that writes more pages than one transaction may capture fails
/// with that bound's error and rolls the transaction back whole. The pages it
/// wrote to the WAL before the check never reach a record: the next command's
/// write commits, and a reactivation that replays every record rebuilds
/// exactly the content the commands left.
#[test]
fn a_transaction_over_its_page_bound_rolls_back_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (sim, recorder, bins) = rig::<Bin>(
        31,
        dir.path(),
        EntityConfig {
            idle_after: Duration::from_millis(10),
            snapshot_every: 0, // reactivation replays every record
            ..EntityConfig::default()
        },
    );
    let entity = bins.entity("bin/0");
    let probe = recorder.clone();
    let (wrote, before, commits, after, rewrote, left) = sim.block_on(async move {
        for _ in 0..4 {
            let filled = entity.ask(Fill(4)).await.expect("fill");
            assert_eq!(filled.failed, None, "sixteen rows fit the database");
        }
        let before = entity.ask(Look).await.expect("look");
        let commits = count(&probe, committed);
        let wrote = entity.ask(Rewrite(16)).await.expect("rewrite all");
        let after = entity.ask(Look).await.expect("look");
        let rewrote = entity.ask(Rewrite(2)).await.expect("rewrite two");
        let left = entity.ask(Look).await.expect("look");
        (wrote, before, commits, after, rewrote, left)
    });
    let Some(SqlError::TransactionTooLarge { bytes, cap }) = wrote.failed.clone() else {
        panic!("not the transaction's bound: {wrote:?}");
    };
    assert_eq!(cap, Small::MAX_TRANSACTION_BYTES);
    assert!(bytes > cap, "{bytes} bytes over a {cap}-byte bound");
    assert_eq!(
        wrote.then, wrote.failed,
        "the rest of the command fails too"
    );
    assert_eq!(after, before, "the database is as the last commit left it");
    assert_eq!(rewrote.failed, None);
    assert_ne!(left, before, "the two-row rewrite changed the first rows");
    assert_eq!(count(&recorder, committed), commits + 1);

    sim.run();
    let entity = bins.entity("bin/0");
    let replayed = sim.block_on(async move { entity.ask(Look).await.expect("look") });
    assert_eq!(
        replayed, left,
        "replay rebuilt exactly the committed content"
    );
    assert_eq!(
        rehydrations(&recorder),
        [(false, 0), (false, commits as u64 + 1)]
    );
}

/// Each rehydration's `(from_snapshot, replayed)`, in order.
fn rehydrations(recorder: &Recorder) -> Vec<(bool, u64)> {
    recorder
        .events()
        .iter()
        .filter_map(|e| match e.as_app::<EntityEvent>() {
            Some(EntityEvent::Rehydrated {
                from_snapshot,
                replayed,
                ..
            }) => Some((*from_snapshot, *replayed)),
            _ => None,
        })
        .collect()
}

/// Fill a database to its bound, hibernate, and reactivate under `cfg`:
/// the content survives, a write that adds no page commits, and one that adds
/// pages still fails. Replies with the rehydrations seen.
fn at_the_bound(seed: u64, cfg: EntityConfig) -> Vec<(bool, u64)> {
    let dir = tempfile::tempdir().expect("tempdir");
    let (sim, recorder, bins) = rig::<Bin>(seed, dir.path(), cfg);
    let entity = bins.entity("bin/0");
    let probe = recorder.clone();
    let full = sim.block_on(async move {
        fill_to_the_bound(&entity, &probe).await;
        entity.ask(Look).await.expect("look")
    });
    sim.run();
    let entity = bins.entity("bin/0");
    let (restored, rewrote, grew) = sim.block_on(async move {
        let restored = entity.ask(Look).await.expect("look");
        let rewrote = entity.ask(Rewrite(1)).await.expect("rewrite");
        let grew = entity.ask(Fill(3)).await.expect("fill");
        (restored, rewrote, grew)
    });
    assert_eq!(restored, full, "the full database rematerialized");
    assert_eq!(
        rewrote.failed, None,
        "a write in place commits at the bound"
    );
    assert_eq!(grew.failed, Some(DATABASE_FULL), "the bound still holds");
    rehydrations(&recorder)
}

/// A database at its bound activates from a snapshot taken at the bound, and
/// from a replay of every record.
#[test]
fn a_database_at_its_bound_activates_snapshots_and_replays() {
    let hibernating = |snapshot_every| EntityConfig {
        idle_after: Duration::from_millis(10),
        snapshot_every,
        ..EntityConfig::default()
    };
    let from_snapshot = at_the_bound(37, hibernating(1));
    assert_eq!(
        from_snapshot,
        [(false, 0), (true, 0)],
        "restored from the snapshot"
    );
    let replayed = at_the_bound(37, hibernating(0));
    assert!(
        matches!(replayed[..], [(false, 0), (false, n)] if n > 5),
        "replayed every record: {replayed:?}"
    );
}

/// Run each statement, as a query where the flag says so, in one command;
/// reply with what each answered.
#[derive(Clone, Serialize, Deserialize)]
struct Script(Vec<(bool, String)>);
impl Message for Script {
    type Reply = Vec<Option<SqlError>>;
    const MANIFEST: Manifest = Manifest::new("test.SqlScript");
}
impl EntityHandler<Script> for Ledger {
    async fn handle(
        &self,
        _state: &(),
        Script(statements): Script,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Vec<Option<SqlError>>) {
        ensure_schema(ctx);
        let sql = ctx.sql();
        let run = |(query, statement): (bool, String)| match query {
            true => sql.query_one(&statement, &[]).err(),
            false => sql.execute(&statement, &[]).err(),
        };
        (vec![], statements.into_iter().map(run).collect())
    }
}

/// Run each script in a command of its own, after one that inserted a row of 1
/// cent, and reply with the last one's answers and the total, both live and
/// replayed.
fn after_scripts(seed: u64, scripts: &[&[(bool, &str)]]) -> (Vec<Option<SqlError>>, i64, i64) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = EntityConfig {
        idle_after: Duration::from_millis(10),
        snapshot_every: 0, // reactivation replays every record
        ..EntityConfig::default()
    };
    let (sim, _, ledgers) = rig::<Ledger>(seed, dir.path(), cfg);
    let entity = ledgers.entity("script/0");
    let owned =
        |script: &&[(bool, &str)]| script.iter().map(|&(q, s)| (q, s.to_string())).collect();
    let scripts: Vec<Vec<(bool, String)>> = scripts.iter().map(owned).collect();
    let (answers, live) = sim.block_on(async move {
        let first = Add {
            name: "first".into(),
            cents: 1,
        };
        entity.ask(first).await.expect("add");
        let mut answers = Vec::new();
        for script in scripts {
            answers = entity.ask(Script(script)).await.expect("it commits");
        }
        (answers, entity.ask(Total).await.expect("total"))
    });
    sim.run();
    let entity = ledgers.entity("script/0");
    let replayed = sim.block_on(async move { entity.ask(Total).await.expect("total") });
    (answers, live, replayed)
}

/// Entity-facets §3.2, §5.3: a statement that answers an error leaves none of
/// its writes to commit, whichever check failed it.
#[test]
fn a_failed_statement_changes_nothing() {
    let many = format!(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x <= {MAX_QUERY_ROWS}) \
         INSERT INTO entries SELECT 'many', 100 FROM n RETURNING cents"
    );
    let (answers, live, replayed) = after_scripts(
        43,
        &[&[
            (false, "INSERT INTO entries VALUES ('kept', 2)"),
            (
                false,
                "INSERT INTO entries VALUES ('x', 100) RETURNING cents",
            ),
            (
                true,
                "INSERT INTO entries VALUES ('x', 100), ('x', 100) RETURNING cents",
            ),
            (true, &many),
            (
                true,
                "UPDATE entries SET cents = 100 WHERE name = 'none' RETURNING cents",
            ),
            (false, "INSERT INTO entries VALUES ('kept', 4)"),
        ]],
    );
    let failed: Vec<bool> = answers.iter().map(Option::is_some).collect();
    assert_eq!(
        failed,
        [false, true, true, true, true, false],
        "{answers:?}"
    );
    assert_eq!((live, replayed), (7, 7), "only what succeeded committed");
}

/// The pages a failed statement spilled to the WAL reach no record, so replay
/// rebuilds what the command left. Each row fills most of a page, and SQLite
/// spills past 2,000 KiB of dirty ones. The statement grows the database while
/// it rewrites committed pages: undoing it rewrites only the committed ones,
/// over the first frames it spilled, and leaves the later ones.
#[test]
fn a_failed_statement_leaves_no_page_to_capture() {
    let rows = |count, cents| {
        format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {count}) \
             INSERT INTO entries SELECT hex(zeroblob(1800)), {cents} FROM n"
        )
    };
    let trigger = "CREATE TRIGGER bump AFTER INSERT ON entries WHEN NEW.cents = 9 BEGIN \
                   UPDATE entries SET cents = 100 WHERE rowid = 1 + NEW.rowid % 400; END";
    let (answers, live, replayed) = after_scripts(
        47,
        &[
            &[(false, &rows(400, 0)), (false, trigger)],
            &[
                (true, &format!("{} RETURNING cents", rows(1200, 9))),
                (false, "INSERT INTO entries VALUES ('kept', 2)"),
            ],
        ],
    );
    assert!(
        matches!(&answers[..], [Some(SqlError::Statement(_)), None]),
        "{answers:?}"
    );
    assert_eq!((live, replayed), (3, 3), "only what succeeded committed");
}

/// A conflict clause that rolls the transaction back takes the command's
/// earlier statements with it, so its later ones fail too, and the command
/// commits none of them. The entity keeps serving.
#[test]
fn a_statement_that_rolls_the_transaction_back_fails_the_rest() {
    let (answers, live, replayed) = after_scripts(
        53,
        &[&[
            (false, "CREATE UNIQUE INDEX one ON entries (name)"),
            (false, "INSERT INTO entries VALUES ('lost', 2)"),
            (
                false,
                "INSERT OR ROLLBACK INTO entries VALUES ('first', 100)",
            ),
            (false, "INSERT INTO entries VALUES ('later', 100)"),
        ]],
    );
    let [None, None, Some(failed), Some(then)] = &answers[..] else {
        panic!("{answers:?}");
    };
    assert!(matches!(failed, SqlError::RolledBack(_)), "{failed:?}");
    assert!(!failed.is_bound());
    assert_eq!(then, failed);
    assert_eq!((live, replayed), (1, 1));
}
