//! The SQL facet on the `Local` tier (facets §5.3): WAL frames commit with the
//! command, a read or a command without SQL commits nothing, the handler's
//! statements are guarded, an abandoned command rolls back, and the checkpoint
//! plus frames replay nondeterministic SQL across hibernation (E12, E20).
#![cfg(feature = "sql")]

mod support;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use actor_core::CallError;
use actor_core::LocalSystemBuilder;
use actor_core::Manifest;
use actor_core::Message;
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
    select_over_cap: String,
    query_over_cap: String,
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
            .select("SELECT name, cents FROM entries", &[])
            .expect("select")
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
        let select_over_cap = sql.select(bulk, &[]).expect_err("over the cap").to_string();
        let query_over_cap = sql.query(bulk, &[]).expect_err("over the cap").to_string();
        let rows_at_cap = sql
            .select(&format!("{bulk} LIMIT {MAX_QUERY_ROWS}"), &[])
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
            select_over_cap,
            query_over_cap,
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
    let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner())
        .events(Arc::new(recorder.clone()))
        .build();
    let entities = system.entities::<G>(EntityConfig {
        data_dir: Some(dir.to_path_buf()),
        ..cfg
    });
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
    assert!(guarded.select_over_cap.contains("more than"), "{guarded:?}");
    assert!(guarded.query_over_cap.contains("more than"), "{guarded:?}");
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
