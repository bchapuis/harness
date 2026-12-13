//! The `Ledger` entity, whose durable state is all its SQLite database
//! (entity-facets §5.3), and the messages both SQL suites send it.

use actor::Manifest;
use actor::Message;
use actor_simulation::SimSystem;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::NoEvent;
use entity::facet::Sql;
use entity::facet::SqlValue;
use serde::Deserialize;
use serde::Serialize;

#[derive(Default)]
pub struct Ledger;

impl Entity for Ledger {
    type System = SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Sql,);
    const ENTITY_TYPE: &'static str = "test.SqlLedger";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

/// Schema setup is a journaled write like any other (entity-facets §5.3); `IF NOT
/// EXISTS` makes it a no-op after the first commit and on every replay.
pub fn ensure_schema(ctx: &EntityCtx<Ledger>) {
    ctx.sql()
        .execute(
            "CREATE TABLE IF NOT EXISTS entries (name TEXT NOT NULL, cents INTEGER NOT NULL)",
            &[],
        )
        .expect("ddl");
}

/// Insert one entry and reply with the row count, reading the command's own write.
#[derive(Clone, Serialize, Deserialize)]
pub struct Add {
    pub name: String,
    pub cents: i64,
}
impl Message for Add {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("test.SqlAdd");
}
impl EntityHandler<Add> for Ledger {
    async fn handle(&self, _state: &(), msg: Add, ctx: &EntityCtx<Self>) -> (Vec<NoEvent>, i64) {
        ensure_schema(ctx);
        let sql = ctx.sql();
        sql.execute(
            "INSERT INTO entries (name, cents) VALUES (?1, ?2)",
            &[SqlValue::Text(msg.name), SqlValue::Integer(msg.cents)],
        )
        .expect("insert");
        let row = sql
            .query_one("SELECT COUNT(*) FROM entries", &[])
            .expect("count");
        let SqlValue::Integer(count) = row[0] else {
            panic!("count is an integer");
        };
        (vec![], count)
    }
}

/// Insert and reply with a value SQLite draws with `random()`: nondeterministic
/// SQL is fine under physical replication (entity-facets §5.3; F1 holds on the frames).
#[derive(Clone, Serialize, Deserialize)]
pub struct AddRandom;
impl Message for AddRandom {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("test.SqlAddRandom");
}
impl EntityHandler<AddRandom> for Ledger {
    async fn handle(
        &self,
        _state: &(),
        _msg: AddRandom,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, i64) {
        ensure_schema(ctx);
        let sql = ctx.sql();
        sql.execute(
            "INSERT INTO entries (name, cents) VALUES ('random', random() % 1000000)",
            &[],
        )
        .expect("insert random");
        let row = sql
            .query_one(
                "SELECT cents FROM entries WHERE name = 'random' ORDER BY rowid DESC LIMIT 1",
                &[],
            )
            .expect("read back");
        let SqlValue::Integer(value) = row[0] else {
            panic!("cents is an integer");
        };
        (vec![], value)
    }
}

/// The sum of all entries: a read, so no frames and no commit (§7).
#[derive(Clone, Serialize, Deserialize)]
pub struct Total;
impl Message for Total {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("test.SqlTotal");
}
impl EntityHandler<Total> for Ledger {
    async fn handle(&self, _state: &(), _msg: Total, ctx: &EntityCtx<Self>) -> (Vec<NoEvent>, i64) {
        let row = ctx
            .sql()
            .query_one(
                "SELECT COALESCE(SUM(cents), 0) FROM entries \
                 WHERE name IN (SELECT name FROM entries)",
                &[],
            )
            .expect("sum");
        let SqlValue::Integer(total) = row[0] else {
            panic!("sum is an integer");
        };
        (vec![], total)
    }
}
