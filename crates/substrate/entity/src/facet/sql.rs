//! The SQL facet (entity-facets §5.3): a private SQLite database per entity.
//!
//! A command's statements run in one transaction, opened lazily on the first
//! statement. Seal commits it locally and ships the WAL frames it appended as one
//! record, so replay copies pages and never re-executes SQL (F1). The file is a
//! cache that a failed outcome discards (E20), which is why `synchronous=OFF` is
//! sound. A snapshot checkpoints the WAL and stores the file as page-aligned
//! chunks.

use std::fs;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use rusqlite::Connection;
use serde::Deserialize;
use serde::Serialize;

use crate::blob::BlobId;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::facet::blob_io::RootSet;
use crate::facet::blob_io::get_concat;
use crate::facet::blob_io::io_facet_err;
use crate::facet::blob_io::put_chunked;
use crate::facet::seam::Facet;
use crate::facet::seam::FacetCell;
use crate::facet::seam::FacetEnv;
use crate::facet::seam::FacetError;
use crate::facet::seam::FacetOf;
use crate::facet::seam::HasFacet;
use crate::facet::seam::decode_payload;
use crate::facet::seam::encode_payload;

const PAGE_SIZE: u32 = 4096;
const WAL_HEADER_BYTES: u64 = 32;
const FRAME_HEADER_BYTES: u64 = 24;
const CHUNK_BYTES: usize = (PAGE_SIZE as usize) * 64;

/// The most rows one query returns. Statements run on the shard leader, so an
/// unbounded result is a local-resource hazard.
pub const MAX_QUERY_ROWS: usize = 10_000;

/// The default bound on a database's size: 64 MiB.
///
/// An activation materializes the whole image before its first command, and a
/// snapshot rereads and rehashes all of it, so this bound prices both
/// (hardware-envelope §2). Off local NVMe, 2^26 bytes read in about 10 ms,
/// hash under BLAKE3 in about 22 ms, and write back in a few more: some 40 ms,
/// under the 100 ms that hardware-envelope §3.8 calls visible, with the margin
/// hardware-envelope §3.7 keeps for the tail. The next power of two lands at
/// 80 ms, with none. A copy to a new replica then costs half a second of uplink
/// per peer (hardware-envelope §3.9), and a thousand activations restoring at
/// once hold 64 GB, half the smaller machine.
pub const MAX_DATABASE_BYTES: u64 = 64 << 20;

/// The default bound on one transaction's captured pages: 4 MiB, 1,024 pages.
///
/// The pages travel as one record in the command's batch, which a quorum
/// append sends to each of the two other replicas over the one uplink
/// (hardware-envelope I2): 2^22 bytes cost 2 × 32 ms = 64 ms of the port, under
/// the 100 ms of hardware-envelope §3.8, where 8 MiB would cost 128. It is also
/// a quarter of the transport's 16 MiB frame, which the whole batch, the other
/// facets' records included, has to fit.
pub const MAX_TRANSACTION_BYTES: u64 = 4 << 20;

/// An entity type's bounds on its SQL facet (entity-facets §5.3), chosen where
/// it declares it: `Sql` takes [`DefaultSqlBounds`], `Sql<B>` takes `B`'s. Each
/// is rounded down to whole 4 KiB pages, and neither can be below two pages.
pub trait SqlBounds: Send + Sync + 'static {
    /// The most bytes the database file may hold.
    const MAX_DATABASE_BYTES: u64;
    /// The most page bytes one transaction may capture into its record.
    const MAX_TRANSACTION_BYTES: u64;
}

/// [`MAX_DATABASE_BYTES`] and [`MAX_TRANSACTION_BYTES`]: what [`Sql`] takes
/// unless its entity type chooses otherwise.
pub struct DefaultSqlBounds;

impl SqlBounds for DefaultSqlBounds {
    const MAX_DATABASE_BYTES: u64 = MAX_DATABASE_BYTES;
    const MAX_TRANSACTION_BYTES: u64 = MAX_TRANSACTION_BYTES;
}

/// A bound in whole pages, at least two.
fn pages(bytes: u64) -> u64 {
    (bytes / PAGE_SIZE as u64).max(2)
}

/// The SQL facet under `B`'s bounds. Reach it through
/// [`EntityCtx::sql`](crate::EntityCtx::sql).
pub struct Sql<B = DefaultSqlBounds>(PhantomData<fn() -> B>);

/// A statement failed; the handler maps it into its reply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SqlError {
    /// The statement failed on its own and changed nothing; the command's
    /// transaction goes on.
    Statement(String),
    /// The statement failed and SQLite rolled the whole transaction back with
    /// it, as an `OR ROLLBACK` conflict clause asks. Every later statement of
    /// the command fails the same way, so nothing of it commits.
    RolledBack(String),
    /// The command's writes would take the database past its `cap` bytes. The
    /// whole transaction rolled back, and every later statement of the command
    /// fails the same way, so nothing of it commits. A local disk that fills
    /// answers the same.
    DatabaseTooLarge { cap: u64 },
    /// The command's transaction would capture `bytes` of pages, over its
    /// `cap`. It rolled back as for [`DatabaseTooLarge`](Self::DatabaseTooLarge).
    TransactionTooLarge { bytes: u64, cap: u64 },
}

impl SqlError {
    /// Whether the transaction crossed a bound and rolled back.
    pub fn is_bound(&self) -> bool {
        !matches!(self, SqlError::Statement(_) | SqlError::RolledBack(_))
    }
}

impl std::fmt::Display for SqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SqlError::Statement(e) => write!(f, "sql error: {e}"),
            SqlError::RolledBack(e) => {
                write!(f, "sql error: {e}; the command's transaction rolled back")
            }
            SqlError::DatabaseTooLarge { cap } => write!(
                f,
                "sql: the database would grow past its {cap}-byte bound; the command's \
                 transaction rolled back"
            ),
            SqlError::TransactionTooLarge { bytes, cap } => write!(
                f,
                "sql: the command's transaction would capture {bytes} bytes, over its \
                 {cap}-byte bound; it rolled back"
            ),
        }
    }
}

impl std::error::Error for SqlError {}

/// One SQL value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl rusqlite::ToSql for SqlValue {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use rusqlite::types::ToSqlOutput;
        use rusqlite::types::ValueRef;
        Ok(match self {
            SqlValue::Null => ToSqlOutput::Borrowed(ValueRef::Null),
            SqlValue::Integer(i) => ToSqlOutput::Borrowed(ValueRef::Integer(*i)),
            SqlValue::Real(r) => ToSqlOutput::Borrowed(ValueRef::Real(*r)),
            SqlValue::Text(s) => ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes())),
            SqlValue::Blob(b) => ToSqlOutput::Borrowed(ValueRef::Blob(b)),
        })
    }
}

impl From<rusqlite::types::ValueRef<'_>> for SqlValue {
    fn from(value: rusqlite::types::ValueRef<'_>) -> SqlValue {
        use rusqlite::types::ValueRef;
        match value {
            ValueRef::Null => SqlValue::Null,
            ValueRef::Integer(i) => SqlValue::Integer(i),
            ValueRef::Real(r) => SqlValue::Real(r),
            ValueRef::Text(t) => SqlValue::Text(String::from_utf8_lossy(t).into_owned()),
            ValueRef::Blob(b) => SqlValue::Blob(b.to_vec()),
        }
    }
}

/// Rows with their column names, in the same order as each row's values.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<SqlValue>>,
}

/// The record payload: one transaction's WAL frames, `(page number, page)`.
#[derive(Serialize, Deserialize)]
struct SqlDelta {
    page_size: u32,
    /// The database size in pages after the commit.
    db_pages: u32,
    frames: Vec<(u32, Vec<u8>)>,
}

/// The snapshot contribution: the database file as chunks.
#[derive(Serialize, Deserialize)]
struct SqlManifest {
    page_size: u32,
    db_bytes: u64,
    chunk_bytes: u32,
    chunks: Vec<BlobId>,
}

/// `Idle` outside a command, `Active` in one that has run no SQL, `Open` once
/// its first statement began the transaction, `Failed` once a statement took
/// the transaction with it, by crossing a bound or by its own conflict clause,
/// and `Lost` if a rollback failed, which fails the command at seal.
#[derive(Clone, PartialEq)]
enum TxnState {
    Idle,
    Active,
    Open,
    Failed(SqlError),
    Lost,
}

struct SqlDb {
    path: PathBuf,
    conn: Mutex<Option<Connection>>,
    txn: Mutex<TxnState>,
    /// WAL bytes already captured.
    tail: Mutex<u64>,
    /// Set only around a handler's statement, where the authorizer denies what
    /// could reach outside this database or break the facet's transaction.
    restrict: Arc<AtomicBool>,
    roots: Mutex<RootSet>,
    /// `SqlBounds::MAX_DATABASE_BYTES`, in pages.
    max_pages: u64,
    /// `SqlBounds::MAX_TRANSACTION_BYTES`, in pages.
    max_txn_pages: u64,
}

impl SqlDb {
    fn sibling(&self, suffix: &str) -> PathBuf {
        let mut os = self.path.clone().into_os_string();
        os.push(suffix);
        PathBuf::from(os)
    }

    /// Open the connection: WAL, as a capture reads its frames; no fsync, as the file
    /// is a cache; no autocheckpoint, as the host times checkpoints.
    fn ensure_conn(&self) -> Result<(), FacetError> {
        let mut conn = self.conn.lock().expect("sql conn lock");
        if conn.is_some() {
            return Ok(());
        }
        let opened = Connection::open(&self.path).map_err(sql_facet_err)?;
        opened
            .pragma_update(None, "page_size", PAGE_SIZE)
            .map_err(sql_facet_err)?;
        let mode: String = opened
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            .map_err(sql_facet_err)?;
        if mode != "wal" {
            return Err(FacetError(format!("sql: journal_mode is {mode}, not wal")));
        }
        opened
            .pragma_update(None, "synchronous", "OFF")
            .map_err(sql_facet_err)?;
        let _autockpt: i64 = opened
            .query_row("PRAGMA wal_autocheckpoint=0", [], |row| row.get(0))
            .map_err(sql_facet_err)?;
        // Per connection, so set on every open; a handler cannot raise it, as
        // the authorizer denies it every pragma. SQLite keeps a database that
        // is already larger at its size.
        let _max: i64 = opened
            .query_row(
                &format!("PRAGMA max_page_count={}", self.max_pages),
                [],
                |row| row.get(0),
            )
            .map_err(sql_facet_err)?;
        // A denylist, so it fails open on a new action; extension loading is off
        // at the C API, so nothing it misses can leave the database. A temporary
        // object would live outside the database's bound and every capture.
        let restrict = Arc::clone(&self.restrict);
        opened
            .authorizer(Some(move |ctx: rusqlite::hooks::AuthContext<'_>| {
                use rusqlite::hooks::AuthAction;
                use rusqlite::hooks::Authorization;
                if !restrict.load(Ordering::Relaxed) {
                    return Authorization::Allow;
                }
                match ctx.action {
                    AuthAction::Attach { .. }
                    | AuthAction::Detach { .. }
                    | AuthAction::Pragma { .. }
                    | AuthAction::Transaction { .. }
                    | AuthAction::Savepoint { .. }
                    | AuthAction::CreateTempTable { .. }
                    | AuthAction::CreateTempIndex { .. }
                    | AuthAction::CreateTempTrigger { .. }
                    | AuthAction::CreateTempView { .. } => Authorization::Deny,
                    // `CREATE TABLE temp.t` reports a plain create on `temp`.
                    AuthAction::CreateTable { .. }
                    | AuthAction::CreateIndex { .. }
                    | AuthAction::CreateTrigger { .. }
                    | AuthAction::CreateView { .. }
                    | AuthAction::CreateVtable { .. }
                        if ctx.database_name == Some("temp") =>
                    {
                        Authorization::Deny
                    }
                    _ => Authorization::Allow,
                }
            }))
            .map_err(sql_facet_err)?;
        *conn = Some(opened);
        Ok(())
    }

    fn ensure_txn(&self) -> Result<(), FacetError> {
        let mut txn = self.txn.lock().expect("sql txn lock");
        if *txn == TxnState::Open {
            return Ok(());
        }
        debug_assert!(
            *txn == TxnState::Active,
            "a statement outside a live command"
        );
        self.ensure_conn()?;
        let conn = self.conn.lock().expect("sql conn lock");
        conn.as_ref()
            .expect("ensure_conn opened")
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(sql_facet_err)?;
        *txn = TxnState::Open;
        Ok(())
    }

    /// Roll back what an abandoned command, which never seals, left open.
    fn rollback_if_open(&self) -> Result<(), FacetError> {
        let mut txn = self.txn.lock().expect("sql txn lock");
        if *txn == TxnState::Open {
            if let Some(conn) = self.conn.lock().expect("sql conn lock").as_ref() {
                self.roll_back(conn)?;
            }
            *txn = TxnState::Idle;
        }
        Ok(())
    }

    /// Roll back the open transaction and empty the WAL. Pages the transaction
    /// spilled stay in the WAL file past the last commit, where the next
    /// capture would read them, so a checkpoint folds the committed frames,
    /// every one captured already, into the file and truncates the rest away.
    fn roll_back(&self, conn: &Connection) -> Result<(), FacetError> {
        if !conn.is_autocommit() {
            conn.execute_batch("ROLLBACK").map_err(sql_facet_err)?;
        }
        checkpoint_conn(conn)?;
        *self.tail.lock().expect("sql tail lock") = 0;
        Ok(())
    }

    fn wal_len(&self) -> u64 {
        fs::metadata(self.sibling("-wal"))
            .map(|m| m.len())
            .unwrap_or(0)
    }

    /// The pages the open transaction has written to the WAL since the last
    /// capture.
    fn pending_pages(&self) -> u64 {
        let start = (*self.tail.lock().expect("sql tail lock")).max(WAL_HEADER_BYTES);
        self.wal_len().saturating_sub(start) / (FRAME_HEADER_BYTES + PAGE_SIZE as u64)
    }

    /// Undo a failed statement, before which the WAL was `wal_len` bytes. The
    /// pages it spilled stay past the WAL's end as SQLite counts it, where the
    /// next capture would read them, so they are cut off: every page written
    /// before the statement was flushed by the check after the one before it.
    fn undo_statement(&self, conn: &Connection, wal_len: u64) -> Result<(), FacetError> {
        conn.execute_batch("ROLLBACK TO statement; RELEASE statement")
            .map_err(sql_facet_err)?;
        if self.wal_len() > wal_len {
            fs::OpenOptions::new()
                .write(true)
                .open(self.sibling("-wal"))
                .and_then(|wal| wal.set_len(wal_len))
                .map_err(io_facet_err("sql"))?;
        }
        Ok(())
    }

    /// After a statement: the error that ends the transaction, if its pages
    /// would cross the transaction's bound. Every dirty page is flushed to the
    /// WAL first, where a page the transaction already wrote is overwritten in
    /// place, so the count is the record's; the commit may add one frame.
    fn over_txn_bound(&self, conn: &Connection) -> Result<Option<SqlError>, SqlError> {
        conn.cache_flush().map_err(stmt_err)?;
        let pages = self.pending_pages() + 1;
        Ok(
            (pages > self.max_txn_pages).then(|| SqlError::TransactionTooLarge {
                bytes: pages * PAGE_SIZE as u64,
                cap: self.max_txn_pages * PAGE_SIZE as u64,
            }),
        )
    }

    /// A statement failed the whole transaction: roll it back, if SQLite has
    /// not, and fail the rest of the command with `err`.
    fn fail_txn(&self, conn: &Connection, err: SqlError) -> SqlError {
        let (state, err) = match self.roll_back(conn) {
            Ok(()) => (TxnState::Failed(err.clone()), err),
            // The form may still hold the transaction's pages: seal fails the
            // command, and the host discards the form (E20).
            Err(e) => (
                TxnState::Lost,
                SqlError::Statement(format!("{err}, but {e}")),
            ),
        };
        *self.txn.lock().expect("sql txn lock") = state;
        err
    }

    /// The WAL frames appended since the last capture.
    fn capture(&self) -> Result<Option<SqlDelta>, FacetError> {
        let wal = self.sibling("-wal");
        let len = self.wal_len();
        let mut tail = self.tail.lock().expect("sql tail lock");
        if len < *tail {
            // A checkpoint truncated the WAL.
            *tail = 0;
        }
        let start = (*tail).max(WAL_HEADER_BYTES);
        if len <= start {
            return Ok(None);
        }
        let mut file = fs::File::open(&wal).map_err(io_facet_err("sql"))?;
        let mut header = [0u8; WAL_HEADER_BYTES as usize];
        file.read_exact(&mut header).map_err(io_facet_err("sql"))?;
        let page_size = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        if page_size != PAGE_SIZE {
            return Err(FacetError(format!(
                "sql: wal page size {page_size}, facet fixes {PAGE_SIZE}"
            )));
        }
        let frame_len = FRAME_HEADER_BYTES + page_size as u64;
        let count = (len - start) / frame_len;
        if count == 0 {
            return Ok(None);
        }
        let mut region = vec![0u8; (count * frame_len) as usize];
        file.seek(SeekFrom::Start(start))
            .map_err(io_facet_err("sql"))?;
        file.read_exact(&mut region).map_err(io_facet_err("sql"))?;
        let mut frames = Vec::with_capacity(count as usize);
        let mut db_pages = 0u32;
        for frame in region.chunks_exact(frame_len as usize) {
            let pgno = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]);
            let after = u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]);
            if after != 0 {
                db_pages = after; // only a commit frame carries the size
            }
            frames.push((pgno, frame[FRAME_HEADER_BYTES as usize..].to_vec()));
        }
        *tail = start + count * frame_len;
        if db_pages == 0 {
            // A record without a commit frame would not reproduce a committed state.
            return Err(FacetError("sql: captured frames carry no commit".into()));
        }
        Ok(Some(SqlDelta {
            page_size,
            db_pages,
            frames,
        }))
    }

    fn apply_delta(&self, delta: &SqlDelta) -> Result<(), FacetError> {
        // No pager cache may survive the direct writes.
        drop(self.conn.lock().expect("sql conn lock").take());
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.path)
            .map_err(io_facet_err("sql"))?;
        for (pgno, page) in &delta.frames {
            if *pgno == 0 || page.len() != delta.page_size as usize {
                return Err(FacetError("sql: malformed frame record".into()));
            }
            file.seek(SeekFrom::Start((*pgno as u64 - 1) * delta.page_size as u64))
                .map_err(io_facet_err("sql"))?;
            file.write_all(page).map_err(io_facet_err("sql"))?;
        }
        file.set_len(delta.db_pages as u64 * delta.page_size as u64)
            .map_err(io_facet_err("sql"))?;
        Ok(())
    }

    /// Fold the WAL into the file, so the file alone is the committed image.
    fn checkpoint(&self) -> Result<(), FacetError> {
        let conn = self.conn.lock().expect("sql conn lock");
        if let Some(conn) = conn.as_ref() {
            checkpoint_conn(conn)?;
        }
        *self.tail.lock().expect("sql tail lock") = 0;
        Ok(())
    }

    fn delete_files(&self) {
        drop(self.conn.lock().expect("sql conn lock").take());
        let _ = fs::remove_file(self.sibling("-wal"));
        let _ = fs::remove_file(self.sibling("-shm"));
        let _ = fs::remove_file(&self.path);
        *self.tail.lock().expect("sql tail lock") = 0;
        *self.txn.lock().expect("sql txn lock") = TxnState::Idle;
    }
}

/// `None` until restore materializes the database.
#[derive(Clone, Default)]
pub struct SqlForm(Option<Arc<SqlDb>>);

impl SqlForm {
    fn db(&self) -> Result<&Arc<SqlDb>, FacetError> {
        self.0
            .as_ref()
            .ok_or_else(|| FacetError("sql: database not materialized".into()))
    }
}

#[derive(Default)]
pub struct SqlStage {
    delta: Option<Vec<u8>>,
}

impl<G: Entity, B: SqlBounds> FacetOf<G> for Sql<B> {}

impl<B: SqlBounds> Facet for Sql<B> {
    const TAG: u8 = 3;
    const PHYSICAL: bool = true;

    type Form = SqlForm;
    type Stage = SqlStage;

    fn begin(form: &mut SqlForm, _stage: &mut SqlStage) -> Result<(), FacetError> {
        let db = form.db()?;
        db.rollback_if_open()?;
        *db.txn.lock().expect("sql txn lock") = TxnState::Active;
        Ok(())
    }

    fn seal(form: &mut SqlForm, stage: &mut SqlStage) -> Result<(), FacetError> {
        let db = form.db()?;
        let state = std::mem::replace(&mut *db.txn.lock().expect("sql txn lock"), TxnState::Idle);
        if state == TxnState::Lost {
            return Err(FacetError(
                "sql: a transaction that failed did not roll back".into(),
            ));
        }
        // A `Failed` transaction rolled back already: nothing to capture.
        if state == TxnState::Open {
            {
                let conn = db.conn.lock().expect("sql conn lock");
                let conn = conn
                    .as_ref()
                    .ok_or_else(|| FacetError("sql: connection closed mid-command".into()))?;
                conn.execute_batch("COMMIT").map_err(sql_facet_err)?;
            }
            if let Some(delta) = db.capture()? {
                // The statements' checks keep this from happening; were it to,
                // failing here keeps an oversized record out of the journal.
                if delta.frames.len() as u64 > db.max_txn_pages {
                    return Err(FacetError(format!(
                        "sql: a transaction captured {} pages, over its bound of {}",
                        delta.frames.len(),
                        db.max_txn_pages
                    )));
                }
                stage.delta = Some(encode_payload(&delta));
            }
        }
        Ok(())
    }

    fn drain(stage: SqlStage) -> Vec<Vec<u8>> {
        stage.delta.into_iter().collect()
    }

    fn fold(form: &mut SqlForm, payload: &[u8]) -> Result<(), FacetError> {
        let delta: SqlDelta = decode_payload("sql record", payload)?;
        form.db()?.apply_delta(&delta)
    }

    fn discard(form: &mut SqlForm) {
        if let Some(db) = &form.0 {
            db.delete_files();
        }
        form.0 = None;
    }

    async fn snapshot(form: &SqlForm, env: &FacetEnv) -> Result<Vec<u8>, FacetError> {
        let db = form.db()?;
        db.checkpoint()?;
        // No file means no write ever ran: an empty database.
        let mut parts: Vec<Vec<u8>> = Vec::new();
        match fs::File::open(&db.path) {
            Ok(mut file) => loop {
                let mut chunk = Vec::with_capacity(CHUNK_BYTES);
                (&mut file)
                    .take(CHUNK_BYTES as u64)
                    .read_to_end(&mut chunk)
                    .map_err(io_facet_err("sql"))?;
                if chunk.is_empty() {
                    break;
                }
                parts.push(chunk);
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_facet_err("sql")(e)),
        }
        let db_bytes = parts.iter().map(|part| part.len() as u64).sum();
        let chunks = put_chunked(env.blobs(), parts, "sql snapshot").await?;
        db.roots
            .lock()
            .expect("sql roots lock")
            .extend(chunks.iter().copied());
        Ok(encode_payload(&SqlManifest {
            page_size: PAGE_SIZE,
            db_bytes,
            chunk_bytes: CHUNK_BYTES as u32,
            chunks,
        }))
    }

    async fn restore(part: Option<&[u8]>, env: &FacetEnv) -> Result<SqlForm, FacetError> {
        let path = env.scratch_path("db");
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir).map_err(io_facet_err("sql"))?;
        }
        let db = SqlDb {
            path,
            conn: Mutex::new(None),
            txn: Mutex::new(TxnState::Idle),
            tail: Mutex::new(0),
            restrict: Arc::new(AtomicBool::new(false)),
            roots: Mutex::new(RootSet::default()),
            max_pages: pages(B::MAX_DATABASE_BYTES),
            max_txn_pages: pages(B::MAX_TRANSACTION_BYTES),
        };
        // The previous activation's files are not trusted.
        db.delete_files();
        if let Some(bytes) = part {
            let manifest: SqlManifest = decode_payload("sql restore", bytes)?;
            if manifest.page_size != PAGE_SIZE {
                return Err(FacetError(format!(
                    "sql: manifest page size {}, facet fixes {PAGE_SIZE}",
                    manifest.page_size
                )));
            }
            let mut image = get_concat(env.blobs(), &manifest.chunks, "sql snapshot").await?;
            image.truncate(manifest.db_bytes as usize);
            db.roots
                .lock()
                .expect("sql roots lock")
                .reset(manifest.chunks);
            if !image.is_empty() {
                fs::write(&db.path, &image).map_err(io_facet_err("sql"))?;
            }
        }
        Ok(SqlForm(Some(Arc::new(db))))
    }

    fn roots(form: &SqlForm) -> std::collections::BTreeSet<BlobId> {
        match &form.0 {
            Some(db) => db.roots.lock().expect("sql roots lock").ids(),
            None => std::collections::BTreeSet::new(),
        }
    }
}

/// The SQL accessor, from [`EntityCtx::sql`](crate::EntityCtx::sql). Statements
/// run in the command's transaction and see its writes.
pub struct SqlHandle<'a, G: Entity, B: SqlBounds, I>
where
    G::Facets: HasFacet<Sql<B>, I>,
{
    cell: &'a Arc<FacetCell<G::Facets>>,
    _index: PhantomData<(fn() -> B, I)>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's database. Compiles only when the entity declares [`Sql`];
    /// callers leave `B` and `I` inferred.
    pub fn sql<B: SqlBounds, I>(&self) -> SqlHandle<'_, G, B, I>
    where
        G::Facets: HasFacet<Sql<B>, I>,
    {
        SqlHandle {
            cell: self.facet_cell(),
            _index: PhantomData,
        }
    }
}

impl<G: Entity, B: SqlBounds, I> SqlHandle<'_, G, B, I>
where
    G::Facets: HasFacet<Sql<B>, I>,
{
    /// Run `run` as one statement of the command's transaction, which changes
    /// nothing if it fails, then hold the transaction to its bounds: past
    /// either, it rolls back whole.
    fn with_conn<R>(
        &self,
        run: impl FnOnce(&Connection) -> Result<R, Failure>,
    ) -> Result<R, SqlError> {
        self.cell.with_form::<Sql<B>, I, _>(|form| {
            let db = form
                .0
                .as_ref()
                .ok_or_else(|| SqlError::Statement("database not materialized".into()))?;
            match &*db.txn.lock().expect("sql txn lock") {
                TxnState::Idle => {
                    return Err(SqlError::Statement(
                        "sql statements are only valid inside a command handler \
                         (entity-facets §3.2)"
                            .into(),
                    ));
                }
                TxnState::Failed(err) => return Err(err.clone()),
                TxnState::Lost => {
                    return Err(SqlError::Statement(
                        "the command's transaction failed to roll back".into(),
                    ));
                }
                TxnState::Active | TxnState::Open => {}
            }
            db.ensure_txn()
                .map_err(|e| SqlError::Statement(e.to_string()))?;
            let conn = db.conn.lock().expect("sql conn lock");
            let conn = conn
                .as_ref()
                .ok_or_else(|| SqlError::Statement("connection closed".into()))?;
            let wal_len = db.wal_len();
            conn.execute_batch("SAVEPOINT statement")
                .map_err(stmt_err)?;
            let ran = {
                let _restricted = Restricted::new(&db.restrict);
                run(conn)
            };
            let failed = match ran {
                Ok(out) => match db.over_txn_bound(conn) {
                    Ok(Some(err)) => return Err(db.fail_txn(conn, err)),
                    Ok(None) => {
                        conn.execute_batch("RELEASE statement").map_err(stmt_err)?;
                        return Ok(out);
                    }
                    Err(e) => e,
                },
                Err(Failure::Sqlite(e))
                    if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull) =>
                {
                    let cap = db.max_pages * PAGE_SIZE as u64;
                    return Err(db.fail_txn(conn, SqlError::DatabaseTooLarge { cap }));
                }
                Err(Failure::Sqlite(e)) => stmt_err(e),
                Err(Failure::Facet(e)) => e,
            };
            if conn.is_autocommit() {
                return Err(db.fail_txn(conn, SqlError::RolledBack(failed.to_string())));
            }
            match db.undo_statement(conn, wal_len) {
                Ok(()) => Err(failed),
                Err(e) => {
                    *db.txn.lock().expect("sql txn lock") = TxnState::Lost;
                    Err(SqlError::Statement(format!("{failed}, but {e}")))
                }
            }
        })
    }

    /// Run one statement, returning the number of rows changed.
    pub fn execute(&self, sql: &str, params: &[SqlValue]) -> Result<usize, SqlError> {
        self.with_conn(|conn| Ok(conn.execute(sql, rusqlite::params_from_iter(params.iter()))?))
    }

    /// The one row a query yields; any other count is an error.
    pub fn query_one(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlValue>, SqlError> {
        self.with_conn(|conn| {
            let mut rows = fetch(conn, sql, params)?.rows;
            match (rows.len(), rows.pop()) {
                (1, Some(row)) => Ok(row),
                (n, _) => Err(SqlError::Statement(format!("expected one row, got {n}")).into()),
            }
        })
    }

    /// The rows and their column names. Past [`MAX_QUERY_ROWS`] this is an
    /// error: a clipped result would read as complete.
    pub fn query(&self, sql: &str, params: &[SqlValue]) -> Result<QueryResult, SqlError> {
        self.with_conn(|conn| fetch(conn, sql, params))
    }
}

fn fetch(conn: &Connection, sql: &str, params: &[SqlValue]) -> Result<QueryResult, Failure> {
    let mut stmt = conn.prepare(sql)?;
    let columns: Vec<String> = stmt.column_names().iter().map(|c| c.to_string()).collect();
    let width = columns.len();
    let mut rows = stmt.query(rusqlite::params_from_iter(params.iter()))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        if out.len() == MAX_QUERY_ROWS {
            return Err(SqlError::Statement(format!(
                "query returned more than {} rows; narrow it or paginate",
                out.len()
            ))
            .into());
        }
        let mut values = Vec::with_capacity(width);
        for i in 0..width {
            values.push(SqlValue::from(row.get_ref(i)?));
        }
        out.push(values);
    }
    Ok(QueryResult { columns, rows: out })
}

/// Restricts the authorizer for one statement and lifts it on drop, a panic
/// included, so the facet's own statements always run unrestricted.
struct Restricted<'a>(&'a AtomicBool);

impl<'a> Restricted<'a> {
    fn new(flag: &'a AtomicBool) -> Restricted<'a> {
        flag.store(true, Ordering::Relaxed);
        Restricted(flag)
    }
}

impl Drop for Restricted<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// Fold the WAL into the file and truncate it to nothing.
fn checkpoint_conn(conn: &Connection) -> Result<(), FacetError> {
    let (busy, _logged, _moved): (i64, i64, i64) = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .map_err(sql_facet_err)?;
    if busy != 0 {
        return Err(FacetError("sql: checkpoint was blocked".into()));
    }
    Ok(())
}

fn sql_facet_err(e: rusqlite::Error) -> FacetError {
    FacetError(format!("sql: {e}"))
}

/// What a handler statement's body fails with: SQLite's error, which
/// [`SqlHandle`] sorts into a statement's own failure or the database's bound,
/// or the facet's own.
enum Failure {
    Sqlite(rusqlite::Error),
    Facet(SqlError),
}

impl From<rusqlite::Error> for Failure {
    fn from(e: rusqlite::Error) -> Failure {
        Failure::Sqlite(e)
    }
}

impl From<SqlError> for Failure {
    fn from(e: SqlError) -> Failure {
        Failure::Facet(e)
    }
}

fn stmt_err(e: rusqlite::Error) -> SqlError {
    SqlError::Statement(e.to_string())
}
