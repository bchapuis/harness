//! The SQL facet (facets §5.3): a private SQLite database per entity.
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
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use rusqlite::Connection;
use serde::Deserialize;
use serde::Serialize;

use crate::blobs::BlobId;
use crate::entity::Entity;
use crate::entity::EntityCtx;
use crate::facet::Facet;
use crate::facet::FacetCell;
use crate::facet::FacetEnv;
use crate::facet::FacetError;
use crate::facet::HasFacet;
use crate::facet::decode_payload;
use crate::facet::encode_payload;
use crate::facet::sealed::Sealed;
use crate::facet_blobs::RootSet;
use crate::facet_blobs::get_concat;
use crate::facet_blobs::io_facet_err;
use crate::facet_blobs::put_chunked;

const PAGE_SIZE: u32 = 4096;
const WAL_HEADER: u64 = 32;
const FRAME_HEADER: u64 = 24;
const CHUNK_BYTES: usize = (PAGE_SIZE as usize) * 64;

/// The most rows one query returns. Statements run on the shard leader, so an
/// unbounded result is a local-resource hazard.
pub const MAX_QUERY_ROWS: usize = 10_000;

/// The SQL facet. Reach it through [`EntityCtx::sql`](crate::EntityCtx::sql).
pub struct Sql;

impl Sealed for Sql {}

/// A statement failed; the handler maps it into its reply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlError(pub String);

impl std::fmt::Display for SqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sql error: {}", self.0)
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
/// its first statement began the transaction.
#[derive(Clone, Copy, PartialEq)]
enum TxnState {
    Idle,
    Active,
    Open,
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
}

impl SqlDb {
    fn sibling(&self, suffix: &str) -> PathBuf {
        let mut os = self.path.clone().into_os_string();
        os.push(suffix);
        PathBuf::from(os)
    }

    /// Open the connection: WAL, as the capture substrate; no fsync, as the file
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
        // A denylist, so it fails open on a new action; extension loading is off
        // at the C API, so nothing it misses can leave the database.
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
                    | AuthAction::Savepoint { .. } => Authorization::Deny,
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
    fn rollback_if_open(&self) {
        let mut txn = self.txn.lock().expect("sql txn lock");
        if *txn == TxnState::Open {
            if let Some(conn) = self.conn.lock().expect("sql conn lock").as_ref() {
                let _ = conn.execute_batch("ROLLBACK");
            }
            *txn = TxnState::Idle;
        }
    }

    /// The WAL frames appended since the last capture.
    fn capture(&self) -> Result<Option<SqlDelta>, FacetError> {
        let wal = self.sibling("-wal");
        let len = fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);
        let mut tail = self.tail.lock().expect("sql tail lock");
        if len < *tail {
            // A checkpoint truncated the WAL.
            *tail = 0;
        }
        let start = (*tail).max(WAL_HEADER);
        if len <= start {
            return Ok(None);
        }
        let mut file = fs::File::open(&wal).map_err(io_facet_err("sql"))?;
        let mut header = [0u8; WAL_HEADER as usize];
        file.read_exact(&mut header).map_err(io_facet_err("sql"))?;
        let page_size = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        if page_size != PAGE_SIZE {
            return Err(FacetError(format!(
                "sql: wal page size {page_size}, facet fixes {PAGE_SIZE}"
            )));
        }
        let frame_len = FRAME_HEADER + page_size as u64;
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
            frames.push((pgno, frame[FRAME_HEADER as usize..].to_vec()));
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
            let (busy, _logged, _moved): (i64, i64, i64) = conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .map_err(sql_facet_err)?;
            if busy != 0 {
                return Err(FacetError("sql: checkpoint was blocked".into()));
            }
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

impl Facet for Sql {
    const TAG: u8 = 3;
    const PHYSICAL: bool = true;

    type Form = SqlForm;
    type Stage = SqlStage;

    fn begin(form: &mut SqlForm, _stage: &mut SqlStage) -> Result<(), FacetError> {
        let db = form.db()?;
        db.rollback_if_open();
        *db.txn.lock().expect("sql txn lock") = TxnState::Active;
        Ok(())
    }

    fn seal(form: &mut SqlForm, stage: &mut SqlStage) -> Result<(), FacetError> {
        let db = form.db()?;
        let opened = std::mem::replace(&mut *db.txn.lock().expect("sql txn lock"), TxnState::Idle)
            == TxnState::Open;
        if opened {
            {
                let conn = db.conn.lock().expect("sql conn lock");
                let conn = conn
                    .as_ref()
                    .ok_or_else(|| FacetError("sql: connection closed mid-command".into()))?;
                conn.execute_batch("COMMIT").map_err(sql_facet_err)?;
            }
            if let Some(delta) = db.capture()? {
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
        let chunks = put_chunked(env.blobs(), parts, "sql checkpoint").await?;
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
            let mut image = get_concat(env.blobs(), &manifest.chunks, "sql checkpoint").await?;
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
pub struct SqlHandle<'a, G: Entity, I>
where
    G::Facets: HasFacet<Sql, I>,
{
    cell: &'a Arc<FacetCell<G::Facets>>,
    _index: std::marker::PhantomData<I>,
}

impl<G: Entity> EntityCtx<G> {
    /// The entity's database. Compiles only when the entity declares [`Sql`].
    pub fn sql<I>(&self) -> SqlHandle<'_, G, I>
    where
        G::Facets: HasFacet<Sql, I>,
    {
        SqlHandle {
            cell: self.facet_cell(),
            _index: std::marker::PhantomData,
        }
    }
}

impl<G: Entity, I> SqlHandle<'_, G, I>
where
    G::Facets: HasFacet<Sql, I>,
{
    fn with_conn<R>(
        &self,
        run: impl FnOnce(&Connection) -> Result<R, SqlError>,
    ) -> Result<R, SqlError> {
        self.cell.with_form::<Sql, I, _>(|form| {
            let db = form
                .0
                .as_ref()
                .ok_or_else(|| SqlError("database not materialized".into()))?;
            if *db.txn.lock().expect("sql txn lock") == TxnState::Idle {
                return Err(SqlError(
                    "sql statements are only valid inside a command handler (spec facets §5.3)"
                        .into(),
                ));
            }
            db.ensure_txn().map_err(|e| SqlError(e.to_string()))?;
            let conn = db.conn.lock().expect("sql conn lock");
            let conn = conn
                .as_ref()
                .ok_or_else(|| SqlError("connection closed".into()))?;
            let _restricted = Restricted::new(&db.restrict);
            run(conn)
        })
    }

    /// Run one statement, returning the number of rows changed.
    pub fn execute(&self, sql: &str, params: &[SqlValue]) -> Result<usize, SqlError> {
        self.with_conn(|conn| {
            conn.execute(sql, rusqlite::params_from_iter(params.iter()))
                .map_err(|e| SqlError(e.to_string()))
        })
    }

    pub fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, SqlError> {
        Ok(self.select(sql, params)?.rows)
    }

    pub fn query_one(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlValue>, SqlError> {
        let mut rows = self.query(sql, params)?;
        match (rows.len(), rows.pop()) {
            (1, Some(row)) => Ok(row),
            (n, _) => Err(SqlError(format!("expected one row, got {n}"))),
        }
    }

    /// The rows and their column names. Past [`MAX_QUERY_ROWS`] this is an
    /// error: a clipped result would read as complete.
    pub fn select(&self, sql: &str, params: &[SqlValue]) -> Result<QueryResult, SqlError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(sql).map_err(|e| SqlError(e.to_string()))?;
            let columns: Vec<String> = stmt.column_names().iter().map(|c| c.to_string()).collect();
            let width = columns.len();
            let mut rows = stmt
                .query(rusqlite::params_from_iter(params.iter()))
                .map_err(|e| SqlError(e.to_string()))?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|e| SqlError(e.to_string()))? {
                if out.len() == MAX_QUERY_ROWS {
                    return Err(SqlError(format!(
                        "query returned more than {} rows; narrow it or paginate",
                        out.len()
                    )));
                }
                let mut values = Vec::with_capacity(width);
                for i in 0..width {
                    let value = row.get_ref(i).map_err(|e| SqlError(e.to_string()))?;
                    values.push(SqlValue::from(value));
                }
                out.push(values);
            }
            Ok(QueryResult { columns, rows: out })
        })
    }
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

fn sql_facet_err(e: rusqlite::Error) -> FacetError {
    FacetError(format!("sql: {e}"))
}
