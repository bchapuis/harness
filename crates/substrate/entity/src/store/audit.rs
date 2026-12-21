//! What a data directory holds, and what in it nothing points to.
//!
//! A store's manifest names every segment and blob area it owns, so a walk of
//! the directory sorts each file into held or orphan without reading a record.
//! Nothing here deletes: an [`Orphan`] is a finding, for a test to assert on
//! and an operator to judge.

use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use actor_serialization::Codec;

use crate::store::file::FileEntityStore;

/// Why a path is an orphan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrphanKind {
    /// A segment or a blob area under an id the manifest never assigned.
    Unlisted,
    /// What an unfinished write left: an atomic replace's `.tmp` file, or a
    /// name in a blob area that is no blob id.
    Scratch,
    /// A name the layout does not have.
    Unknown,
}

/// A file or directory nothing in its store points to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Orphan {
    pub path: PathBuf,
    /// Its size, a directory's being everything under it.
    pub bytes: u64,
    pub kind: OrphanKind,
}

/// One store directory, sorted (entity-storage §5.1).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreAudit {
    /// Entities with a segment.
    pub entities: u64,
    /// Ids the manifest carries that name no files, a few bytes each: those of
    /// removed entities until its next compaction, and any given to an entity
    /// that wrote nothing.
    pub retired: u64,
    pub segment_bytes: u64,
    pub blobs: u64,
    pub blob_bytes: u64,
    /// The manifest, the stamp, the lock, the fences, and the seals.
    pub overhead_bytes: u64,
    pub orphans: Vec<Orphan>,
}

/// A node's entity data, sorted: every store under `entities/` and the
/// physical facets' caches under `facets/`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DataAudit {
    /// Each store, by its directory.
    pub stores: Vec<(PathBuf, StoreAudit)>,
    /// Files under `facets/`. A stopped node needs none of them: an
    /// activation rebuilds its facets from the journal (entity-facets §4.2).
    pub cache_files: u64,
    pub cache_bytes: u64,
    /// What sits under `entities/` and is not a store.
    pub orphans: Vec<Orphan>,
}

impl DataAudit {
    /// Every orphan, the stores' included.
    pub fn orphans(&self) -> impl Iterator<Item = &Orphan> {
        let stores = self.stores.iter().flat_map(|(_, store)| &store.orphans);
        self.orphans.iter().chain(stores)
    }
}

/// Sort the entity data under `data`, the directory
/// [`EntityNode::durable`](crate::EntityNode::durable) keeps.
///
/// Each store is opened as a node opens it, so this takes its lock and fails
/// on the directory of a running node. A directory without a store stamp is
/// reported, never opened: opening would create a store there.
pub fn audit_data(data: &Path, codec: Codec) -> io::Result<DataAudit> {
    let mut audit = DataAudit::default();
    for entity_type in entries(&data.join("entities"))? {
        if !entity_type.is_dir() {
            audit.orphans.push(orphan(entity_type, OrphanKind::Unknown));
            continue;
        }
        for node in entries(&entity_type)? {
            if !node.join(FileEntityStore::STAMP_FILE).is_file() {
                audit.orphans.push(orphan(node, OrphanKind::Unknown));
                continue;
            }
            let store = FileEntityStore::open(&node, codec)?.audit()?;
            audit.stores.push((node, store));
        }
    }
    (audit.cache_bytes, audit.cache_files) = size(&data.join("facets"));
    Ok(audit)
}

/// The paths in `dir`, sorted; none if it is absent.
pub(crate) fn entries(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let read = match fs::read_dir(dir) {
        Ok(read) => read,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    let mut paths = read
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<Vec<_>>>()?;
    paths.sort();
    Ok(paths)
}

pub(crate) fn orphan(path: PathBuf, kind: OrphanKind) -> Orphan {
    let (bytes, _) = size(&path);
    Orphan { path, bytes, kind }
}

/// The bytes and the files at or under `path`. Unreadable parts count as
/// nothing: this measures, and a failing disk is the store's to report.
pub(crate) fn size(path: &Path) -> (u64, u64) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return (0, 0);
    };
    if !meta.is_dir() {
        return (meta.len(), 1);
    }
    let children = entries(path).unwrap_or_default();
    children
        .iter()
        .map(|child| size(child))
        .fold((0, 0), |(bytes, files), (b, f)| (bytes + b, files + f))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::BlobId;
    use crate::entity::EntityId;
    use crate::journal::Seq;
    use crate::journal::Stamp;
    use crate::journal::Term;
    use crate::shard::ShardId;
    use crate::store::EntityStore;
    use crate::store::WriteKind;

    const CODEC: Codec = Codec::Json;

    #[test]
    fn a_data_directory_is_sorted_into_stores_caches_and_orphans() {
        let data = tempfile::tempdir().unwrap();
        let store_dir = data.path().join("entities/test.Entity/node-1");
        {
            let store = FileEntityStore::open(&store_dir, CODEC).unwrap();
            let shard = ShardId {
                entity_type: "test.Entity",
                index: 0,
            };
            let entity = EntityId::new("test.Entity", "a");
            let _ = store.append_records(
                shard,
                &entity,
                Seq::ZERO,
                Stamp::new(Term::new(1), 1),
                vec![b"e1".to_vec()],
                WriteKind::Append,
            );
            let _ = store.put_blob(shard, &entity, BlobId::of(b"b"), b"b".to_vec());
        }
        // A directory that is no store, a stray file, and a facet's leftovers.
        let empty = data.path().join("entities/test.Entity/node-2");
        fs::create_dir_all(&empty).unwrap();
        let stray = data.path().join("entities/notes.txt");
        fs::write(&stray, b"four").unwrap();
        let cache = data.path().join("facets/node-1/a.workspace");
        fs::create_dir_all(&cache).unwrap();
        fs::write(cache.join("out.txt"), b"12345").unwrap();

        let audit = audit_data(data.path(), CODEC).unwrap();

        let [(dir, store)] = audit.stores.as_slice() else {
            panic!("one store, got {:?}", audit.stores);
        };
        assert_eq!(dir, &store_dir);
        assert_eq!((store.entities, store.blobs, store.blob_bytes), (1, 1, 1));
        assert!(store.orphans.is_empty(), "{:?}", store.orphans);
        assert_eq!((audit.cache_files, audit.cache_bytes), (1, 5));
        let found: Vec<_> = audit.orphans().map(|o| (o.path.clone(), o.kind)).collect();
        assert_eq!(
            found,
            [(stray, OrphanKind::Unknown), (empty, OrphanKind::Unknown)]
        );
        // The directory that was no store is still none: nothing was created.
        assert!(
            entries(&data.path().join("entities/test.Entity/node-2"))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn an_absent_data_directory_holds_nothing() {
        let data = tempfile::tempdir().unwrap();
        let audit = audit_data(&data.path().join("never-made"), CODEC).unwrap();
        assert_eq!(audit, DataAudit::default());
    }
}
