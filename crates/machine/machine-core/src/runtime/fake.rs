//! The simulation's runtime: a machine that is a task writing the image and its
//! workspace on the system's clock, from a stream seeded by the machine's
//! name. One simulation seed so reproduces a whole run, guest writes included.

use std::collections::BTreeMap;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_core::BoxFuture;
use entity::EntitySystem;
use entity::facet::BlobId;

use super::BootSpec;
use super::MachineRuntime;
use super::MachineRuntimeProvider;
use super::RuntimeError;

pub struct FakeRuntimeProvider<S: EntitySystem> {
    system: S,
    tick: Duration,
}

impl<S: EntitySystem> FakeRuntimeProvider<S> {
    /// A guest writes once per `tick` of `system`'s clock.
    pub fn new(system: S, tick: Duration) -> FakeRuntimeProvider<S> {
        FakeRuntimeProvider { system, tick }
    }
}

impl<S: EntitySystem> MachineRuntimeProvider for FakeRuntimeProvider<S> {
    fn boot(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn MachineRuntime>, RuntimeError>> {
        let runtime = Arc::new(FakeRuntime {
            image: spec.image,
            paused: AtomicBool::new(false),
            killed: AtomicBool::new(false),
            ws: Mutex::new(BTreeMap::new()),
        });
        let name = BlobId::of(spec.machine.to_string().as_bytes());
        let mut n = u64::from_le_bytes(name.as_bytes()[..8].try_into().expect("eight bytes"));
        // The task dies with the runtime: it holds no strong reference.
        let guest = Arc::downgrade(&runtime);
        let (clock, tick) = (self.system.clone(), self.tick);
        self.system.launch(Box::pin(async move {
            loop {
                clock.sleep(tick).await;
                let Some(guest) = guest.upgrade() else { break };
                if guest.killed.load(Ordering::Relaxed) {
                    break;
                }
                // No await between this check and the writes, so a resolved
                // pause is quiescent.
                if !guest.paused.load(Ordering::Relaxed) {
                    n = n.wrapping_mul(6364136223846793005).wrapping_add(1);
                    guest.write(n);
                }
            }
        }));
        Box::pin(async move { Ok(runtime as Arc<dyn MachineRuntime>) })
    }
}

struct FakeRuntime {
    image: PathBuf,
    paused: AtomicBool,
    killed: AtomicBool,
    /// The guest's `/workspace`: bytes by relative path.
    ws: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl FakeRuntime {
    /// One guest write: 64 bytes into the image at an offset from `n`, and a
    /// 32-byte `guest.log` in the workspace.
    fn write(&self, n: u64) {
        let log = (0..32u8).map(|i| (n as u8).wrapping_mul(31).wrapping_add(i));
        self.lock_ws()
            .insert("guest.log".to_string(), log.collect());
        let len = std::fs::metadata(&self.image).map_or(0, |meta| meta.len());
        let Ok(mut image) = std::fs::OpenOptions::new().write(true).open(&self.image) else {
            return;
        };
        let block: Vec<u8> = (0..64u8).map(|i| (n as u8).wrapping_add(i)).collect();
        if len > 64 && image.seek(SeekFrom::Start(n % (len - 64))).is_ok() {
            let _ = image.write_all(&block);
        }
    }

    fn lock_ws(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Vec<u8>>> {
        self.ws.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Every regular file under `root`, by relative path.
fn read_tree(root: &Path) -> std::io::Result<BTreeMap<String, Vec<u8>>> {
    let mut files = BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir)? {
            let (kind, path) = entry.and_then(|entry| Ok((entry.file_type()?, entry.path())))?;
            if kind.is_dir() {
                dirs.push(path);
            } else if kind.is_file() {
                let relative = path.strip_prefix(root).expect("under root");
                files.insert(
                    relative.to_string_lossy().into_owned(),
                    std::fs::read(&path)?,
                );
            }
        }
    }
    Ok(files)
}

impl MachineRuntime for FakeRuntime {
    fn pause(&self) -> BoxFuture<'_, Result<(), RuntimeError>> {
        self.paused.store(true, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }

    fn resume(&self) -> BoxFuture<'_, Result<(), RuntimeError>> {
        self.paused.store(false, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }

    fn kill(&self) -> BoxFuture<'_, ()> {
        self.killed.store(true, Ordering::Relaxed);
        Box::pin(async {})
    }

    fn push_ws(&self, ws: PathBuf) -> BoxFuture<'_, Result<(), RuntimeError>> {
        Box::pin(async move {
            *self.lock_ws() = read_tree(&ws)?;
            Ok(())
        })
    }

    fn pull_ws(&self, ws: PathBuf) -> BoxFuture<'_, Result<(), RuntimeError>> {
        Box::pin(async move {
            for entry in std::fs::read_dir(&ws)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    std::fs::remove_dir_all(entry.path())?;
                } else {
                    std::fs::remove_file(entry.path())?;
                }
            }
            for (relative, bytes) in self.lock_ws().iter() {
                let path = ws.join(relative);
                std::fs::create_dir_all(path.parent().expect("under ws"))?;
                std::fs::write(&path, bytes)?;
            }
            Ok(())
        })
    }
}
