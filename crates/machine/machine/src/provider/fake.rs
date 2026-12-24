//! The simulation's provider: a machine that is a task writing its workspace on
//! the system's clock, from a stream seeded by the machine's name. One
//! simulation seed so reproduces a whole run, guest writes included.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::BoxFuture;
use entity::EntitySystem;
use entity::facet::BlobId;

use super::BootSpec;
use super::ImageStatus;
use super::MachineProvider;
use super::ProviderError;
use super::RunningMachine;
use crate::ImageId;

pub struct FakeProvider<S: EntitySystem> {
    system: S,
    tick: Duration,
}

impl<S: EntitySystem> FakeProvider<S> {
    /// A guest writes once per `tick` of `system`'s clock.
    pub fn new(system: S, tick: Duration) -> FakeProvider<S> {
        FakeProvider { system, tick }
    }
}

impl<S: EntitySystem> MachineProvider for FakeProvider<S> {
    /// Any image boots: the fake reads none.
    fn prepare_image(
        &self,
        _image: &ImageId,
    ) -> BoxFuture<'static, Result<ImageStatus, ProviderError>> {
        Box::pin(async { Ok(ImageStatus::Held) })
    }

    fn start(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn RunningMachine>, ProviderError>> {
        // The guest takes a copy of the directory, as a microVM does.
        let copied = read_tree(&spec.workspace);
        let running = Arc::new(FakeMachine {
            stopped: AtomicBool::new(false),
            dir: spec.workspace,
            workspace: Mutex::new(copied.as_ref().cloned().unwrap_or_default()),
        });
        if let Err(e) = copied {
            let failed = ProviderError(format!("workspace push: {e}"));
            return Box::pin(async move { Err(failed) });
        }
        let name = BlobId::of(spec.machine.to_string().as_bytes());
        let mut n = u64::from_le_bytes(name.as_bytes()[..8].try_into().expect("eight bytes"));
        // The task dies with the running machine: it holds no strong reference.
        let guest = Arc::downgrade(&running);
        let (clock, tick) = (self.system.clone(), self.tick);
        self.system.launch(Box::pin(async move {
            loop {
                clock.sleep(tick).await;
                let Some(guest) = guest.upgrade() else { break };
                if guest.stopped.load(Ordering::Relaxed) {
                    break;
                }
                n = n.wrapping_mul(6364136223846793005).wrapping_add(1);
                guest.write(n);
            }
        }));
        Box::pin(async move { Ok(running as Arc<dyn RunningMachine>) })
    }
}

struct FakeMachine {
    stopped: AtomicBool,
    /// The directory the machine booted over.
    dir: PathBuf,
    /// The guest's `/workspace`: bytes by relative path.
    workspace: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl FakeMachine {
    /// One guest write: a 32-byte `guest.log` in the workspace.
    fn write(&self, n: u64) {
        let log = (0..32u8).map(|i| (n as u8).wrapping_mul(31).wrapping_add(i));
        self.lock_workspace()
            .insert("guest.log".to_string(), log.collect());
    }

    fn lock_workspace(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Vec<u8>>> {
        self.workspace.lock().unwrap_or_else(|e| e.into_inner())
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

impl RunningMachine for FakeMachine {
    fn alive(&self) -> BoxFuture<'_, bool> {
        Box::pin(async { !self.stopped.load(Ordering::Relaxed) })
    }

    fn stop(&self) -> BoxFuture<'_, ()> {
        self.stopped.store(true, Ordering::Relaxed);
        Box::pin(async {})
    }

    fn pull_workspace(&self) -> BoxFuture<'_, Result<(), ProviderError>> {
        Box::pin(async move {
            let workspace = &self.dir;
            for entry in std::fs::read_dir(workspace)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    std::fs::remove_dir_all(entry.path())?;
                } else {
                    std::fs::remove_file(entry.path())?;
                }
            }
            for (relative, bytes) in self.lock_workspace().iter() {
                let path = workspace.join(relative);
                std::fs::create_dir_all(path.parent().expect("under workspace"))?;
                std::fs::write(&path, bytes)?;
            }
            Ok(())
        })
    }
}
