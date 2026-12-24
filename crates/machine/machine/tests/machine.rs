//! The machine's lifecycle on one node, in simulation (machine §4, §6, §7).
//! Crashes and partitions are `machine_sweep.rs`'s.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::Actor;
use actor::ActorSystem;
use actor::BoxFuture;
use actor::Ctx;
use actor::EventSink;
use actor::Handler;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;
use entity::facet::MAX_TREE_BYTES;
use machine::AddKey;
use machine::Attach;
use machine::BootSpec;
use machine::Detach;
use machine::EgressPolicy;
use machine::ImageId;
use machine::ImageStatus;
use machine::ListWorkspace;
use machine::Machine;
use machine::MachineError;
use machine::MachineProvider;
use machine::ProviderError;
use machine::Provision;
use machine::ReadGatewayPolicy;
use machine::ReadStatus;
use machine::ReadWorkspaceFile;
use machine::RemoveWorkspacePath;
use machine::RevokeKey;
use machine::RunningMachine;
use machine::SetBaseImage;
use machine::SetEgress;
use machine::WriteWorkspaceFile;
use machine::fake::FakeProvider;
use serde::Deserialize;
use serde::Serialize;

/// Stands in for a gateway member. [`Die`] stops it without a detach.
#[derive(Default)]
struct GatewayStub;

impl Actor for GatewayStub {
    type System = SimSystem;

    fn register(registry: &mut actor::HandlerRegistry<GatewayStub>) {
        registry.accept::<Die>();
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Die;

impl Message for Die {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.GatewayDie");
}

impl Handler<Die> for GatewayStub {
    async fn handle(&mut self, _msg: Die, ctx: &Ctx<GatewayStub>) {
        ctx.stop();
    }
}

/// How a [`Scripted`] machine behaves.
#[derive(Clone, Copy)]
enum Script {
    /// Its first machine's guest dies within the boot that succeeds.
    DiesOnce,
    /// Its first machine's guest dies, and its second boot panics.
    PanicsOnReboot,
    /// Its guest writes a note over the shared directory, and never answers.
    BootFails,
    /// Its guest does not answer.
    Fails,
    /// Its home holds a note and a file over the workspace's bound.
    Oversized,
}

/// A provider whose machines behave as scripted, and how many it started.
struct Scripted(Script, AtomicU64);

impl Scripted {
    fn new(script: Script) -> Arc<Scripted> {
        Arc::new(Scripted(script, AtomicU64::new(0)))
    }
}

/// One machine of a [`Scripted`] provider, the directory it booted over, and
/// whether it is up.
struct ScriptedMachine(Script, PathBuf, bool);

impl MachineProvider for Scripted {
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
        let first = self.1.fetch_add(1, Ordering::Relaxed) == 0;
        if let Script::BootFails = self.0 {
            std::fs::write(spec.workspace.join("note.txt"), b"kept").expect("write");
            return Box::pin(async { Err(ProviderError("no answer".into())) });
        }
        assert!(
            first || !matches!(self.0, Script::PanicsOnReboot),
            "the second boot panics"
        );
        let dies = matches!(self.0, Script::DiesOnce | Script::PanicsOnReboot);
        let alive = !(first && dies);
        let running = Arc::new(ScriptedMachine(self.0, spec.workspace, alive));
        Box::pin(async move { Ok(running as Arc<dyn RunningMachine>) })
    }
}

impl RunningMachine for ScriptedMachine {
    fn alive(&self) -> BoxFuture<'_, bool> {
        Box::pin(async { self.2 })
    }

    fn stop(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn pull_workspace(&self) -> BoxFuture<'_, Result<(), ProviderError>> {
        Box::pin(async move {
            let workspace = &self.1;
            match self.0 {
                Script::DiesOnce | Script::PanicsOnReboot | Script::BootFails => Ok(()),
                Script::Fails => Err(ProviderError("the guest is gone".into())),
                Script::Oversized => {
                    std::fs::write(workspace.join("note.txt"), b"kept")?;
                    // Sparse: the bound counts lengths before it reads a byte.
                    let big = std::fs::File::create(workspace.join("big.bin"))?;
                    big.set_len(MAX_TREE_BYTES + 1)?;
                    Ok(())
                }
            }
        })
    }
}

/// One simulated node hosting machines.
struct Rig {
    /// Holds the facets' directory for the rig's life.
    scratch: tempfile::TempDir,
    sim: Simulation,
    recorder: Recorder,
    system: SimSystem,
    machines: Entities<Machine<SimSystem>>,
}

impl Rig {
    /// Machines whose fake guests write every 10 ms.
    fn new(seed: u64) -> Rig {
        Rig::booting(seed, |system| {
            Arc::new(FakeProvider::new(system, Duration::from_millis(10)))
        })
    }

    /// Machines booted by the provider `provider` makes.
    fn booting(seed: u64, provider: impl FnOnce(SimSystem) -> Arc<dyn MachineProvider>) -> Rig {
        let scratch = tempfile::tempdir().expect("tempdir");
        let sim = Simulation::new(seed);
        let recorder = Recorder::new();
        let sink: Arc<dyn EventSink> = Arc::new(recorder.clone());
        let system = LocalSystem::start(
            sim.clock(),
            sim.entropy(),
            sim.spawner(),
            LocalConfig {
                events: sink,
                ..LocalConfig::default()
            },
        );
        let provider = provider(system.clone());
        let config = EntityConfig {
            idle_after: Duration::from_millis(200),
            snapshot_every: 100,
            ..EntityConfig::default()
        };
        let machines = system
            .entity_node()
            .facets_dir(scratch.path())
            .entities_named(
                machine::MACHINE_TYPE,
                config,
                Arc::new(move || Machine::new(Arc::clone(&provider))),
            );
        Rig {
            scratch,
            sim,
            recorder,
            system,
            machines,
        }
    }

    /// A machine that checkpoints every 100 ms, with one authorized key.
    fn provision(&self) -> Provision {
        Provision {
            owner: "alice".into(),
            base_image: image("base"),
            vcpus: 1,
            memory_mib: 128,
            checkpoint: Duration::from_millis(100),
            lease: Duration::from_millis(100),
            authorized_keys: [("fp1".to_string(), "ssh-ed25519 AAAA...".to_string())].into(),
        }
    }

    /// An attach under the id 1.
    fn attach(&self) -> Attach {
        Attach {
            attachment: 1,
            principal: "alice".into(),
            gateway: self.system.spawn(GatewayStub).id().clone(),
        }
    }

    /// Run the node until it is idle; whether a machine hibernated.
    fn hibernates(&self) -> bool {
        self.sim.run();
        self.hibernated()
    }

    /// Whether a machine has hibernated so far. The alarm index's entities
    /// hibernate too, and do not count.
    fn hibernated(&self) -> bool {
        let deactivated = |e: &actor::Event| match e.as_app() {
            Some(EntityEvent::Deactivated { entity, .. }) => {
                entity.entity_type() == machine::MACHINE_TYPE
            }
            _ => false,
        };
        self.recorder.events().iter().any(deactivated)
    }
}

fn image(contents: &str) -> ImageId {
    ImageId::of(contents.as_bytes()).expect("read")
}

fn read(path: &str) -> ReadWorkspaceFile {
    ReadWorkspaceFile { path: path.into() }
}

fn write(path: &str, bytes: &[u8]) -> WriteWorkspaceFile {
    WriteWorkspaceFile {
        path: path.into(),
        bytes: bytes.to_vec(),
    }
}

#[test]
fn attach_capture_detach_hibernate_reattach_round_trips() {
    let rig = Rig::new(41);
    let (provision, attach) = (rig.provision(), rig.attach());
    let entity = rig.machines.entity("dev-box");
    let system = rig.system.clone();
    let settled = rig.sim.block_on(async move {
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");
        let status = entity.ask(ReadStatus).await.expect("status");
        assert_eq!(status.base_image, image("base"));
        assert!(!status.running, "provisioning boots no machine");
        let empty = status
            .workspace_digest
            .expect("an empty workspace's digest");

        entity.ask(attach).await.expect("ask").expect("attach");
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(status.running, "an attach boots the machine");
        assert_eq!(status.attachments, vec![(1, "alice".into())]);

        // Three checkpoint intervals of guest writes.
        system.sleep(Duration::from_millis(350)).await;
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(
            status.workspace_captures >= 1,
            "the alarm captures mid-session"
        );

        entity.ask(Detach { attachment: 1 }).await.expect("detach");
        system.sleep(Duration::from_millis(50)).await;
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(!status.running, "the final capture stops the machine");
        assert!(status.attachments.is_empty());
        assert_eq!(status.workspace_bytes, 32, "the guest's one file");
        let settled = status
            .workspace_digest
            .expect("the settled workspace's digest");
        assert_ne!(settled, empty);
        settled
    });

    assert!(rig.hibernates(), "a captured, detached machine hibernates");

    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        let status = entity.ask(ReadStatus).await.expect("status");
        assert_eq!(
            status.workspace_digest,
            Some(settled),
            "the workspace is the final capture"
        );
        assert!(!status.running, "a status boots no machine");
    });
}

#[test]
fn workspace_files_survive_boot_capture_and_hibernation() {
    let rig = Rig::new(47);
    let (provision, attach) = (rig.provision(), rig.attach());
    let entity = rig.machines.entity("workspace-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");

        // Without a machine, file commands act on the workspace directly. A
        // repository's history is kept, and a build's output is not.
        let hello = write("notes/hello.txt", b"written while hibernated");
        entity.ask(hello).await.expect("ask").expect("write");
        let head = write(".git/HEAD", b"ref: refs/heads/main");
        entity.ask(head).await.expect("ask").expect("write");
        let built = write("target/debug/app", b"\x7fELF");
        entity.ask(built).await.expect("ask").expect("write");
        let escape = entity.ask(write("../escape", b"x")).await.expect("ask");
        assert!(matches!(escape, Err(MachineError::Workspace(_))));

        // A running machine's guest owns the workspace.
        entity.ask(attach).await.expect("ask").expect("attach");
        let blocked = entity.ask(write("blocked.txt", b"x")).await.expect("ask");
        assert_eq!(blocked, Err(MachineError::Running));
        let blocked = entity.ask(read("notes/hello.txt")).await.expect("ask");
        assert_eq!(blocked, Err(MachineError::Running));

        // The fake guest writes `guest.log`; a checkpoint pulls it.
        system.sleep(Duration::from_millis(350)).await;
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(
            status.workspace_captures >= 1,
            "the alarm captures the workspace"
        );

        entity.ask(Detach { attachment: 1 }).await.expect("detach");
        system.sleep(Duration::from_millis(50)).await;
        let log = entity.ask(read("guest.log")).await.expect("ask");
        assert!(!log.expect("the guest's file was pulled").is_empty());
    });

    assert!(rig.hibernates(), "a captured, detached machine hibernates");

    let entity = rig.machines.entity("workspace-box");
    rig.sim.block_on(async move {
        let root = ListWorkspace {
            path: String::new(),
        };
        let listed = entity.ask(root).await.expect("ask").expect("list");
        let names: Vec<&str> = listed.iter().map(|file| file.name.as_str()).collect();
        assert_eq!(names, [".git", "guest.log", "notes"]);
        let hello = entity.ask(read("notes/hello.txt")).await.expect("ask");
        assert_eq!(hello.expect("read"), b"written while hibernated");
        let head = entity.ask(read(".git/HEAD")).await.expect("ask");
        assert_eq!(head.expect("read"), b"ref: refs/heads/main");

        let log = RemoveWorkspacePath {
            path: "guest.log".into(),
        };
        entity.ask(log).await.expect("ask").expect("remove");
        let gone = entity.ask(read("guest.log")).await.expect("ask");
        assert!(matches!(gone, Err(MachineError::Workspace(_))));
    });
}

#[test]
fn a_failed_final_pull_is_journaled_and_the_machine_stops_and_hibernates() {
    let rig = Rig::booting(61, |_| Scripted::new(Script::Fails));
    let (provision, attach) = (rig.provision(), rig.attach());
    let entity = rig.machines.entity("lost-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");
        let before = write("notes.txt", b"captured before the session");
        entity.ask(before).await.expect("ask").expect("write");
        entity.ask(attach).await.expect("ask").expect("attach");
        entity.ask(Detach { attachment: 1 }).await.expect("detach");
        system.sleep(Duration::from_millis(50)).await;
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(!status.running, "the final capture stops the machine");
        assert_eq!(
            (status.workspace_captures, status.workspace_capture_skips),
            (0, 1)
        );
    });

    assert!(rig.hibernates(), "nothing is left to capture");

    let entity = rig.machines.entity("lost-box");
    rig.sim.block_on(async move {
        let notes = entity.ask(read("notes.txt")).await.expect("ask");
        assert_eq!(notes.expect("read"), b"captured before the session");
    });
}

#[test]
fn a_home_over_the_bound_stays_on_its_node_until_it_fits() {
    let rig = Rig::booting(67, |_| Scripted::new(Script::Oversized));
    let (provision, attach) = (rig.provision(), rig.attach());
    let entity = rig.machines.entity("big-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");
        entity.ask(attach).await.expect("ask").expect("attach");
        entity.ask(Detach { attachment: 1 }).await.expect("detach");
        system.sleep(Duration::from_millis(50)).await;
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(!status.running, "the final capture stops the machine");
        assert_eq!(
            (status.workspace_captures, status.workspace_capture_skips),
            (0, 1)
        );
        assert_eq!(status.workspace_bytes, 0, "nothing over the bound commits");
    });

    // Ten idle periods: the pulled home is in the directory, uncaptured.
    rig.sim.run_for(Duration::from_secs(2));
    assert!(!rig.hibernated(), "an uncaptured home pins the machine");

    let entity = rig.machines.entity("big-box");
    rig.sim.block_on(async move {
        let note = entity.ask(read("note.txt")).await.expect("ask");
        assert_eq!(note.expect("the pulled home is still here"), b"kept");
        let big = RemoveWorkspacePath {
            path: "big.bin".into(),
        };
        entity.ask(big).await.expect("ask").expect("remove");
    });

    assert!(rig.hibernates(), "a home that fits is captured");

    let entity = rig.machines.entity("big-box");
    rig.sim.block_on(async move {
        let note = entity.ask(read("note.txt")).await.expect("ask");
        assert_eq!(note.expect("read"), b"kept");
    });
}

#[test]
fn each_machine_draws_its_own_host_key_and_keeps_it_across_hibernation() {
    let rig = Rig::new(59);
    let provision = rig.provision();
    let (a, b) = (rig.machines.entity("box-a"), rig.machines.entity("box-b"));
    let key_a = rig.sim.block_on(async move {
        let mut keys = Vec::new();
        for entity in [&a, &b] {
            entity
                .ask(provision.clone())
                .await
                .expect("ask")
                .expect("provision");
            let policy = entity
                .ask(ReadGatewayPolicy)
                .await
                .expect("ask")
                .expect("policy");
            assert_eq!(policy.host_key_seed.len(), 32);
            keys.push(policy.host_key_seed);
        }
        assert_ne!(keys[0], keys[1], "two machines never share a host key");
        keys.swap_remove(0)
    });

    assert!(rig.hibernates(), "an unattached machine hibernates");

    let a = rig.machines.entity("box-a");
    rig.sim.block_on(async move {
        let policy = a
            .ask(ReadGatewayPolicy)
            .await
            .expect("ask")
            .expect("policy");
        assert_eq!(
            policy.host_key_seed, key_a,
            "the host key survives hibernation"
        );
    });
}

#[test]
fn gateway_death_folds_detached_and_releases_the_pin() {
    let rig = Rig::new(43);
    let provision = rig.provision();
    let gateway = rig.system.spawn(GatewayStub);
    let entity = rig.machines.entity("watched-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");
        let attach = Attach {
            attachment: 1,
            principal: "alice".into(),
            gateway: gateway.id().clone(),
        };
        entity.ask(attach).await.expect("ask").expect("attach");

        gateway.tell(Die).await.expect("die");
        system.sleep(Duration::from_millis(50)).await;
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(
            status.attachments.is_empty(),
            "the gateway's attachment is detached"
        );
        assert!(!status.running, "the final capture stops the machine");
    });

    assert!(rig.hibernates(), "nothing pins the machine");
}

/// A watch ends with its activation, so the next one watches every holder again,
/// the one that died in between included.
#[test]
fn a_gateway_lost_between_activations_is_detached_by_the_next() {
    let rig = Rig::booting(72, |_| Scripted::new(Script::PanicsOnReboot));
    let provision = rig.provision();
    let gateway = rig.system.spawn(GatewayStub);
    let attach = Attach {
        gateway: gateway.id().clone(),
        ..rig.attach()
    };
    let entity = rig.machines.entity("orphaned-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        let provisioned = entity.ask(provision).await.expect("ask");
        provisioned.expect("provision");
        entity
            .ask(attach.clone())
            .await
            .expect("ask")
            .expect("attach");
        let rebooted = entity.ask(attach).await;
        rebooted.expect_err("the panic ends the activation");

        gateway.tell(Die).await.expect("die");
        let status = entity.ask(ReadStatus).await.expect("status");
        assert_eq!(status.attached, 1, "the attachment was journaled");
        system.sleep(Duration::from_millis(50)).await;
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(status.attachments.is_empty(), "{:?}", status.attachments);
    });

    assert!(rig.hibernates(), "nothing pins the machine");
}

#[test]
fn policy_commands_before_provision_answer_not_provisioned() {
    let rig = Rig::new(44);
    let provision = rig.provision();
    let entity = rig.machines.entity("unprovisioned-box");
    rig.sim.block_on(async move {
        let key = AddKey {
            fingerprint: "fp2".into(),
            key: "ssh-ed25519 BBBB...".into(),
        };
        let revoke = RevokeKey {
            fingerprint: "fp1".into(),
        };
        let egress = SetEgress {
            policy: EgressPolicy::None,
        };
        let refused = Err(MachineError::NotProvisioned);
        assert_eq!(entity.ask(key.clone()).await.expect("ask"), refused);
        assert_eq!(entity.ask(revoke).await.expect("ask"), refused);
        assert_eq!(entity.ask(egress).await.expect("ask"), refused);

        // The refused commands journaled nothing.
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");
        let policy = entity
            .ask(ReadGatewayPolicy)
            .await
            .expect("ask")
            .expect("policy");
        assert_eq!(policy.authorized_keys.keys().collect::<Vec<_>>(), ["fp1"]);
        let status = entity.ask(ReadStatus).await.expect("status");
        assert_eq!(status.egress, EgressPolicy::Open);
        entity.ask(key).await.expect("ask").expect("add key");
    });
}

#[test]
fn an_attach_boots_a_new_machine_over_one_that_died() {
    let provider = Scripted::new(Script::DiesOnce);
    let started = Arc::clone(&provider);
    let rig = Rig::booting(71, |_| provider);
    let (provision, attach) = (rig.provision(), rig.attach());
    let second = Attach {
        attachment: 2,
        ..rig.attach()
    };
    let entity = rig.machines.entity("panicked-box");
    rig.sim.block_on(async move {
        let provisioned = entity.ask(provision).await.expect("ask");
        provisioned.expect("provision");
        entity.ask(attach).await.expect("ask").expect("attach");
        assert_eq!(started.1.load(Ordering::Relaxed), 1);
        entity.ask(second).await.expect("ask").expect("attach");
        assert_eq!(started.1.load(Ordering::Relaxed), 2, "a boot of its own");
    });
}

#[test]
fn a_capture_notices_a_machine_that_died() {
    let rig = Rig::booting(73, |_| Scripted::new(Script::DiesOnce));
    let (provision, attach) = (rig.provision(), rig.attach());
    let entity = rig.machines.entity("panicked-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        let provisioned = entity.ask(provision).await.expect("ask");
        provisioned.expect("provision");
        entity.ask(attach).await.expect("ask").expect("attach");
        system.sleep(Duration::from_millis(150)).await;
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(!status.running, "no machine runs");
        assert_eq!(status.attachments.len(), 1, "the session is still open");
    });
}

#[test]
fn an_attach_asked_twice_is_one_and_its_id_is_its_holders() {
    let rig = Rig::new(79);
    let (provision, attach) = (rig.provision(), rig.attach());
    let mallory = Attach {
        principal: "mallory".into(),
        ..attach.clone()
    };
    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        let provisioned = entity.ask(provision).await.expect("ask");
        provisioned.expect("provision");
        for _ in 0..2 {
            let attached = entity.ask(attach.clone()).await.expect("ask");
            attached.expect("attach");
        }
        let taken = entity.ask(mallory).await.expect("ask");
        assert!(matches!(taken, Err(MachineError::Invalid(_))), "{taken:?}");
        let status = entity.ask(ReadStatus).await.expect("status");
        assert_eq!(status.attachments, [(1, "alice".into())]);
        assert_eq!(status.attached, 1);
    });
}

#[test]
fn an_interval_of_zero_is_refused() {
    let rig = Rig::new(83);
    let good = rig.provision();
    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        let (mut checkpoint, mut lease) = (good.clone(), good);
        checkpoint.checkpoint = Duration::ZERO;
        lease.lease = Duration::ZERO;
        for provision in [checkpoint, lease] {
            let refused = entity.ask(provision).await.expect("ask");
            assert!(matches!(refused, Err(MachineError::Invalid(_))));
        }
        let status = entity.ask(ReadStatus).await.expect("status");
        assert!(!status.provisioned);
    });
}

/// Machine §7: under a shared directory a guest can write before its boot
/// fails, and the machine must not hibernate over what no capture staged.
#[test]
fn what_a_failed_boot_wrote_is_captured() {
    let rig = Rig::booting(89, |_| Scripted::new(Script::BootFails));
    let (provision, attach) = (rig.provision(), rig.attach());
    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        let provisioned = entity.ask(provision).await.expect("ask");
        provisioned.expect("provision");
        let failed = entity.ask(attach).await.expect("ask");
        assert!(matches!(failed, Err(MachineError::Provider(_))));
    });

    assert!(rig.hibernates());

    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        let note = entity.ask(read("note.txt")).await.expect("ask");
        assert_eq!(note.expect("read"), b"kept");
    });
}

/// Machine §7: a refused change that is on disk is not lost in silence.
#[test]
fn a_file_command_over_the_bound_pins_the_machine() {
    let rig = Rig::new(97);
    let provision = rig.provision();
    let entity = rig.machines.entity("dev-box");
    let scratch = rig.scratch.path().to_path_buf();
    rig.sim.block_on(async move {
        let provisioned = entity.ask(provision).await.expect("ask");
        provisioned.expect("provision");
        entity
            .ask(write("a", b"x"))
            .await
            .expect("ask")
            .expect("fits");
        // Sparse, beside it: with this the directory is over the bound.
        let big = std::fs::File::create(find(&scratch, "a").with_file_name("big"));
        big.expect("create").set_len(MAX_TREE_BYTES).expect("grow");
        let over = entity.ask(write("b", b"x")).await.expect("ask");
        assert!(matches!(over, Err(MachineError::Workspace(_))), "{over:?}");
    });
    rig.sim.run_for(Duration::from_secs(2));
    assert!(
        !rig.hibernated(),
        "a file no capture staged pins the machine"
    );
}

/// A guest can leave a named pipe, whose opening waits for its other end.
#[cfg(unix)]
#[test]
fn a_named_pipe_is_refused_not_opened() {
    let rig = Rig::new(101);
    let provision = rig.provision();
    let entity = rig.machines.entity("dev-box");
    let scratch = rig.scratch.path().to_path_buf();
    rig.sim.block_on(async move {
        let provisioned = entity.ask(provision).await.expect("ask");
        provisioned.expect("provision");
        let seed = write("sibling", b"x");
        entity.ask(seed).await.expect("ask").expect("write");
        let pipe = find(&scratch, "sibling").with_file_name("pipe");
        let made = std::process::Command::new("mkfifo").arg(&pipe).status();
        assert!(made.expect("mkfifo").success());
        let refused = entity.ask(read("pipe")).await.expect("ask");
        assert!(matches!(refused, Err(MachineError::Workspace(_))));
        let refused = entity.ask(write("pipe", b"x")).await.expect("ask");
        assert!(matches!(refused, Err(MachineError::Workspace(_))));
    });
}

/// The file `name` somewhere under `dir`.
fn find(dir: &std::path::Path, name: &str) -> PathBuf {
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).expect("list") {
            let path = entry.expect("entry").path();
            match path.is_dir() {
                true => dirs.push(path),
                false if path.ends_with(name) => return path,
                false => {}
            }
        }
    }
    panic!("no {name}");
}

/// A provider whose images are where the test puts them, over fake machines.
struct Imaged {
    fake: FakeProvider<SimSystem>,
    held: Mutex<BTreeSet<ImageId>>,
    /// In the store, and not held.
    stored: Mutex<BTreeSet<ImageId>>,
    asked: AtomicU64,
    booted: Mutex<Vec<ImageId>>,
}

impl MachineProvider for Imaged {
    fn prepare_image(
        &self,
        image: &ImageId,
    ) -> BoxFuture<'static, Result<ImageStatus, ProviderError>> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        let status = if self.held.lock().unwrap().contains(image) {
            Ok(ImageStatus::Held)
        } else if self.stored.lock().unwrap().contains(image) {
            Ok(ImageStatus::Fetching)
        } else {
            Err(ProviderError("no such image".into()))
        };
        Box::pin(async move { status })
    }

    fn start(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn RunningMachine>, ProviderError>> {
        self.booted.lock().unwrap().push(spec.base_image);
        self.fake.start(spec)
    }
}

/// A rig over an [`Imaged`] provider that holds the image "base".
fn imaged(seed: u64) -> (Rig, Arc<Imaged>) {
    let mut made = None;
    let rig = Rig::booting(seed, |system| {
        let provider = Arc::new(Imaged {
            fake: FakeProvider::new(system, Duration::from_millis(10)),
            held: Mutex::new([image("base")].into()),
            stored: Mutex::default(),
            asked: AtomicU64::new(0),
            booted: Mutex::default(),
        });
        made = Some(Arc::clone(&provider));
        provider
    });
    (rig, made.expect("made"))
}

/// Machine §5.1: a fetch keeps the machine from no command, and journals
/// nothing.
#[test]
fn an_attach_during_a_fetch_is_refused_until_the_image_is_held() {
    let (rig, provider) = imaged(61);
    let (mut provision, attach) = (rig.provision(), rig.attach());
    provision.base_image = image("new");
    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        let refused = entity.ask(provision.clone()).await.expect("ask");
        assert!(matches!(refused, Err(MachineError::Provider(e)) if e.contains("no such image")));
        assert!(!entity.ask(ReadStatus).await.expect("status").provisioned);

        provider.stored.lock().unwrap().insert(image("new"));
        let provisioned = entity.ask(provision).await.expect("ask");
        provisioned.expect("an image being fetched will do");
        let refused = entity.ask(attach.clone()).await.expect("ask");
        assert_eq!(refused, Err(MachineError::ImageNotHeld));
        let status = entity.ask(ReadStatus).await.expect("status");
        assert_eq!((status.attached, status.running), (0, false));

        provider.held.lock().unwrap().insert(image("new"));
        entity.ask(attach).await.expect("ask").expect("attach");
        assert_eq!(*provider.booted.lock().unwrap(), [image("new")]);
    });
}

/// Machine §4: a new base image is the next boot's.
#[test]
fn a_machine_boots_its_new_base_image_after_the_running_machine_stops() {
    let (rig, provider) = imaged(67);
    let (provision, attach) = (rig.provision(), rig.attach());
    let entity = rig.machines.entity("dev-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        let set = |contents| SetBaseImage {
            image: image(contents),
        };
        let early = entity.ask(set("base")).await.expect("ask");
        assert_eq!(early, Err(MachineError::NotProvisioned));
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");
        entity
            .ask(attach.clone())
            .await
            .expect("ask")
            .expect("attach");

        let refused = entity.ask(set("missing")).await.expect("ask");
        assert!(matches!(refused, Err(MachineError::Provider(_))));
        provider.held.lock().unwrap().insert(image("new"));
        entity.ask(set("new")).await.expect("ask").expect("set");
        let status = entity.ask(ReadStatus).await.expect("status");
        assert_eq!((status.base_image, status.running), (image("new"), true));
        assert_eq!(*provider.booted.lock().unwrap(), [image("base")]);

        entity.ask(Detach { attachment: 1 }).await.expect("detach");
        system.sleep(Duration::from_millis(50)).await;
        entity.ask(attach).await.expect("ask").expect("attach");
        let booted = [image("base"), image("new")];
        assert_eq!(*provider.booted.lock().unwrap(), booted);
    });
}

/// Machine §7: the image is asked for before the attach that needs it, and
/// the activation does not depend on the answer.
#[test]
fn an_activation_asks_for_the_base_image_and_boots_nothing() {
    let (rig, provider) = imaged(71);
    let provision = rig.provision();
    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");
    });
    assert!(rig.hibernates());

    provider.held.lock().unwrap().clear();
    let asked = provider.asked.load(Ordering::Relaxed);
    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        assert!(entity.ask(ReadStatus).await.expect("status").provisioned);
    });
    rig.sim.run();
    assert_eq!(provider.asked.load(Ordering::Relaxed), asked + 1);
    assert!(provider.booted.lock().unwrap().is_empty());
}
