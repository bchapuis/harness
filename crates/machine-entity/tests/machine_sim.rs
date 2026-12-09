//! The machine's lifecycle on one node, in simulation (machine §4, §6, §7).
//! Crashes and partitions are `machine_swarm.rs`'s.

use std::sync::Arc;
use std::time::Duration;

use actor_core::Actor;
use actor_core::ActorSystem;
use actor_core::Ctx;
use actor_core::EventSink;
use actor_core::Handler;
use actor_core::LocalSystemBuilder;
use actor_core::Manifest;
use actor_core::Message;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;
use machine_entity::AddKey;
use machine_entity::Attach;
use machine_entity::Detach;
use machine_entity::DoorPolicy;
use machine_entity::EgressPolicy;
use machine_entity::Machine;
use machine_entity::MachineError;
use machine_entity::MachineRuntimeProvider;
use machine_entity::Provision;
use machine_entity::RevokeKey;
use machine_entity::SetEgress;
use machine_entity::Status;
use machine_entity::WsList;
use machine_entity::WsRead;
use machine_entity::WsRemove;
use machine_entity::WsWrite;
use machine_entity::fake::FakeRuntimeProvider;
use serde::Deserialize;
use serde::Serialize;

/// Stands in for a front-door member. [`Die`] stops it without a detach.
#[derive(Default)]
struct DoorStub;

impl Actor for DoorStub {
    type System = SimSystem;

    fn register(registry: &mut actor_core::HandlerRegistry<DoorStub>) {
        registry.accept::<Die>();
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Die;

impl Message for Die {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.DoorDie");
}

impl Handler<Die> for DoorStub {
    async fn handle(&mut self, _msg: Die, ctx: &Ctx<DoorStub>) {
        ctx.stop();
    }
}

/// Three disk blocks, the last one partial.
const IMAGE_LEN: u64 = 5 << 19;

/// One simulated node hosting machines whose fake guests write every 10 ms.
struct Rig {
    scratch: tempfile::TempDir,
    sim: Simulation,
    recorder: Recorder,
    system: SimSystem,
    machines: Entities<Machine<SimSystem>>,
}

impl Rig {
    fn new(seed: u64) -> Rig {
        let scratch = tempfile::tempdir().expect("tempdir");
        let image: Vec<u8> = (0..IMAGE_LEN).map(|i| (i / 13 % 241) as u8).collect();
        std::fs::write(scratch.path().join("base.img"), image).expect("base image");
        let sim = Simulation::new(seed);
        let recorder = Recorder::new();
        let sink: Arc<dyn EventSink> = Arc::new(recorder.clone());
        let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner())
            .events(sink)
            .build();
        let tick = Duration::from_millis(10);
        let provider: Arc<dyn MachineRuntimeProvider> =
            Arc::new(FakeRuntimeProvider::new(system.clone(), tick));
        let config = EntityConfig {
            idle_after: Duration::from_millis(200),
            snapshot_every: 100,
            ..EntityConfig::default()
        };
        let machines = system
            .entity_node()
            .facets_dir(scratch.path())
            .entities_named(
                machine_entity::MACHINE_TYPE,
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
        let base = self.scratch.path().join("base.img");
        Provision {
            owner: "alice".into(),
            base_image: base.to_string_lossy().into_owned(),
            vcpus: 1,
            mem_mib: 128,
            checkpoint: Duration::from_millis(100),
            lease: Duration::from_millis(100),
            authorized_keys: [("fp1".to_string(), "ssh-ed25519 AAAA...".to_string())].into(),
        }
    }

    fn attach(&self) -> Attach {
        Attach {
            principal: "alice".into(),
            front_door: self.system.spawn(DoorStub).id().clone(),
        }
    }

    /// Run the node until it is idle; whether a machine hibernated.
    fn hibernates(&self) -> bool {
        self.sim.run();
        let deactivated =
            |e: &actor_core::Event| matches!(e.as_app(), Some(EntityEvent::Deactivated { .. }));
        self.recorder.events().iter().any(deactivated)
    }
}

fn read(path: &str) -> WsRead {
    WsRead { path: path.into() }
}

fn write(path: &str, bytes: &[u8]) -> WsWrite {
    WsWrite {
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
        let status = entity.ask(Status).await.expect("status");
        assert_eq!((status.image_bytes, status.running), (IMAGE_LEN, false));

        let id = entity.ask(attach).await.expect("ask").expect("attach");
        let status = entity.ask(Status).await.expect("status");
        assert!(status.running, "an attach boots the guest");
        assert_eq!(status.attachments, vec![(id, "alice".into())]);

        // Three checkpoint intervals of guest writes.
        system.sleep(Duration::from_millis(350)).await;
        let status = entity.ask(Status).await.expect("status");
        assert!(status.captures >= 1, "the alarm captures mid-session");

        entity.ask(Detach { attachment: id }).await.expect("detach");
        system.sleep(Duration::from_millis(50)).await;
        let status = entity.ask(Status).await.expect("status");
        assert!(!status.running, "the final capture stops the guest");
        assert!(status.attachments.is_empty());
        status.image_digest.expect("the settled image's digest")
    });

    assert!(rig.hibernates(), "a captured, detached machine hibernates");

    let entity = rig.machines.entity("dev-box");
    rig.sim.block_on(async move {
        let status = entity.ask(Status).await.expect("status");
        assert_eq!(
            status.image_digest,
            Some(settled),
            "the image is the final capture"
        );
        assert!(!status.running, "a status boots no guest");
    });
}

#[test]
fn workspace_files_survive_boot_capture_and_hibernation() {
    let rig = Rig::new(47);
    let (provision, attach) = (rig.provision(), rig.attach());
    let entity = rig.machines.entity("ws-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");

        // Without a guest, file commands act on the workspace directly.
        let hello = write("notes/hello.txt", b"written while hibernated");
        entity.ask(hello).await.expect("ask").expect("write");
        let escape = entity.ask(write("../escape", b"x")).await.expect("ask");
        assert!(matches!(escape, Err(MachineError::Ws(_))));

        // A running guest owns the workspace.
        let id = entity.ask(attach).await.expect("ask").expect("attach");
        let blocked = entity.ask(write("blocked.txt", b"x")).await.expect("ask");
        assert_eq!(blocked, Err(MachineError::Running));
        let blocked = entity.ask(read("notes/hello.txt")).await.expect("ask");
        assert_eq!(blocked, Err(MachineError::Running));

        // The fake guest writes `guest.log`; a checkpoint pulls it.
        system.sleep(Duration::from_millis(350)).await;
        let status = entity.ask(Status).await.expect("status");
        assert!(status.ws_captures >= 1, "the alarm captures the workspace");

        entity.ask(Detach { attachment: id }).await.expect("detach");
        system.sleep(Duration::from_millis(50)).await;
        let log = entity.ask(read("guest.log")).await.expect("ask");
        assert!(!log.expect("the guest's file was pulled").is_empty());
    });

    assert!(rig.hibernates(), "a captured, detached machine hibernates");

    let entity = rig.machines.entity("ws-box");
    rig.sim.block_on(async move {
        let root = WsList {
            path: String::new(),
        };
        let listed = entity.ask(root).await.expect("ask").expect("list");
        let names: Vec<&str> = listed.iter().map(|file| file.name.as_str()).collect();
        assert_eq!(names, ["guest.log", "notes"]);
        let hello = entity.ask(read("notes/hello.txt")).await.expect("ask");
        assert_eq!(hello.expect("read"), b"written while hibernated");

        let log = WsRemove {
            path: "guest.log".into(),
        };
        entity.ask(log).await.expect("ask").expect("remove");
        let gone = entity.ask(read("guest.log")).await.expect("ask");
        assert!(matches!(gone, Err(MachineError::Ws(_))));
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
            let policy = entity.ask(DoorPolicy).await.expect("ask").expect("policy");
            assert_eq!(policy.host_key.len(), 32);
            keys.push(policy.host_key);
        }
        assert_ne!(keys[0], keys[1], "two machines never share a host key");
        keys.swap_remove(0)
    });

    assert!(rig.hibernates(), "an unattached machine hibernates");

    let a = rig.machines.entity("box-a");
    rig.sim.block_on(async move {
        let policy = a.ask(DoorPolicy).await.expect("ask").expect("policy");
        assert_eq!(policy.host_key, key_a, "the host key survives hibernation");
    });
}

#[test]
fn front_door_death_folds_detached_and_releases_the_pin() {
    let rig = Rig::new(43);
    let provision = rig.provision();
    let door = rig.system.spawn(DoorStub);
    let entity = rig.machines.entity("watched-box");
    let system = rig.system.clone();
    rig.sim.block_on(async move {
        entity
            .ask(provision)
            .await
            .expect("ask")
            .expect("provision");
        let attach = Attach {
            principal: "alice".into(),
            front_door: door.id().clone(),
        };
        entity.ask(attach).await.expect("ask").expect("attach");

        door.tell(Die).await.expect("die");
        system.sleep(Duration::from_millis(50)).await;
        let status = entity.ask(Status).await.expect("status");
        assert!(
            status.attachments.is_empty(),
            "the door's attachment is detached"
        );
        assert!(!status.running, "the final capture stops the guest");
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
        let policy = entity.ask(DoorPolicy).await.expect("ask").expect("policy");
        assert_eq!(policy.authorized_keys.keys().collect::<Vec<_>>(), ["fp1"]);
        let status = entity.ask(Status).await.expect("status");
        assert_eq!(status.egress, EgressPolicy::Open);
        entity.ask(key).await.expect("ask").expect("add key");
    });
}
