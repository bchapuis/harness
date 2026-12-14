//! Deleting an agent (agent §4.5): what it ends, what it refuses from
//! then on, what its storage gives back, and how it reaches the agent's
//! children.

mod support;

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor_simulation::Simulation;
use agent::AgentId;
use agent::AgentSystem;
use agent::AgentSystemConfig;
use agent::ArchiveError;
use agent::EntityConfig;
use agent::EntityId;
use agent::KindId;
use agent::MAX_RECORDS_PAGE;
use agent::PromptError;
use agent::RunError;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Seq;
use agent::SubmitError;
use agent::Tier;
use agent::ToolError;
use agent::TurnId;
use entity::EntityExt;
use entity::cluster::ShardId;
use entity::store::EntityStore;
use entity::store::MemoryEntityStore;
use serde_json::Value;
use serde_json::json;

use support::*;

const fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn awake() -> EntityConfig {
    idle(AWAKE)
}

const DELETED: PromptError = PromptError::Rejected(SubmitError::Deleted);

/// A provider whose every call writes a durable file and a cache into the
/// workspace, and which keeps the directory it was opened over.
#[derive(Clone, Default)]
struct Writer {
    dir: Arc<Mutex<Option<PathBuf>>>,
    released: Arc<Mutex<usize>>,
}

impl SandboxProvider for Writer {
    fn open(
        &self,
        _agent: &AgentId,
        _config: &SandboxConfig,
        workspace: &Path,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        *self.dir.lock().unwrap() = Some(workspace.to_path_buf());
        let sandbox: Arc<dyn Sandbox> = Arc::new(self.clone());
        Box::pin(async move { Ok(sandbox) })
    }
}

impl Sandbox for Writer {
    fn call(
        &self,
        _tier: Tier,
        _name: &str,
        _input: Value,
    ) -> BoxFuture<'static, Result<Value, ToolError>> {
        let dir = self.dir.lock().unwrap().clone().expect("opened");
        std::fs::write(dir.join("note.txt"), vec![7u8; 4096]).expect("write");
        std::fs::create_dir_all(dir.join("target")).expect("mkdir");
        std::fs::write(dir.join("target/cache"), b"regenerable").expect("write");
        Box::pin(async { Ok(json!("written")) })
    }

    fn release(&self) -> BoxFuture<'static, ()> {
        *self.released.lock().unwrap() += 1;
        Box::pin(async {})
    }
}

/// §4.5: a deleted agent rejects every turn, reads every turn as deleted,
/// and gives back what it held. Its journal compacts to nothing, its blob
/// area empties, and its workspace directory empties, the cache no capture
/// ever read included. The store is the node's own, read back directly.
#[test]
fn a_deleted_agent_refuses_every_turn_and_gives_back_its_storage() {
    let sim = Simulation::new(101);
    let (system, recorder) = node(&sim);
    let store = Arc::new(MemoryEntityStore::new());
    let shared = Arc::clone(&store);
    let entity_node = system
        .entity_node()
        .store(Arc::new(move |_, _| {
            Arc::clone(&shared) as Arc<dyn EntityStore>
        }));
    // One shard, so the store's shard is known; a snapshot every two
    // records, so the workspace's file is in the blob area before the delete.
    let entity = EntityConfig {
        shards: 1,
        snapshot_every: 2,
        ..awake()
    };
    let writer = Writer::default();
    let agent_system = AgentSystem::builder(system.clone(), &solo(worker().entity(entity)))
        .entity_node(entity_node)
        .host_all(Arc::new(one_call_per_turn()), Arc::new(writer.clone()))
        .build();
    let shard = ShardId {
        entity_type: "worker",
        index: 0,
    };
    let id = EntityId::new("worker", "s");
    let (held, clock) = (Arc::clone(&store), sim.clock());
    let held_id = id.clone();
    sim.block_on(async move {
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        agent.prompt(turn("t-1", "one")).await.unwrap().unwrap();
        assert!(!held.blob_ids(shard, &held_id).is_empty(), "a file to drop");

        agent.delete().await.unwrap();
        clock.sleep(secs(1)).await;

        assert_eq!(agent.prompt(turn("t-2", "two")).await, Err(DELETED));
        assert_eq!(agent.prompt(turn("t-1", "one")).await, Err(DELETED));
        let read = agent.outcome(&TurnId::new("t-1")).await.unwrap();
        assert_eq!(read, Some(Err(RunError::Deleted)));
        assert_eq!(agent.archive().await.unwrap(), Err(ArchiveError::Deleted));
        agent.cancel(&TurnId::new("t-1")).await.unwrap();
        agent.delete().await.unwrap();

        let page = agent.records(Seq::ZERO, MAX_RECORDS_PAGE).await.unwrap();
        assert!(page.events.is_empty() && page.base > Seq::ZERO);
    });

    let stored = store.read(shard, &id).unwrap();
    assert!(stored.slots.is_empty(), "the journal compacted to nothing");
    let (at, _, snapshot) = stored.snapshot.expect("the deletion is kept");
    assert_eq!(at, store.head(shard, &id).unwrap());
    assert!(snapshot.len() < 256, "{} bytes of deletion", snapshot.len());
    assert!(store.blob_ids(shard, &id).is_empty(), "no blob is kept");

    let dir = writer.dir.lock().unwrap().clone().expect("opened");
    let left: Vec<_> = std::fs::read_dir(&dir).expect("the directory stays").collect();
    assert!(left.is_empty(), "{left:?}");
    assert_eq!(*writer.released.lock().unwrap(), 1);
    check(recorder.events());
}

/// §4.5, on a timeline of 10 s model calls. t=0: turn A starts. t=1: B is
/// accepted behind it. t=2: the delete ends both `Deleted`, and each caller
/// is told once. The model call the delete interrupted lands on a deleted
/// agent, and journals nothing.
#[test]
fn a_delete_ends_the_live_run_and_the_queue() {
    scenario(103, |system| async move {
        let clock = system.clock().clone();
        let model = ScriptedModel::steps(vec![]).slow(clock.clone(), secs(10));
        let kinds = solo(worker().entity(awake()));
        let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();

        let queued = async {
            clock.sleep(secs(1)).await;
            agent.prompt(turn("t-b", "b")).await
        };
        let delete = async {
            clock.sleep(secs(2)).await;
            agent.delete().await.unwrap();
        };
        let (a, b, ()) = futures::join!(agent.prompt(turn("t-a", "a")), queued, delete);
        assert_eq!(a.unwrap(), Err(RunError::Deleted));
        assert_eq!(b.unwrap(), Err(RunError::Deleted));
        clock.sleep(secs(60)).await;
        assert!(journal(&agent).await.is_empty());
    });
}

/// §4.5: deleting a parent deletes the child it delegated to, and the
/// child's acknowledgment is the last thing the parent journals, compacted
/// away with the rest.
#[test]
fn a_delete_reaches_the_child_a_delegation_created() {
    scenario(107, |system| async move {
        let clock = system.clock().clone();
        // A small carve, so the parent can afford its answer after it.
        let budget = json!({ "tokens": 500, "steps": 2 });
        let delegation = json!({ "kind": "child", "prompt": "sub-task", "budget": budget });
        let model = tree_model(vec![delegation], Ok(final_message("child-answer")));
        let config = AgentSystemConfig {
            budget_floor: 0,
            ..AgentSystemConfig::default()
        };
        let sandboxes = ScriptedSandboxes::echo();
        let agent_system = agent_system_with(&system, &tree_kinds(awake), config, model, sandboxes);
        let parent = agent_system
            .agent(KindId::new("parent"), AgentId::new("root"))
            .unwrap();
        let answer = parent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
        assert_eq!(answer.content(), "parent-answer");
        let (kind, id, _) = child_run(&journal(&parent).await);
        let child = agent_system.agent(kind, id).unwrap();
        assert!(!journal(&child).await.is_empty());

        parent.delete().await.unwrap();
        clock.sleep(secs(60)).await;

        assert_eq!(child.prompt(turn("t-x", "again")).await, Err(DELETED));
        for agent in [&parent, &child] {
            let page = agent.records(Seq::ZERO, MAX_RECORDS_PAGE).await.unwrap();
            assert!(page.events.is_empty() && page.base > Seq::ZERO);
        }
    });
}

/// §4.5: a delete needs no agent to delete. The id it names is deleted all
/// the same, so a turn already on its way there creates nothing.
#[test]
fn deleting_an_agent_no_turn_created_retires_its_id() {
    scenario(109, |system| async move {
        let model = ScriptedModel::steps(vec![]);
        let kinds = solo(worker().entity(awake()));
        let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("nobody"))
            .unwrap();
        agent.delete().await.unwrap();
        assert_eq!(agent.prompt(turn("t-1", "one")).await, Err(DELETED));
    });
}
