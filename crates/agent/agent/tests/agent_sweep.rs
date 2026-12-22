//! The agent's sweeps (docs/simulation-testing.md): one faulted workload, swept
//! for the A-invariants and replayed for reproducibility, one race swept under
//! its own name, and one cluster workload that archives and deletes its agents
//! under the nemesis and then looks for what they left behind. The journal,
//! the fence, and resume are the entity's, so each seed runs that code too.

mod support;

use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor::Codec;
use actor::Entropy;
use actor::Event;
use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::SimClock;
use actor_simulation::SimEntropy;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Workload;
use actor_simulation::replay_cluster_sweep;
use actor_simulation::replay_seed;
use actor_simulation::run_cluster_sweep;
use actor_simulation::run_sweep;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use agent::Admitted;
use agent::AgentId;
use agent::AgentRef;
use agent::AgentSystem;
use agent::EntityConfig;
use agent::EntityId;
use agent::Files;
use agent::KindId;
use agent::Model;
use agent::ModelError;
use agent::ModelRequest;
use agent::ModelResponse;
use agent::PromptError;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Tier;
use agent::ToolError;
use entity::EntityExt;
use entity::cluster::ShardId;
use entity::testing::DurableStores;
use serde_json::Value;
use serde_json::json;

use support::*;

/// A model that is up to 200 ms late and fails `fail_in_4` calls in four as
/// `Overloaded` or `RateLimited`, drawn from the run's entropy behind the seam
/// production uses.
struct FaultyModel {
    inner: ScriptedModel,
    clock: SimClock,
    entropy: SimEntropy,
    fail_in_4: u64,
    fired: Arc<AtomicUsize>,
}

impl Model for FaultyModel {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        let latency = Duration::from_nanos(self.entropy.next_u64() % 200_000_000);
        let fail = self.fail_in_4 > 0 && self.entropy.buggify(self.fail_in_4, 4);
        let overloaded = self.entropy.next_u64().is_multiple_of(2);
        if fail {
            self.fired.fetch_add(1, Ordering::SeqCst);
        }
        let (clock, inner) = (self.clock.clone(), self.inner.clone());
        Box::pin(async move {
            clock.sleep(latency).await;
            match (fail, overloaded) {
                (false, _) => inner.complete(req).await,
                (true, true) => Err(ModelError::Overloaded),
                (true, false) => Err(ModelError::RateLimited),
            }
        })
    }
}

/// `agents` agents through one tool step each under a [`FaultyModel`]. A
/// model error that outlasts the model's own retries is a run outcome, not a
/// hang, so a caller re-submits its turn only on an entity error (§4.4), and
/// a bounded number of times.
struct Faulted {
    name: &'static str,
    agents: usize,
    fail_in_4: u64,
    /// Model faults fired across every seed, so a green sweep can show it met
    /// some.
    fired: Arc<AtomicUsize>,
}

impl Faulted {
    fn new(name: &'static str, agents: usize, fail_in_4: u64) -> Faulted {
        Faulted {
            name,
            agents,
            fail_in_4,
            fired: Arc::default(),
        }
    }
}

impl Workload for Faulted {
    fn name(&self) -> &'static str {
        self.name
    }

    fn codec(&self) -> Codec {
        CODEC
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let model = FaultyModel {
            inner: ScriptedModel::steps(vec![tool_call("c1", "shell", json!({}))]),
            clock: system.clock().clone(),
            entropy: system.entropy().clone(),
            fail_in_4: self.fail_in_4,
            fired: Arc::clone(&self.fired),
        };
        let sandboxes = Arc::new(ScriptedSandboxes::echo());
        let agent_system = AgentSystem::cluster(
            system.clone(),
            &solo(worker()),
            Arc::new(model),
            Some(sandboxes),
        );
        let agents = self.agents;
        Box::pin(async move {
            let clock = system.clock().clone();
            let runs = (0..agents).map(|i| {
                let id = AgentId::new(format!("a-{i}"));
                let agent = agent_system.agent(KindId::new("worker"), id).unwrap();
                let clock = clock.clone();
                async move {
                    for _ in 0..20 {
                        if agent.prompt(turn("t-1", "go")).await.is_ok() {
                            return;
                        }
                        clock.sleep(Duration::from_millis(500)).await;
                    }
                    panic!("a run stayed unreachable past every re-submission");
                }
            });
            futures::future::join_all(runs).await;
            clock.sleep(SETTLE).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        agent_invariants()
    }
}

/// Actor §10: one seed gives one event stream, the agent's and the entity's
/// events included, with and without model faults.
#[test]
fn the_agent_sweep_is_reproducible() {
    for seed in [3, 17, 5151] {
        for (name, fail_in_4) in [("repro-faultless", 0), ("repro-faulted", 1)] {
            replay_seed(&Faulted::new(name, 3, fail_in_4), seed).unwrap();
        }
    }
}

#[test]
fn the_a_invariants_hold_across_a_faulted_seed_sweep() {
    let workload = Faulted::new("agent-sweep", 4, 1);
    run_sweep(&workload, sweep_seeds(1..26)).unwrap();
    let fired = workload.fired.load(Ordering::SeqCst);
    assert!(fired > 0, "the sweep never injected a model fault");
}

/// §4.2: the mailbox orders nothing between a caller's submit and the
/// agent's own messages. Run A takes two 10 s model calls, so the outcome
/// that ends it lands at t=20, where B is submitted: three messages at one
/// instant, in an order the seed picks. Where B's submit falls between A's
/// `RunEnded` and the tick that follows it, B starts at once and must inherit
/// nothing of A. Its first call has the id A's had (§3.1), and B must
/// still run it.
#[test]
fn a_submit_racing_the_end_of_a_run_starts_clean() {
    scenario_sweep("agent-races/submit-post-end", sweep_seeds(0..96), |seed| {
        scenario(seed, |system| async move {
            let clock = system.clock().clone();
            let model = one_call_per_turn().slow(clock.clone(), Duration::from_secs(10));
            let kinds = solo(worker().entity(idle(AWAKE)));
            let agent_system = agent_system(&system, &kinds, model, ScriptedSandboxes::echo());
            let agent = agent_system
                .agent(KindId::new("worker"), AgentId::new("s"))
                .unwrap();
            let late = async {
                clock.sleep(Duration::from_secs(20)).await;
                agent.prompt(turn("t-b", "go")).await
            };
            let (a, b) = futures::join!(agent.prompt(turn("t-a", "go")), late);
            assert_eq!(a.unwrap().unwrap().content(), "done");
            assert_eq!(b.unwrap().unwrap().content(), "done");
            clock.sleep(Duration::from_secs(60)).await;
        });
    });
}

// -- what agents leave behind (§4.5, A7) --------------------------------------

const NODES: usize = 3;
const SHARDS: usize = 2;

/// The most a deleted agent's snapshot holds: its tombstone, with no child
/// left to delete.
const TOMBSTONE_BYTES: usize = 256;

/// A provider that counts the sandboxes it hands out and gets back. The
/// runtime's own `SandboxOpened` and `SandboxReleased` events say what it
/// believes it holds; this is what it holds. Each call writes a durable file
/// and a cache into the workspace, both named for the agent, so a file found
/// later says whose it was.
#[derive(Clone, Default)]
struct Ledger {
    opened: Arc<AtomicUsize>,
    released: Arc<AtomicUsize>,
}

struct Held {
    ledger: Ledger,
    agent: AgentId,
    dir: PathBuf,
}

impl SandboxProvider for Ledger {
    fn open(
        &self,
        agent: &AgentId,
        _config: &SandboxConfig,
        files: Arc<Files>,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        self.opened.fetch_add(1, Ordering::SeqCst);
        let sandbox: Arc<dyn Sandbox> = Arc::new(Held {
            ledger: self.clone(),
            agent: agent.clone(),
            dir: files.path().to_path_buf(),
        });
        Box::pin(async move { Ok(sandbox) })
    }
}

impl Sandbox for Held {
    fn admit(&self, _: Tier, _: &str, _: Value) -> BoxFuture<'static, Result<Admitted, ToolError>> {
        // A deposed activation's directory is gone (E20): its call fails as a
        // tool does, and the record never commits.
        let write = || -> std::io::Result<()> {
            std::fs::write(self.dir.join(format!("{}.txt", self.agent)), [7u8; 4096])?;
            std::fs::create_dir_all(self.dir.join("target"))?;
            std::fs::write(self.dir.join(format!("target/{}.cache", self.agent)), b"x")
        };
        let written = write().map_err(|e| ToolError::EnvironmentLost(e.to_string()));
        let call = async move { written.map(|()| json!("written")) };
        Box::pin(async move { Ok(Box::pin(call) as Admitted) })
    }

    fn release(&self) -> BoxFuture<'static, ()> {
        self.ledger.released.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {})
    }
}

/// What an agent of the workload comes to.
#[derive(Clone, Copy, PartialEq)]
enum Fate {
    Kept,
    Archived,
    Deleted,
}

/// What one run of [`Closing`] shares with its [`NothingLeftBehind`].
#[derive(Clone, Default)]
struct Closed {
    /// Each node's records and blobs, as its replica holds them.
    stores: DurableStores,
    ledger: Ledger,
    /// The agents whose delete was acknowledged once the faults had ceased.
    deleted: Arc<Mutex<BTreeSet<AgentId>>>,
}

/// `agents` agents take one turn each under the cluster nemesis, and each is
/// then kept, archived, or deleted, as the seed draws. Once the nemesis is
/// over the workload heals the network and contacts every agent again, since a
/// reclamation a fault cut short waits for another delete (§4.5). What is left then is [`NothingLeftBehind`]'s to judge.
struct Closing {
    agents: usize,
    closed: Closed,
    /// The workspaces' root, emptied before each seed.
    scratch: tempfile::TempDir,
    /// Deleted and archived agents across every seed, so a green sweep can
    /// show it closed some.
    fates: Arc<[AtomicUsize; 2]>,
}

impl Closing {
    fn new(agents: usize) -> Closing {
        Closing {
            agents,
            closed: Closed::default(),
            scratch: tempfile::tempdir().expect("scratch tempdir"),
            fates: Arc::default(),
        }
    }
}

/// Ask `call` until it answers, a bounded number of times: under the nemesis
/// an answer may never come, and after it one always does.
async fn until<T, F>(clock: &SimClock, tries: usize, call: impl Fn() -> F) -> Option<T>
where
    F: Future<Output = Option<T>>,
{
    for _ in 0..tries {
        if let Some(answer) = call().await {
            return Some(answer);
        }
        clock.sleep(Duration::from_millis(300)).await;
    }
    None
}

/// Whether turn `t-1` has ended, or can never start: an archive or a delete
/// may have reached the agent first.
async fn settled(agent: &AgentRef<SimNode>) -> Option<()> {
    let wait = Duration::from_secs(3);
    match agent.prompt_timeout(turn("t-1", "go"), wait).await {
        Ok(_) | Err(PromptError::Rejected(_)) => Some(()),
        Err(PromptError::Entity(_)) => None,
    }
}

/// Bring `agent` to its fate, or say that no answer came.
async fn close(agent: &AgentRef<SimNode>, fate: Fate) -> Option<()> {
    match fate {
        Fate::Kept => Some(()),
        Fate::Archived => agent.archive().await.ok()?.ok(),
        Fate::Deleted => agent.delete().await.ok(),
    }
}

impl ClusterWorkload for Closing {
    fn name(&self) -> &'static str {
        "agent-closing-sweep"
    }

    fn node_count(&self) -> usize {
        NODES
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), NODES, DowningPolicy::Conservative)
    }

    fn codec(&self) -> Codec {
        CODEC
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let net = ctx.net().clone();
        let closed = self.closed.clone();
        closed.stores.clear();
        closed.deleted.lock().unwrap().clear();
        for count in [&closed.ledger.opened, &closed.ledger.released] {
            count.store(0, Ordering::SeqCst);
        }
        // A snapshot every three records puts the workspace's file in the blob
        // area within the turn, and a short idle window puts every agent to
        // rest before the run ends.
        let entity = EntityConfig {
            shards: SHARDS,
            replication_factor: NODES,
            snapshot_every: 3,
            ..idle(Duration::from_millis(300))
        };
        let kinds = solo(worker().entity(entity));
        // Each seed starts on empty disks: a file an earlier seed's agent left
        // is not this seed's leak.
        let facets = self.scratch.path().to_path_buf();
        for entry in std::fs::read_dir(&facets).into_iter().flatten().flatten() {
            let _ = std::fs::remove_dir_all(entry.path());
        }
        let (agents, fates) = (self.agents, Arc::clone(&self.fates));
        Box::pin(async move {
            let hosts: Vec<AgentSystem<SimNode>> = nodes
                .iter()
                .map(|node| {
                    let entities = node
                        .entity_node()
                        .store(closed.stores.factory())
                        .facets_dir(&facets);
                    AgentSystem::builder(node.clone(), &kinds)
                        .entity_node(entities)
                        .host_all(
                            Arc::new(one_call_per_turn()),
                            Some(Arc::new(closed.ledger.clone())),
                        )
                        .build()
                })
                .collect();
            let (clock, entropy) = (nodes[0].clock().clone(), nodes[0].entropy().clone());
            let started = clock.now();
            clock.sleep(Duration::from_secs(3)).await;

            let agent = |host: usize, i: usize| {
                let id = AgentId::new(format!("a-{i}"));
                hosts[host].agent(KindId::new("worker"), id).unwrap()
            };
            let drawn: Vec<Fate> = (0..agents)
                .map(|_| match entropy.next_u64() % 3 {
                    0 => Fate::Kept,
                    1 => Fate::Archived,
                    _ => Fate::Deleted,
                })
                .collect();
            // Under the nemesis: a turn, then the fate, from any node. Neither
            // has to land.
            let under_faults = drawn.iter().enumerate().map(|(i, &fate)| {
                let (agent, clock) = (agent(i % NODES, i), clock.clone());
                async move {
                    until(&clock, 4, || settled(&agent)).await;
                    until(&clock, 2, || close(&agent, fate)).await;
                }
            });
            futures::future::join_all(under_faults).await;

            // The nemesis has drawn its last fault by now, and nothing below
            // is promised under one: liveness needs the partitions healed, and
            // a reclamation needs every replica in reach.
            let elapsed = clock.now().duration_since(started);
            clock
                .sleep(Duration::from_secs(20).saturating_sub(elapsed))
                .await;
            net.heal();
            net.quiesce();
            for (i, &fate) in drawn.iter().enumerate() {
                let agent = agent(0, i);
                let settled = until(&clock, 40, || settled(&agent)).await;
                settled.expect("a healed cluster answers a prompt");
                let closed_now = until(&clock, 40, || close(&agent, fate)).await;
                closed_now.expect("a healed cluster answers an archive and a delete");
                match fate {
                    Fate::Kept => {}
                    Fate::Archived => drop(fates[0].fetch_add(1, Ordering::SeqCst)),
                    Fate::Deleted => {
                        fates[1].fetch_add(1, Ordering::SeqCst);
                        closed
                            .deleted
                            .lock()
                            .unwrap()
                            .insert(AgentId::new(format!("a-{i}")));
                    }
                }
            }
            // Every agent idles out, and each reclamation's last step lands.
            clock.sleep(Duration::from_secs(5)).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        // Run discipline reads the event stream, and under this nemesis the
        // stream has holes: a record whose append its leader could not confirm
        // can land all the same, and announces nothing (§9.4), so a run can end
        // there without having started. The journal still holds A2.
        let mut invariants = agent_invariants();
        invariants.retain(|invariant| invariant.name() != "agent-run-discipline");
        invariants.push(Box::new(NothingLeftBehind {
            closed: self.closed.clone(),
            scratch: self.scratch.path().to_path_buf(),
        }));
        invariants
    }
}

/// The leak oracle, judged once the run is over. Nothing here reads an event:
/// it reads each replica's store, the provider's own count, and the
/// workspaces' directory, which are where a leak would be.
///
/// - **A7:** every sandbox the provider opened was released.
/// - **§4.5:** on every replica, a deleted agent holds no record, no blob, and
///   a snapshot no larger than a tombstone.
/// - **§4.5:** no node's workspace holds a deleted agent's file, its cache
///   included.
struct NothingLeftBehind {
    closed: Closed,
    scratch: PathBuf,
}

impl NothingLeftBehind {
    /// What `node`'s replica still holds of the deleted `agent`.
    fn replica(&self, node: NodeId, agent: &AgentId) -> Result<(), String> {
        let store = (self.closed.stores.factory())("worker", node);
        let id = EntityId::new("worker", agent.as_str());
        for index in 0..SHARDS {
            let shard = ShardId {
                entity_type: "worker",
                index: index as u32,
            };
            if !store.entities(shard).contains(&id) {
                continue;
            }
            let held = store
                .read(shard, &id)
                .map_err(|_| format!("{node} cannot read deleted {agent}"))?;
            let snapshot = held.snapshot.map_or(0, |(_, _, state)| state.len());
            let blobs = store.blob_ids(shard, &id).len();
            if !held.slots.is_empty() || blobs > 0 || snapshot > TOMBSTONE_BYTES {
                return Err(format!(
                    "{node} still holds {} records, {blobs} blobs, and a snapshot of \
                     {snapshot} bytes of deleted {agent} (§4.5)",
                    held.slots.len()
                ));
            }
        }
        Ok(())
    }
}

/// Every file under `dir`, at any depth.
fn files(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for entry in entries.flatten() {
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => found.extend(files(&entry.path())),
            _ => found.push(entry.path()),
        }
    }
    found
}

impl Invariant for NothingLeftBehind {
    fn name(&self) -> &'static str {
        "agent-nothing-left-behind"
    }

    fn observe(&mut self, _event: &Event) -> Result<(), String> {
        Ok(())
    }

    fn at_quiescence(&mut self) -> Result<(), String> {
        let ledger = &self.closed.ledger;
        let (opened, released) = (
            ledger.opened.load(Ordering::SeqCst),
            ledger.released.load(Ordering::SeqCst),
        );
        if opened != released {
            return Err(format!(
                "the provider opened {opened} sandboxes and got {released} back (A7)"
            ));
        }
        let deleted = self.closed.deleted.lock().unwrap().clone();
        for agent in &deleted {
            for node in 1..=NODES as u64 {
                self.replica(NodeId::new(node), agent)?;
            }
        }
        for file in files(&self.scratch) {
            let name = file.file_name().unwrap_or_default().to_string_lossy();
            let owner = AgentId::new(name.split('.').next().unwrap_or_default());
            if deleted.contains(&owner) {
                return Err(format!(
                    "{} outlived its deleted agent (§4.5)",
                    file.display()
                ));
            }
        }
        Ok(())
    }
}

/// §4.5, A7: under the cluster nemesis, and once the faults have ceased and
/// each agent has been contacted again, an archived or deleted agent holds no
/// sandbox, and a deleted one has given back its records, its blobs, and its
/// files on every replica.
#[test]
fn closed_agents_leave_nothing_behind_under_the_cluster_sweep() {
    let workload = Closing::new(6);
    run_cluster_sweep(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    let [archived, deleted] = &*workload.fates;
    assert!(archived.load(Ordering::SeqCst) > 0, "no agent was archived");
    assert!(deleted.load(Ordering::SeqCst) > 0, "no agent was deleted");
}

#[test]
fn the_closing_sweep_is_reproducible() {
    replay_cluster_sweep(&Closing::new(4), sweep_seeds(0..6)).unwrap_or_else(|f| panic!("{f}"));
}
