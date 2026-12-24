//! Agents on a three-node cluster (agent §4.2, §5.3, §4.4, §8.2; A2, A4,
//! A5, A6). Placement, the fence, and failover are the entity's (§4.4), so the
//! runtime's part is what a new leader does with the journal it finds: each
//! crash test cuts a shard leader off inside one window, and the agent either
//! is contacted from a survivor or comes back by its alarm (§4.4). Consensus under a continuous nemesis is the
//! entity's own sweeps'.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::Clock;
use actor::NodeId;
use actor::Spawner;
use actor_cluster::DowningPolicy;
use actor_cluster::SwimConfig;
use actor_simulation::Recorder;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::raft_config;
use agent::AgentEvent;
use agent::AgentId;
use agent::AgentRef;
use agent::AgentSystem;
use agent::EntityConfig;
use agent::Kind;
use agent::KindId;
use agent::Kinds;
use agent::RecordBody;
use agent::RunError;
use agent::Seq;
use agent::ToolError;
use agent::TurnId;
use entity::EntityEvent;
use serde_json::json;

use support::*;

const NODES: [NodeId; 3] = [NodeId::new(1), NodeId::new(2), NodeId::new(3)];

const fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// Two replicated shards, so agents spread over more than one leader.
fn replicated(idle_after: Duration) -> EntityConfig {
    EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after,
        ..EntityConfig::default()
    }
}

fn workers() -> Kinds {
    solo(worker().entity(replicated(secs(60))))
}

struct Cluster {
    sim: Simulation,
    net: SimNetwork,
    recorder: Recorder,
    ids: Vec<NodeId>,
    nodes: Vec<AgentSystem<SimNode>>,
}

impl Cluster {
    /// Three nodes that each host every kind, run until the control plane and
    /// every shard group has a leader.
    fn start(
        sim: Simulation,
        kinds: &Kinds,
        model: ScriptedModel,
        sandboxes: ScriptedSandboxes,
    ) -> Cluster {
        Cluster::start_on(&NODES, sim, kinds, model, sandboxes)
    }

    /// [`Cluster::start`] over the founding voters `ids`.
    fn start_on(
        ids: &[NodeId],
        sim: Simulation,
        kinds: &Kinds,
        model: ScriptedModel,
        sandboxes: ScriptedSandboxes,
    ) -> Cluster {
        let recorder = Recorder::new();
        let swim = SwimConfig::default();
        let net = SimNetwork::new(&sim)
            .codec(CODEC)
            .leader(swim, raft_config(ids.to_vec()), DowningPolicy::Conservative)
            .events(Arc::new(recorder.clone()));
        let systems: Vec<SimNode> = ids.iter().map(|&id| net.join(id)).collect();
        sim.run_for(secs(2));
        let host = |system: &SimNode| agent_system(system, kinds, model.clone(), sandboxes.clone());
        let nodes = systems.iter().map(host).collect();
        sim.run_for(secs(3));
        Cluster {
            sim,
            net,
            recorder,
            ids: ids.to_vec(),
            nodes,
        }
    }

    fn agent(&self, node: usize, kind: &str, id: &str) -> AgentRef<SimNode> {
        self.nodes[node]
            .agent(KindId::new(kind), AgentId::new(id))
            .unwrap()
    }

    /// Submit a turn from `node` and wait for nothing.
    fn submit(&self, node: usize, kind: &str, id: &str, turn_id: &'static str, wait: Duration) {
        let agent = self.agent(node, kind, id);
        self.sim.spawner().launch(Box::pin(async move {
            let _ = agent.prompt_timeout(turn(turn_id, "go"), wait).await;
        }));
    }

    /// Re-submit a turn from `node` until it completes, for a caller that comes
    /// back after a fault and waits for the outcome. Panics unless it completes within `settle`.
    fn complete(&self, node: usize, id: &str, turn_id: &'static str, settle: Duration) -> String {
        let agent = self.agent(node, "worker", id);
        let clock = self.sim.clock();
        self.sim.run_for_output(settle, async move {
            loop {
                let outcome = agent.prompt_timeout(turn(turn_id, "go"), settle).await;
                if let Ok(Ok(completion)) = outcome {
                    return completion.content().to_string();
                }
                // A submit can fail at once, and no virtual time passes then.
                clock.sleep(Duration::from_millis(100)).await;
            }
        })
    }

    /// Poll an agent's journal from `node` until `ready` holds. Panics unless
    /// it does within `settle`.
    fn journal(
        &self,
        node: usize,
        kind: &str,
        id: &str,
        settle: Duration,
        ready: impl Fn(&[RecordBody]) -> bool + Send + 'static,
    ) -> Vec<RecordBody> {
        let agent = self.agent(node, kind, id);
        let clock = self.sim.clock();
        self.sim.run_for_output(settle, async move {
            loop {
                if let Ok(page) = agent.records(Seq::ZERO, agent::MAX_RECORDS_PAGE).await {
                    let records: Vec<_> = page.events.into_iter().map(|(_, r)| r.body).collect();
                    if ready(&records) {
                        return records;
                    }
                }
                // A tail served by a local leader arms no timer, and without
                // one this loop would keep the clock from ever advancing.
                clock.sleep(Duration::from_millis(100)).await;
            }
        })
    }

    /// The node of the agent's latest activation: its shard's leader.
    fn leader(&self, id: &str) -> NodeId {
        let activated = |e: &actor::Event| match e.as_app::<EntityEvent>() {
            Some(EntityEvent::Activated { node, entity }) if entity.key() == id => Some(*node),
            _ => None,
        };
        let events = self.recorder.events();
        events
            .iter()
            .filter_map(activated)
            .next_back()
            .expect("activated")
    }

    /// Hold the run to the checkers once every node is back in reach: a node
    /// left cut off has an ask of its peers in flight at any instant.
    fn check(&self) {
        self.net.heal();
        self.sim.run_for(secs(30));
        check(self.recorder.events());
    }

    /// Crash the agent's leader, wait out the re-election, and return a
    /// surviving node.
    fn crash_leader(&self, id: &str) -> usize {
        let leader = self.leader(id);
        self.net.crash(leader);
        self.sim.run_for(secs(3));
        self.ids.iter().position(|n| *n != leader).unwrap()
    }
}

/// A5, A6, A2 without faults: the shard map decides who hosts an agent, not
/// the node it is driven from, and each agent journals one turn and one end.
#[test]
fn agents_run_once_across_a_converged_cluster() {
    let script = vec![tool_call("c1", "shell", json!({}))];
    let model = ScriptedModel::steps(script);
    let sim = Simulation::new(7);
    let cluster = Cluster::start(sim, &workers(), model, ScriptedSandboxes::echo());

    let agents: Vec<String> = (0..4).map(|i| format!("a-{i}")).collect();
    for (i, id) in agents.iter().enumerate() {
        assert_eq!(cluster.complete(i % 3, id, "t-1", secs(30)), "done");
    }
    for (i, id) in agents.iter().enumerate() {
        let records = cluster.journal(i % 3, "worker", id, secs(10), |_| true);
        let ran = (count(&records, "turn"), count(&records, "ended"));
        assert_eq!(ran, (1, 1), "{id}");
    }
    cluster.check();
}

/// Agents, and so their sandboxes, run on every node of a cluster larger than
/// three, not only the first few: a shard's leader hosts its agents, there are
/// more shards than nodes, and leadership is balanced (entity-storage §4, §6).
#[test]
fn agents_spread_over_every_node_of_a_six_node_cluster() {
    let ids: Vec<NodeId> = (1..=6).map(NodeId::new).collect();
    let spread = EntityConfig {
        shards: 24,
        replication_factor: 3,
        idle_after: secs(600),
        balance_interval: secs(2),
        ..EntityConfig::default()
    };
    let kinds = solo(worker().entity(spread));
    let model = ScriptedModel::steps(vec![tool_call("c1", "shell", json!({}))]);
    let sim = Simulation::new(41);
    let cluster = Cluster::start_on(&ids, sim, &kinds, model, ScriptedSandboxes::echo());
    // The balancer's settling and its handoffs, before any agent activates.
    cluster.sim.run_for(secs(60));

    let agents: Vec<String> = (0..48).map(|i| format!("spread-{i}")).collect();
    for (i, id) in agents.iter().enumerate() {
        assert_eq!(cluster.complete(i % ids.len(), id, "t-1", secs(30)), "done");
    }
    let mut hosted: std::collections::BTreeMap<NodeId, usize> =
        ids.iter().map(|&n| (n, 0)).collect();
    for id in &agents {
        *hosted.get_mut(&cluster.leader(id)).unwrap() += 1;
    }
    assert!(
        hosted.values().all(|&n| n > 0),
        "every node hosts some agent: {hosted:?}"
    );
    cluster.check();
}

/// §9.4, §4.3: a leader cut off from its replicas has the model's answer and
/// cannot commit it, so it announces nothing and tells no caller. The run ends
/// once, on whichever leader commits it, and is announced once.
#[test]
fn a_record_that_does_not_commit_is_never_announced() {
    let sim = Simulation::new(53);
    let model = ScriptedModel::steps(vec![]).slow(sim.clock(), secs(5));
    let cluster = Cluster::start(sim, &workers(), model, ScriptedSandboxes::echo());
    assert_eq!(cluster.complete(0, "a-cut", "t-0", secs(30)), "done");
    let leader = cluster.leader("a-cut");
    let on = cluster.ids.iter().position(|n| *n == leader).unwrap();
    // How often `t-1` was announced as answered and as ended, and how often a
    // caller was told of the end of any run.
    let seen = || {
        let events = cluster.recorder.events();
        let of = |turn: &TurnId| turn.as_str() == "t-1";
        let count = |f: &dyn Fn(&actor::Event) -> bool| events.iter().filter(|e| f(e)).count();
        let models = count(
            &|e| matches!(e.as_app(), Some(AgentEvent::ModelCompleted { turn, .. }) if of(turn)),
        );
        let ends =
            count(&|e| matches!(e.as_app(), Some(AgentEvent::RunEnded { turn, .. }) if of(turn)));
        let told = count(
            &|e| matches!(e, actor::Event::Enqueue { manifest, .. } if manifest.as_str() == "agent.RunEnded"),
        );
        (models, ends, told)
    };
    let (_, _, before) = seen();

    // From the leader's own node, so the caller stays in its reach.
    cluster.submit(on, "worker", "a-cut", "t-1", secs(20));
    let started = |records: &[RecordBody]| count(records, "started") == 2;
    cluster.journal(on, "worker", "a-cut", secs(4), started);
    let rest: Vec<_> = NODES.into_iter().filter(|n| *n != leader).collect();
    cluster.net.partition(&[leader], &rest);
    cluster.sim.run_for(secs(30));
    assert_eq!(seen(), (0, 0, before), "nothing committed there");

    cluster.net.heal();
    assert_eq!(cluster.complete(on, "a-cut", "t-1", secs(120)), "done");
    let (models, ends, _) = seen();
    assert_eq!((models, ends), (1, 1));
    cluster.check();
}

/// §5.3, §5.1: the leader crashes after a `ModelResponse` commits and before
/// either of its calls has an outcome. The new leader finds both orphaned: the
/// declared tool resolves by its policy, `Interrupt`, and the undeclared one,
/// which nothing ever ran, is answered `UnknownTool` again.
///
/// The 60 s sandbox open holds the window: nothing launches while an open is
/// in flight (§3.3).
#[test]
fn an_orphaned_call_resolves_by_its_policy_on_the_new_leader() {
    let both = [
        ("c-unknown", "nope", json!({})),
        ("c-shell", "shell", json!({})),
    ];
    let model = ScriptedModel::steps(vec![tool_calls(&both)]);
    let sim = Simulation::new(29);
    let sandboxes = ScriptedSandboxes::echo().open_delay(sim.clock(), secs(60));
    let cluster = Cluster::start(sim, &workers(), model, sandboxes);

    cluster.submit(0, "worker", "a-orphan", "t-1", secs(1_000));
    let responded = |records: &[RecordBody]| count(records, "model") == 1;
    let before = cluster.journal(0, "worker", "a-orphan", secs(20), responded);
    assert_eq!(count(&before, "tool"), 0, "two calls and no outcome yet");

    let survivor = cluster.crash_leader("a-orphan");
    assert_eq!(
        cluster.complete(survivor, "a-orphan", "t-1", secs(300)),
        "done"
    );

    let records = cluster.journal(survivor, "worker", "a-orphan", secs(10), |_| true);
    let outcomes = outcomes(&records);
    let unknown = ToolError::UnknownTool {
        name: "nope".to_string(),
    };
    assert_eq!(outcomes["c-unknown"], Err(unknown));
    assert_eq!(outcomes["c-shell"], Err(ToolError::Interrupted));
    cluster.check();
}

/// §5.3, §3.3: an orphan that will only be interrupted needs no sandbox, so
/// none is opened for it, and a provider that cannot open one does not turn
/// its outcome into a failed open: the model must learn that the call may have
/// run.
#[test]
fn an_interrupted_orphan_waits_for_no_sandbox() {
    let model = ScriptedModel::steps(vec![tool_call("c-shell", "shell", json!({}))]);
    let sim = Simulation::new(29);
    let sandboxes = ScriptedSandboxes::echo().delay(sim.clock(), secs(200));
    let provider = sandboxes.clone();
    let cluster = Cluster::start(sim, &workers(), model, sandboxes);

    cluster.submit(0, "worker", "a-orphan", "t-1", secs(1_000));
    let responded = |records: &[RecordBody]| count(records, "model") == 1;
    cluster.journal(0, "worker", "a-orphan", secs(20), responded);
    cluster.sim.run_for(secs(2));
    assert_eq!(provider.seen().calls.len(), 1, "the call is out");

    provider.set_fail_open(true);
    let survivor = cluster.crash_leader("a-orphan");
    assert_eq!(
        cluster.complete(survivor, "a-orphan", "t-1", secs(60)),
        "done"
    );
    let records = cluster.journal(survivor, "worker", "a-orphan", secs(10), |_| true);
    assert_eq!(outcomes(&records)["c-shell"], Err(ToolError::Interrupted));
    cluster.check();
}

/// A4, §8.2 items 1 and 3: a delegation whose submit cannot reach the child
/// is canceled, and then the network heals. The cancel and the submit's next
/// attempt race, and whichever wins, the child's turn ends `Canceled`. Its
/// model calls take an hour, so nothing else ends it here.
#[test]
fn a_cancel_that_overtakes_the_submit_still_ends_the_child() {
    let mut overtook = 0;
    // Which one wins is the seed's: at least three run, and more until the
    // cancel has won once.
    for seed in 0..16 {
        if seed >= 3 && overtook > 0 {
            break;
        }
        let sim = Simulation::new(seed);
        let delegation = json!({ "kind": "child", "prompt": "sub-task" });
        let answer = Ok(final_message("child-answer"));
        let model =
            tree_model(vec![delegation], answer).slow_for(CHILD_PROMPT, sim.clock(), secs(3_600));
        // One replica holds every child, so cutting it off elects no other.
        let alone = EntityConfig {
            shards: 1,
            replication_factor: 1,
            ..replicated(secs(600))
        };
        let parent = Kind::new("parent agent")
            .delegates_to([KindId::new("child")])
            .entity(replicated(secs(600)));
        let kinds = Kinds::new()
            .register(KindId::new("parent"), parent)
            .register(KindId::new("child"), Kind::new(CHILD_PROMPT).entity(alone));
        let cluster = Cluster::start(sim, &kinds, model, ScriptedSandboxes::echo());

        cluster.submit(0, "child", "probe", "t-0", secs(1));
        cluster.sim.run_for(secs(5));
        let cut = cluster.leader("probe");
        let rest: Vec<NodeId> = NODES.into_iter().filter(|n| *n != cut).collect();
        let near = NODES.iter().position(|n| *n == rest[0]).unwrap();
        cluster.net.partition(&rest, &[cut]);
        cluster.sim.run_for(secs(10));
        cluster.submit(near, "parent", "root-p", "t-1", secs(5));
        let delegated = |records: &[RecordBody]| count(records, "child") == 1;
        let parent = cluster.journal(near, "parent", "root-p", secs(30), delegated);
        let (_, child, _) = child_run(&parent);

        let agent = cluster.agent(near, "parent", "root-p");
        cluster.sim.run_for_output(secs(30), async move {
            agent.cancel(&TurnId::new("t-1")).await.unwrap();
        });
        cluster.net.heal();
        let delivered = |records: &[RecordBody]| count(records, "delivered") == 1;
        cluster.journal(near, "parent", "root-p", secs(120), delivered);
        // Past every wait of the parent's submit loop between two attempts.
        cluster.sim.run_for(secs(90));
        let child = cluster.journal(near, "child", child.as_str(), secs(10), |_| true);
        assert_eq!(
            ended(&child),
            Some(&Err(RunError::Canceled)),
            "seed {seed}: {child:#?}"
        );
        overtook += usize::from(count(&child, "started") == 0);
        cluster.check();
    }
    assert!(overtook > 0, "no seed had the cancel arrive first");
}

/// A4, §8.2 item 2: the parent's `RunEnded` commits `Canceled`, and its
/// leader crashes before the cancel it owes the child is sent. The owed cancel
/// derives from the journal, and the agent's alarm has the new leader send it with
/// nobody asking (§4.4); the child ends `Canceled` and the parent
/// journals `CancelDelivered`.
///
/// Every model call takes an hour, so only a cancel can end the child inside
/// the test.
#[test]
fn an_owed_cancel_survives_a_leader_crash() {
    let sim = Simulation::new(25);
    let delegation = json!({ "kind": "child", "prompt": "sub-task" });
    let answer = Ok(final_message("child-answer"));
    let model = tree_model(vec![delegation], answer).slow(sim.clock(), secs(3_600));
    let kinds = tree_kinds(|| replicated(secs(600)));
    let cluster = Cluster::start(sim, &kinds, model, ScriptedSandboxes::echo());

    // A caller that gives up at once, so that nothing re-submits the turn.
    cluster.submit(0, "parent", "root-p", "t-1", secs(1));
    cluster.sim.run_for(secs(3_700));
    let delegated = |records: &[RecordBody]| count(records, "child") == 1;
    let parent = cluster.journal(0, "parent", "root-p", secs(10), delegated);
    let (child_kind, child, _) = child_run(&parent);
    let (child_kind, child) = (child_kind.as_str(), child.as_str());

    // Hold the window open. With the child's leader cut off, the parent's
    // majority commits the cancel and the send cannot land. `block_on` returns
    // in the instant of the acknowledgment, so the crash that follows it
    // destroys the send before the child's shard could elect a leader to take
    // it.
    let leader = cluster.leader("root-p");
    let child_leader = cluster.leader(child);
    assert_ne!(leader, child_leader, "this seed leads the two shards apart");
    let apart = |n: &NodeId| *n != leader && *n != child_leader;
    let survivor = NODES.iter().position(apart).unwrap();
    cluster
        .net
        .partition(&[leader, NODES[survivor]], &[child_leader]);
    let agent = cluster.agent(survivor, "parent", "root-p");
    cluster.sim.block_on(async move {
        for _ in 0..10 {
            if agent.cancel(&TurnId::new("t-1")).await.is_ok() {
                return;
            }
        }
        panic!("the cancel was never acknowledged");
    });
    // In this order: a heal brings a crashed node back too.
    cluster.net.heal();
    cluster.net.crash(leader);
    cluster.sim.run_for(secs(3));
    let child_before = cluster.journal(survivor, child_kind, child, secs(10), |_| true);
    assert_eq!(count(&child_before, "ended"), 0, "the send was lost");

    let canceled = |records: &[RecordBody]| ended(records) == Some(&Err(RunError::Canceled));
    cluster.journal(survivor, child_kind, child, secs(120), canceled);
    let delivered = |records: &[RecordBody]| count(records, "delivered") == 1;
    cluster.journal(survivor, "parent", "root-p", secs(60), delivered);
    cluster.check();
}

/// §4.2, §4.4: an acknowledged turn survives a crash while it is still queued.
/// After the crash only the first turn's caller comes back, and the second
/// still runs, since the queue's head starts once no run is live.
/// A6: the re-submissions journal no second turn, and a turn that ended under
/// the new leader answers from its record.
#[test]
fn an_acknowledged_queued_turn_survives_a_leader_crash() {
    let sim = Simulation::new(31);
    // 600 s a call holds the queue across the crash and fits the waits below.
    let model = ScriptedModel::new(|_| Ok(final_message("done"))).slow(sim.clock(), secs(600));
    let cluster = Cluster::start(sim, &workers(), model, ScriptedSandboxes::echo());

    for turn_id in ["t-1", "t-2"] {
        cluster.submit(0, "worker", "a-queued", turn_id, secs(30_000));
        cluster.sim.run_for(secs(2));
    }
    let both_accepted = |records: &[RecordBody]| count(records, "turn") == 2;
    let before = cluster.journal(0, "worker", "a-queued", secs(10), both_accepted);
    assert_eq!(count(&before, "started"), 1, "t-2 waits behind t-1's run");

    let survivor = cluster.crash_leader("a-queued");
    assert_eq!(
        cluster.complete(survivor, "a-queued", "t-1", secs(700)),
        "done"
    );
    let both_ended = |records: &[RecordBody]| count(records, "ended") == 2;
    cluster.journal(survivor, "worker", "a-queued", secs(700), both_ended);
    assert_eq!(
        cluster.complete(survivor, "a-queued", "t-2", secs(30)),
        "done"
    );

    let records = cluster.journal(survivor, "worker", "a-queued", secs(10), |_| true);
    assert_eq!(started(&records), ["t-1", "t-2"]);
    let tally = ["turn", "ended"].map(|label| count(&records, label));
    assert_eq!(tally, [2, 2], "{records:#?}");
    cluster.check();
}

/// §4.4, A2: nobody asks after either turn. The leader crashes while the first
/// one's model call is out and the second waits behind it, and the new leader
/// finishes both without another message. Reading the journal activates nothing
/// (entity §7.1), so the reads here are no contact.
#[test]
fn an_interrupted_run_resumes_with_no_one_asking() {
    let sim = Simulation::new(37);
    let model = ScriptedModel::new(|_| Ok(final_message("done"))).slow(sim.clock(), secs(20));
    let cluster = Cluster::start(sim, &workers(), model, ScriptedSandboxes::echo());
    for turn_id in ["t-1", "t-2"] {
        // A caller that gives up at once: no retry of its own reaches the agent.
        cluster.submit(0, "worker", "a-alone", turn_id, secs(1));
        cluster.sim.run_for(secs(2));
    }
    let running = |records: &[RecordBody]| count(records, "started") == 1;
    cluster.journal(0, "worker", "a-alone", secs(10), running);

    let survivor = cluster.crash_leader("a-alone");
    let both_ended = |records: &[RecordBody]| count(records, "ended") == 2;
    let records = cluster.journal(survivor, "worker", "a-alone", secs(90), both_ended);
    assert_eq!(started(&records), ["t-1", "t-2"]);
    cluster.check();
}

/// §4.4: a run longer than the alarm's interval keeps its alarm, so a crash late
/// in it is found as one at its start is.
#[test]
fn a_long_run_is_resumed_after_a_late_crash() {
    let sim = Simulation::new(43);
    let model = ScriptedModel::new(|_| Ok(final_message("done"))).slow(sim.clock(), secs(200));
    let cluster = Cluster::start(sim, &workers(), model, ScriptedSandboxes::echo());
    cluster.submit(0, "worker", "a-long", "t-1", secs(1));
    cluster.sim.run_for(secs(150));

    let survivor = cluster.crash_leader("a-long");
    let ended = |records: &[RecordBody]| count(records, "ended") == 1;
    cluster.journal(survivor, "worker", "a-long", secs(250), ended);
    cluster.check();
}

/// §4.4: an agent with no work left is not woken for it again, so it hibernates
/// and stays down.
#[test]
fn an_agent_with_no_work_left_is_let_go() {
    let sim = Simulation::new(47);
    let model = ScriptedModel::new(|_| Ok(final_message("done")));
    let cluster = Cluster::start(sim, &workers(), model, ScriptedSandboxes::echo());
    assert_eq!(cluster.complete(0, "a-done", "t-1", secs(30)), "done");
    cluster.sim.run_for(secs(1_000));
    let lives = |up: bool| {
        let events = cluster.recorder.events();
        let counted = events.iter().filter(|e| match e.as_app::<EntityEvent>() {
            Some(EntityEvent::Activated { entity, .. }) => up && entity.key() == "a-done",
            Some(EntityEvent::Deactivated { entity, .. }) => !up && entity.key() == "a-done",
            _ => false,
        });
        counted.count()
    };
    assert_eq!((lives(true), lives(false)), (1, 1));
}
