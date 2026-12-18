//! The node's bound on live environments (agent-sandbox §4.3) and the
//! runtime's side of it (agent §3.3): the queue on its own, then a burst of
//! agents through a provider that keeps the bound, under the simulator.

mod support;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor::Event;
use actor::EventSink;
use actor::NodeId;
use actor_simulation::SimClock;
use agent::Admission;
use agent::AdmissionChange;
use agent::AdmissionEvent;
use agent::AgentId;
use agent::AgentSystem;
use agent::AgentSystemConfig;
use agent::Budget;
use agent::Evict;
use agent::Kind;
use agent::KindId;
use agent::RecordBody;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::Tenant;
use agent::Tier;
use agent::ToolError;
use futures::FutureExt;
use futures::task::noop_waker;
use serde_json::Value;
use serde_json::json;

use support::*;

/// The events an [`Admission`] reports.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<AdmissionEvent>>>);

impl EventSink for Seen {
    fn emit(&self, event: Event) {
        if let Some(event) = event.as_app::<AdmissionEvent>() {
            self.0.lock().unwrap().push(event.clone());
        }
    }
}

impl Seen {
    fn events(&self) -> Vec<AdmissionEvent> {
        self.0.lock().unwrap().clone()
    }

    /// The agents of every event of `change`, in order.
    fn agents(&self, change: AdmissionChange) -> Vec<String> {
        let events = self.events().into_iter().filter(|e| e.change == change);
        events.map(|e| e.agent.to_string()).collect()
    }
}

fn reporting(capacity: u64) -> (Admission, Seen) {
    let seen = Seen::default();
    let admission = Admission::reporting(capacity, NodeId::new(1), Arc::new(seen.clone()));
    (admission, seen)
}

/// An eviction callback that records the evicted tier.
fn evictions() -> (Evict, Arc<Mutex<Vec<Tier>>>) {
    let evicted = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&evicted);
    let evict: Evict = Arc::new(move |tier| {
        log.lock().unwrap().push(tier);
        Box::pin(async {})
    });
    (evict, evicted)
}

fn tenant(admission: &Admission, agent: &str) -> (Tenant, Arc<Mutex<Vec<Tier>>>) {
    let (evict, evicted) = evictions();
    (admission.tenant(AgentId::new(agent), evict), evicted)
}

/// Poll once with a waker that does nothing.
fn poll<F: std::future::Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    let waker = noop_waker();
    std::pin::Pin::new(future).poll(&mut Context::from_waker(&waker))
}

// -- the queue ----------------------------------------------------------------

/// agent-sandbox §4.3: an idle lease is evicted for the head, least recently
/// used first, and only as many as make room.
#[test]
fn the_least_recently_used_idle_environment_is_evicted_first() {
    let (admission, seen) = reporting(2);
    let (a, a_evicted) = tenant(&admission, "a");
    let (b, b_evicted) = tenant(&admission, "b");
    let (c, _) = tenant(&admission, "c");
    let held = |t: &Tenant| t.enter(Tier::Native, 1).now_or_never().unwrap().unwrap();
    drop(held(&a));
    drop(held(&b));
    // `a` is used again, so `b` is now the older.
    drop(held(&a));
    assert_eq!(admission.used(), 2);

    let in_use = held(&c);
    assert_eq!(*b_evicted.lock().unwrap(), vec![Tier::Native]);
    assert!(a_evicted.lock().unwrap().is_empty());
    assert_eq!(admission.used(), 2);
    assert_eq!(seen.agents(AdmissionChange::Evicted), vec!["b"]);
    drop(in_use);

    // `b`'s next call provisions again, and evicts `a`, now the oldest.
    drop(held(&b));
    assert_eq!(*a_evicted.lock().unwrap(), vec![Tier::Native]);
    assert_eq!(
        seen.agents(AdmissionChange::Admitted),
        vec!["a", "b", "c", "b"]
    );
}

/// agent-sandbox §4.3: a busy lease and a pinned one are not evicted, and a
/// waiter is granted once one of them goes idle.
#[test]
fn busy_and_pinned_environments_are_not_evicted() {
    let (admission, seen) = reporting(2);
    let (a, a_evicted) = tenant(&admission, "a");
    let (b, b_evicted) = tenant(&admission, "b");
    let (c, _) = tenant(&admission, "c");
    let busy = a.enter(Tier::Native, 1).now_or_never().unwrap().unwrap();
    // An `admit` pins without a guard.
    assert!(
        b.admit(Tier::Native, 1)
            .now_or_never()
            .unwrap()
            .unwrap()
            .is_none()
    );

    let mut waiting = c.enter(Tier::Native, 1);
    assert!(poll(&mut waiting).is_pending());
    assert_eq!(admission.queued(), 1);
    assert_eq!(seen.agents(AdmissionChange::Queued), vec!["c"]);

    // `b`'s call starts and ends: the pin goes with the enter, and the idle
    // lease is evicted at once for `c`.
    drop(b.enter(Tier::Native, 1).now_or_never().unwrap().unwrap());
    let Poll::Ready(Ok(Some(in_use))) = poll(&mut waiting) else {
        panic!("granted once `b` went idle");
    };
    assert_eq!(*b_evicted.lock().unwrap(), vec![Tier::Native]);
    assert!(a_evicted.lock().unwrap().is_empty(), "busy all along");
    assert_eq!(admission.queued(), 0);
    drop((busy, in_use));
}

/// agent-sandbox §4.3: one queue in arrival order. A heavy head holds back a
/// light waiter behind it, which would fit, so the heavy one is never passed
/// over; and a call for an environment its tenant already leases needs no
/// room.
#[test]
fn the_queue_is_first_come_and_a_held_lease_needs_no_room() {
    let (admission, _) = reporting(4);
    let (a, _) = tenant(&admission, "a");
    let (b, _) = tenant(&admission, "b");
    let (c, _) = tenant(&admission, "c");
    let a_busy = a.enter(Tier::Native, 3).now_or_never().unwrap().unwrap();
    let mut heavy = b.enter(Tier::Native, 3);
    let mut light = c.enter(Tier::Compute, 1);
    assert!(poll(&mut heavy).is_pending());
    assert!(poll(&mut light).is_pending(), "fits, but waits its turn");
    // `a`'s second call at its tier joins its lease at once.
    let a_again = a.enter(Tier::Native, 3).now_or_never().unwrap().unwrap();
    drop((a_busy, a_again));
    assert!(matches!(poll(&mut heavy), Poll::Ready(Ok(Some(_)))));
    assert!(matches!(poll(&mut light), Poll::Ready(Ok(Some(_)))));
    assert_eq!(admission.used(), 4);
}

/// agent-sandbox §4.3: a released tenant gives its room back and fails its
/// waiting calls; a wait given up leaves the queue.
#[test]
fn a_release_gives_room_back_and_a_given_up_wait_leaves_the_queue() {
    let (admission, seen) = reporting(1);
    let (a, _) = tenant(&admission, "a");
    let (b, _) = tenant(&admission, "b");
    let (c, _) = tenant(&admission, "c");
    let a_busy = a.enter(Tier::Native, 1).now_or_never().unwrap().unwrap();
    let mut b_waits = b.enter(Tier::Native, 1);
    let mut c_waits = c.enter(Tier::Native, 1);
    assert!(poll(&mut b_waits).is_pending());
    assert!(poll(&mut c_waits).is_pending());

    drop(b_waits);
    assert_eq!(admission.queued(), 1);
    assert_eq!(seen.agents(AdmissionChange::Abandoned), vec!["b"]);

    // `a` releases with its call still running: the room is `c`'s.
    a.vacate();
    let Poll::Ready(Ok(Some(c_busy))) = poll(&mut c_waits) else {
        panic!("the room went to `c`");
    };
    assert_eq!(seen.agents(AdmissionChange::Released), vec!["a"]);
    drop(a_busy);
    assert!(
        a.enter(Tier::Native, 1).now_or_never().unwrap().is_err(),
        "a closed tenant is refused"
    );

    let mut c_again = c.admit(Tier::Compute, 1);
    assert!(
        poll(&mut c_again).is_pending(),
        "full, and its one lease busy"
    );
    c.vacate();
    assert!(matches!(poll(&mut c_again), Poll::Ready(Err(_))));
    assert_eq!(admission.used(), 0);
    drop(c_busy);
}

/// A tenant whose eviction takes until the returned sender fires.
fn slow(admission: &Admission, agent: &str) -> (Tenant, futures::channel::oneshot::Sender<()>) {
    let (done, torn_down) = futures::channel::oneshot::channel::<()>();
    let torn_down = Mutex::new(Some(torn_down));
    let evict: Evict = Arc::new(move |_| {
        let torn_down = torn_down.lock().unwrap().take().expect("evicted once");
        Box::pin(async move {
            let _ = torn_down.await;
        })
    });
    (admission.tenant(AgentId::new(agent), evict), done)
}

/// agent-sandbox §4.3: an evicted environment counts until it is gone. The
/// call it made room for gives up meanwhile, and its sandbox is released: the
/// room goes to no other call before the teardown ends.
#[test]
fn an_evicted_environment_counts_until_its_teardown_ends() {
    let (admission, _) = reporting(1);
    let (a, gone) = slow(&admission, "a");
    let (b, _) = tenant(&admission, "b");
    let (c, _) = tenant(&admission, "c");
    let (d, _) = tenant(&admission, "d");
    drop(a.enter(Tier::Native, 1).now_or_never().unwrap().unwrap());

    let mut gives_up = b.enter(Tier::Native, 1);
    assert!(poll(&mut gives_up).is_pending(), "`a` is torn down first");
    drop(gives_up);
    assert_eq!(admission.used(), 1, "`a` still runs");

    let mut released = c.enter(Tier::Native, 1);
    assert!(poll(&mut released).is_pending());
    c.vacate();
    assert_eq!(admission.used(), 1, "`a` still runs");

    let mut granted = d.enter(Tier::Native, 1);
    assert!(poll(&mut granted).is_pending());
    gone.send(()).unwrap();
    assert!(matches!(poll(&mut granted), Poll::Ready(Ok(Some(_)))));
    assert!(matches!(poll(&mut released), Poll::Ready(Err(_))));
    assert_eq!(admission.used(), 1);
    d.vacate();
    assert_eq!(admission.used(), 0);
}

/// agent-sandbox §4.3: every call of the tenant the room went to waits for the
/// teardown, and what the evicted environment weighed beyond the new one is
/// room only once it is gone.
#[test]
fn no_call_starts_before_what_made_its_room_is_gone() {
    let (admission, _) = reporting(3);
    let (a, gone) = slow(&admission, "a");
    let (b, _) = tenant(&admission, "b");
    let (c, _) = tenant(&admission, "c");
    drop(a.enter(Tier::Native, 3).now_or_never().unwrap().unwrap());

    let mut first = b.admit(Tier::Native, 1);
    let mut second = b.admit(Tier::Native, 1);
    let mut other = c.enter(Tier::Native, 2);
    assert!(poll(&mut first).is_pending());
    assert!(poll(&mut second).is_pending(), "the lease is not ready");
    assert!(poll(&mut other).is_pending(), "`a` still holds it all");
    assert_eq!(admission.used(), 3);

    gone.send(()).unwrap();
    assert!(matches!(poll(&mut second), Poll::Ready(Ok(None))));
    assert!(matches!(poll(&mut first), Poll::Ready(Ok(None))));
    assert!(matches!(poll(&mut other), Poll::Ready(Ok(Some(_)))));
    assert_eq!(admission.used(), 3);
}

/// agent-sandbox §4.3: a closed tenant's waiting calls fail at once, and its
/// room stays taken until it says that its environments are gone.
#[test]
fn a_closed_tenant_keeps_its_room_until_it_is_vacated() {
    let (admission, _) = reporting(1);
    let (a, _) = tenant(&admission, "a");
    let (b, _) = tenant(&admission, "b");
    let busy = a.enter(Tier::Native, 1).now_or_never().unwrap().unwrap();
    let mut queued = a.enter(Tier::Compute, 1);
    let mut waiting = b.enter(Tier::Native, 1);
    assert!(poll(&mut queued).is_pending());
    assert!(poll(&mut waiting).is_pending());

    a.close();
    assert!(matches!(poll(&mut queued), Poll::Ready(Err(_))));
    assert!(poll(&mut waiting).is_pending(), "`a`'s call still runs");
    a.vacate();
    assert!(matches!(poll(&mut waiting), Poll::Ready(Ok(Some(_)))));
    drop(busy);
}

// -- the runtime --------------------------------------------------------------

/// A provider whose sandboxes keep `admission`, as agent-sandbox §4.3 asks:
/// each call at `Native` holds a lease of weight 1 for `delay`.
#[derive(Clone)]
struct Bounded {
    admission: Admission,
    clock: SimClock,
    delay: Duration,
    /// Per agent: calls that ran, and captures.
    ran: Arc<Mutex<BTreeMap<String, (usize, usize)>>>,
}

struct BoundedSandbox {
    tenant: Tenant,
    agent: String,
    provider: Bounded,
}

impl SandboxProvider for Bounded {
    fn open(
        &self,
        agent: &AgentId,
        _config: &SandboxConfig,
        _workspace: &Path,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        let (evict, _) = evictions();
        let sandbox = BoundedSandbox {
            tenant: self.admission.tenant(agent.clone(), evict),
            agent: agent.to_string(),
            provider: self.clone(),
        };
        Box::pin(async move { Ok(Arc::new(sandbox) as Arc<dyn Sandbox>) })
    }
}

impl Sandbox for BoundedSandbox {
    fn admit(&self, tier: Tier) -> BoxFuture<'static, Result<(), ToolError>> {
        let wait = self.tenant.admit(tier, 1);
        Box::pin(async move {
            let admitted = wait.await;
            admitted
                .map(drop)
                .map_err(|_| ToolError::Sandbox("released".into()))
        })
    }

    fn call(&self, tier: Tier, _: &str, _: Value) -> BoxFuture<'static, Result<Value, ToolError>> {
        let wait = self.tenant.enter(tier, 1);
        let (provider, agent) = (self.provider.clone(), self.agent.clone());
        Box::pin(async move {
            let _in_use = wait
                .await
                .map_err(|_| ToolError::Sandbox("released".into()))?;
            provider.ran.lock().unwrap().entry(agent).or_default().0 += 1;
            provider.clock.sleep(provider.delay).await;
            Ok(json!("ran"))
        })
    }

    fn capture(&self, read: &mut dyn FnMut()) {
        let mut ran = self.provider.ran.lock().unwrap();
        ran.entry(self.agent.clone()).or_default().1 += 1;
        drop(ran);
        read()
    }

    fn release(&self) -> BoxFuture<'static, ()> {
        self.tenant.vacate();
        Box::pin(async {})
    }
}

/// One `shell` at `Native`, under the system prompt `prompt`; an agent
/// stays awake past its run.
fn native_worker(prompt: &str) -> Kind {
    Kind::new(prompt)
        .tool("shell", "run a command", &object(), Tier::Native)
        .budget(Budget::new(10_000, 10))
        .entity(idle(AWAKE))
}

fn config(admission_timeout: Duration) -> AgentSystemConfig {
    AgentSystemConfig {
        prompt_timeout: Duration::from_secs(100_000),
        admission_timeout,
        ..AgentSystemConfig::default()
    }
}

/// agent §3.3, agent-sandbox §4.3: eight agents call at once on a node with
/// room for two environments. Every run completes, the bound holds at every
/// change, and the waiting agents were admitted as earlier ones went idle,
/// in the order they asked.
#[test]
fn a_burst_of_agents_holds_the_bound_and_every_waiter_proceeds() {
    let (admission, seen) = reporting(2);
    let probe = admission.clone();
    let ran = scenario(71, move |system| async move {
        let provider = Bounded {
            admission,
            clock: system.clock().clone(),
            delay: Duration::from_secs(20),
            ran: Arc::default(),
        };
        let model = ScriptedModel::new(|req| {
            Ok(match step(req) {
                0 => tool_call("c1", "shell", json!({})),
                _ => final_message("done"),
            })
        });
        let agent_system = AgentSystem::builder(system.clone(), &solo(native_worker("worker")))
            .config(config(Duration::from_secs(1_000)))
            .host_all(Arc::new(model), Arc::new(provider.clone()))
            .build();
        let runs = (0..8).map(|n| {
            let agent = agent_system.agent(KindId::new("worker"), AgentId::new(format!("a{n}")));
            async move {
                let agent = agent.unwrap();
                let outcome = agent.prompt(turn("t-1", "go")).await.unwrap().unwrap();
                assert_eq!(outcome.content(), "done");
                assert_eq!(outcomes(&journal(&agent).await)["c1"], Ok(json!("ran")));
            }
        });
        futures::future::join_all(runs).await;
        provider.ran.lock().unwrap().clone()
    });

    assert_eq!(ran.len(), 8);
    assert!(
        ran.values()
            .all(|&(calls, captures)| calls == 1 && captures == 1)
    );
    let events = seen.events();
    assert!(events.iter().all(|e| e.used <= 2), "{events:?}");
    assert!(
        events.iter().all(|e| e.live.values().sum::<u32>() <= 2),
        "{events:?}"
    );
    let queued = seen.agents(AdmissionChange::Queued);
    assert_eq!(queued.len(), 6, "all but two waited: {events:?}");
    let admitted = seen.agents(AdmissionChange::Admitted);
    assert_eq!(admitted.len(), 8);
    assert_eq!(&admitted[2..], &queued[..], "admitted in the order queued");
    assert_eq!(seen.agents(AdmissionChange::Evicted).len(), 6);
    assert_eq!(probe.queued(), 0);
}

/// agent §3.3: a call that finds no room within the admission timeout
/// resolves as `Overloaded`, runs nothing, captures nothing, and does not
/// fail the run; the same call made again once room frees up runs.
#[test]
fn a_wait_that_runs_out_resolves_overloaded_and_the_call_can_be_made_again() {
    let (admission, seen) = reporting(1);
    let (records, ran) = scenario(73, move |system| async move {
        let provider = Bounded {
            admission,
            clock: system.clock().clone(),
            delay: Duration::from_secs(50),
            ran: Arc::default(),
        };
        let model = ScriptedModel::new(|req| {
            Ok(match step(req) {
                0 => tool_call("c1", "shell", json!({})),
                1 if req.system_prompt == "worker" => final_message("done"),
                // The second agent makes its call again.
                1 => tool_call("c2", "shell", json!({})),
                _ => final_message("done"),
            })
        });
        let kinds =
            solo(native_worker("worker")).register(KindId::new("retrier"), native_worker("retry"));
        let agent_system = AgentSystem::builder(system.clone(), &kinds)
            .config(config(Duration::from_secs(30)))
            .host_all(Arc::new(model), Arc::new(provider.clone()))
            .build();
        let holder = agent_system.agent(KindId::new("worker"), AgentId::new("holder"));
        let waiter = agent_system.agent(KindId::new("retrier"), AgentId::new("waiter"));
        let (holder, waiter) = (holder.unwrap(), waiter.unwrap());
        let holding = holder.prompt(turn("t-1", "go"));
        let waiting = async {
            // After the holder's call took the room.
            system.clock().sleep(Duration::from_secs(5)).await;
            waiter.prompt(turn("t-1", "go")).await
        };
        let (held, waited) = futures::join!(holding, waiting);
        assert_eq!(held.unwrap().unwrap().content(), "done");
        assert_eq!(waited.unwrap().unwrap().content(), "done");
        let ran = provider.ran.lock().unwrap().clone();
        (journal(&waiter).await, ran)
    });

    let outcomes = outcomes(&records);
    assert_eq!(
        outcomes["c1"],
        Err(ToolError::Overloaded { tier: Tier::Native })
    );
    assert_eq!(outcomes["c2"], Ok(json!("ran")));
    assert_eq!(ran["waiter"], (1, 1), "only `c2` ran, and only it captured");
    // Intent before effect: the tier was acquired before the first wait.
    let tier = records
        .iter()
        .position(|r| matches!(r, RecordBody::TierAcquired { .. }));
    let first = records
        .iter()
        .position(|r| matches!(r, RecordBody::ToolOutcome { .. }));
    assert!(tier < first, "{:?}", shape(&records));
    assert_eq!(seen.agents(AdmissionChange::Abandoned), vec!["waiter"]);
}
