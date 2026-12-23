//! The queue on its own, then a burst of agents through the runtime and a
//! provider that keeps the bound, under the simulator (agent-sandbox §4.3; S6).

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use actor::Clock;
use actor::LocalConfig;
use actor::LocalSystem;
use actor_simulation::SimClock;
use actor_simulation::Simulation;
use agent::Admitted;
use agent::AgentSystem;
use agent::AgentSystemConfig;
use agent::Files;
use agent::Kind;
use agent::KindId;
use agent::Kinds;
use agent::Model;
use agent::ModelError;
use agent::ModelRequest;
use agent::ModelResponse;
use agent::Sandbox;
use agent::SandboxConfig;
use agent::SandboxError;
use agent::SandboxProvider;
use agent::ToolBody;
use agent::ToolCall;
use agent::ToolError;
use agent::TranscriptEntry;
use agent::Turn;
use agent::TurnId;
use agent::Usage;
use futures::task::noop_waker;
use serde_json::Value;
use serde_json::json;

use super::*;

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

/// agent-sandbox §4.3: an idle lease is evicted for the head, least recently
/// used first, and only as many as make room.
#[test]
fn the_least_recently_used_idle_environment_is_evicted_first() {
    let (admission, seen) = reporting(2);
    let (a, a_evicted) = tenant(&admission, "a");
    let (b, b_evicted) = tenant(&admission, "b");
    let (c, _) = tenant(&admission, "c");
    let held = |t: &Tenant| t.admit(Tier::Native, 1).now_or_never().unwrap().unwrap();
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

/// agent-sandbox §4.3: a busy lease is not evicted, and a waiter is granted
/// once one goes idle.
#[test]
fn a_busy_environment_is_not_evicted() {
    let (admission, seen) = reporting(2);
    let (a, a_evicted) = tenant(&admission, "a");
    let (b, b_evicted) = tenant(&admission, "b");
    let (c, _) = tenant(&admission, "c");
    let busy = a.admit(Tier::Native, 1).now_or_never().unwrap().unwrap();
    let b_busy = b.admit(Tier::Native, 1).now_or_never().unwrap().unwrap();

    let mut waiting = c.admit(Tier::Native, 1);
    assert!(poll(&mut waiting).is_pending());
    assert_eq!(admission.queued(), 1);
    assert_eq!(seen.agents(AdmissionChange::Queued), vec!["c"]);

    // `b`'s call ends, and its idle lease is evicted at once for `c`.
    drop(b_busy);
    let Poll::Ready(Ok(in_use)) = poll(&mut waiting) else {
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
    let a_busy = a.admit(Tier::Native, 3).now_or_never().unwrap().unwrap();
    let mut heavy = b.admit(Tier::Native, 3);
    let mut light = c.admit(Tier::Compute, 1);
    assert!(poll(&mut heavy).is_pending());
    assert!(poll(&mut light).is_pending(), "fits, but waits its turn");
    // `a`'s second call at its tier joins its lease at once.
    let a_again = a.admit(Tier::Native, 3).now_or_never().unwrap().unwrap();
    drop((a_busy, a_again));
    assert!(matches!(poll(&mut heavy), Poll::Ready(Ok(_))));
    assert!(matches!(poll(&mut light), Poll::Ready(Ok(_))));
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
    let a_busy = a.admit(Tier::Native, 1).now_or_never().unwrap().unwrap();
    let mut b_waits = b.admit(Tier::Native, 1);
    let mut c_waits = c.admit(Tier::Native, 1);
    assert!(poll(&mut b_waits).is_pending());
    assert!(poll(&mut c_waits).is_pending());

    drop(b_waits);
    assert_eq!(admission.queued(), 1);
    assert_eq!(seen.agents(AdmissionChange::Abandoned), vec!["b"]);

    // `a` releases with its call still running: the room is `c`'s.
    a.vacate();
    let Poll::Ready(Ok(c_busy)) = poll(&mut c_waits) else {
        panic!("the room went to `c`");
    };
    assert_eq!(seen.agents(AdmissionChange::Released), vec!["a"]);
    drop(a_busy);
    assert!(
        a.admit(Tier::Native, 1).now_or_never().unwrap().is_err(),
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
    drop(a.admit(Tier::Native, 1).now_or_never().unwrap().unwrap());

    let mut gives_up = b.admit(Tier::Native, 1);
    assert!(poll(&mut gives_up).is_pending(), "`a` is torn down first");
    drop(gives_up);
    assert_eq!(admission.used(), 1, "`a` still runs");

    let mut released = c.admit(Tier::Native, 1);
    assert!(poll(&mut released).is_pending());
    c.vacate();
    assert_eq!(admission.used(), 1, "`a` still runs");

    let mut granted = d.admit(Tier::Native, 1);
    assert!(poll(&mut granted).is_pending());
    gone.send(()).unwrap();
    assert!(matches!(poll(&mut granted), Poll::Ready(Ok(_))));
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
    drop(a.admit(Tier::Native, 3).now_or_never().unwrap().unwrap());

    let mut first = b.admit(Tier::Native, 1);
    let mut second = b.admit(Tier::Native, 1);
    let mut other = c.admit(Tier::Native, 2);
    assert!(poll(&mut first).is_pending());
    assert!(poll(&mut second).is_pending(), "the lease is not ready");
    assert!(poll(&mut other).is_pending(), "`a` still holds it all");
    assert_eq!(admission.used(), 3);

    gone.send(()).unwrap();
    assert!(matches!(poll(&mut second), Poll::Ready(Ok(_))));
    assert!(matches!(poll(&mut first), Poll::Ready(Ok(_))));
    assert!(matches!(poll(&mut other), Poll::Ready(Ok(_))));
    assert_eq!(admission.used(), 3);
}

/// agent-sandbox §4.3: a closed tenant's waiting calls fail at once, and its
/// room stays taken until it says that its environments are gone.
#[test]
fn a_closed_tenant_keeps_its_room_until_it_is_vacated() {
    let (admission, _) = reporting(1);
    let (a, _) = tenant(&admission, "a");
    let (b, _) = tenant(&admission, "b");
    let busy = a.admit(Tier::Native, 1).now_or_never().unwrap().unwrap();
    let mut queued = a.admit(Tier::Compute, 1);
    let mut waiting = b.admit(Tier::Native, 1);
    assert!(poll(&mut queued).is_pending());
    assert!(poll(&mut waiting).is_pending());

    a.close();
    assert!(matches!(poll(&mut queued), Poll::Ready(Err(_))));
    assert!(poll(&mut waiting).is_pending(), "`a`'s call still runs");
    a.vacate();
    assert!(matches!(poll(&mut waiting), Poll::Ready(Ok(_))));
    drop(busy);
}

// -- the runtime --------------------------------------------------------------

/// A provider whose sandboxes keep `admission`: each call holds a lease of
/// weight 1 for `delay`.
#[derive(Clone)]
struct Bounded {
    admission: Admission,
    clock: SimClock,
    delay: Duration,
    ran: Arc<AtomicUsize>,
}

struct BoundedSandbox {
    tenant: Tenant,
    provider: Bounded,
}

impl SandboxProvider for Bounded {
    fn open(
        &self,
        agent: &AgentId,
        _: &SandboxConfig,
        _: Arc<Files>,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>> {
        let (evict, _) = evictions();
        let sandbox = BoundedSandbox {
            tenant: self.admission.tenant(agent.clone(), evict),
            provider: self.clone(),
        };
        Box::pin(async move { Ok(Arc::new(sandbox) as Arc<dyn Sandbox>) })
    }
}

impl Sandbox for BoundedSandbox {
    fn admit(
        &self,
        tier: Tier,
        _: &str,
        _: Value,
    ) -> BoxFuture<'static, Result<Admitted, ToolError>> {
        let (wait, provider) = (self.tenant.admit(tier, 1), self.provider.clone());
        Box::pin(async move {
            let in_use = wait
                .await
                .map_err(|Closed| ToolError::Sandbox("released".into()))?;
            let call = async move {
                let _in_use = in_use;
                provider.ran.fetch_add(1, Ordering::SeqCst);
                provider.clock.sleep(provider.delay).await;
                Ok(json!("ran"))
            };
            Ok(Box::pin(call) as Admitted)
        })
    }

    fn release(&self) -> BoxFuture<'static, ()> {
        self.tenant.vacate();
        Box::pin(async {})
    }
}

/// One `shell` call, then an answer that says how it came out.
struct OneCall;

impl Model for OneCall {
    fn complete(&self, req: ModelRequest) -> BoxFuture<'static, Result<ModelResponse, ModelError>> {
        let (content, calls) = match req.transcript.last() {
            Some(TranscriptEntry::ToolOutcome { outcome, .. }) => (format!("{outcome:?}"), vec![]),
            _ => {
                let call = ToolCall {
                    id: agent::CallId::new("c1"),
                    name: "shell".to_string(),
                    input: json!({}),
                };
                (String::new(), vec![call])
            }
        };
        let usage = Usage {
            input_tokens: 1,
            cached_input_tokens: 0,
            output_tokens: 1,
        };
        Box::pin(async move {
            Ok(ModelResponse {
                content,
                calls,
                usage,
                provider_data: None,
            })
        })
    }
}

/// agent §3.3, agent-sandbox §4.3: eight agents call at once on a node with
/// room for two environments. Every run completes, the bound holds at every
/// change, and the waiting agents were admitted as earlier ones went idle,
/// in the order they asked.
#[test]
fn a_burst_of_agents_holds_the_bound_and_every_waiter_proceeds() {
    let (admission, seen) = reporting(2);
    let sim = Simulation::new(71);
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig::default(),
    );
    let ran = Arc::new(AtomicUsize::new(0));
    let provider = Bounded {
        admission: admission.clone(),
        clock: sim.clock(),
        delay: Duration::from_secs(20),
        ran: Arc::clone(&ran),
    };
    let shell = ToolBody::Sandboxed(Tier::Native);
    let kind = Kind::new("worker").tool("shell", "run a command", &json!({}), shell);
    let kinds = Kinds::new().register(KindId::new("worker"), kind);
    let config = AgentSystemConfig {
        prompt_timeout: Duration::from_secs(100_000),
        admission_timeout: Duration::from_secs(1_000),
        ..AgentSystemConfig::default()
    };
    let agents = AgentSystem::builder(system, &kinds)
        .config(config)
        .host_all(Arc::new(OneCall), Some(Arc::new(provider)))
        .build();
    sim.block_on(async move {
        let runs = (0..8).map(|n| {
            let agent = agents.agent(KindId::new("worker"), AgentId::new(format!("a{n}")));
            async move {
                let turn = Turn::new(TurnId::new("t-1"), "go");
                let outcome = agent.unwrap().prompt(turn).await.unwrap().unwrap();
                assert_eq!(outcome.content(), r#"Ok(String("ran"))"#);
            }
        });
        futures::future::join_all(runs).await;
    });

    assert_eq!(ran.load(Ordering::SeqCst), 8);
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
    assert_eq!(admission.queued(), 0);
}
