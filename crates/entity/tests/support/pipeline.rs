//! The steps-facet `Pipeline` (facets §5.6), generic over the hosting system:
//! fetch, an optional durable sleep, double, then `Finished`.
//!
//! Two choices make the memo's write-once property observable. Each effect
//! launch returns a fresh ordinal from [`Effects`], so an overwritten memo reads
//! differently from a kept one; and the workflow drives itself from
//! `on_activate`, so no call has to succeed before its first commit.
//! [`LaunchGuard`] is per activation, so a re-activation may re-launch an
//! unresolved step; write-once, not launch-once, is the property.

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_core::Manifest;
use actor_core::Message;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntitySystem;
use entity::facet::Alarm;
use entity::facet::LaunchGuard;
use entity::facet::StepDone;
use entity::facet::StepId;
use entity::facet::Steps;
use entity::facet::complete_step;
use serde::Deserialize;
use serde::Serialize;

pub const PIPELINE_TYPE: &str = "test.Pipeline";

/// The memoized effect the write-once check reads.
pub const STEP_FETCH: StepId = 0;
/// The sleep gate `on_alarm` records.
pub const STEP_WOKE: StepId = 1;
/// A second effect, over the fetched value.
pub const STEP_DOUBLE: StepId = 2;

/// One run's launches. Reset per run, not summed over a sweep, so the ordinals
/// are a function of the seed alone and a replay hands out the same values.
#[derive(Default)]
struct Runs {
    next: u32,
    launched: BTreeMap<(String, StepId), u32>,
}

/// The effect side of every [`Pipeline`] activation, shared through the factory
/// so it outlives re-activation and spans the cluster.
#[derive(Clone, Default)]
pub struct Effects {
    runs: Arc<Mutex<Runs>>,
    fail_next_fetch: Arc<AtomicBool>,
}

impl Effects {
    /// Forget the previous run, before any entity is touched.
    pub fn reset(&self) {
        let mut runs = self.runs.lock().expect("effects mutex poisoned");
        runs.next = 0;
        runs.launched.clear();
    }

    /// Record a launch and return its value: an ordinal unique in the run.
    fn launch(&self, key: &str, step: StepId) -> u32 {
        let mut runs = self.runs.lock().expect("effects mutex poisoned");
        runs.next += 1;
        *runs.launched.entry((key.to_string(), step)).or_default() += 1;
        runs.next
    }

    /// How many times `key` launched `step` this run; more than once is a re-launch.
    pub fn launches(&self, key: &str, step: StepId) -> u32 {
        self.runs
            .lock()
            .expect("effects mutex poisoned")
            .launched
            .get(&(key.to_string(), step))
            .copied()
            .unwrap_or(0)
    }

    /// The keys that launched `step` more than once this run.
    pub fn relaunched(&self, step: StepId) -> Vec<String> {
        self.runs
            .lock()
            .expect("effects mutex poisoned")
            .launched
            .iter()
            .filter(|((_, s), n)| *s == step && **n > 1)
            .map(|((key, _), _)| key.clone())
            .collect()
    }

    /// Fail the next `fetch` launch without a result, the core of a `retry` step.
    pub fn fail_next_fetch(&self) {
        self.fail_next_fetch.store(true, Ordering::SeqCst);
    }
}

/// How one hosting of the pipeline is shaped.
#[derive(Clone, Copy)]
pub struct PipelineConfig {
    /// The durable sleep between the effects. The sweep takes `None`: an alarm
    /// driver never quiesces, and the memo is decided by `fetch`'s first commit.
    pub sleep: Option<Duration>,
    /// Whether the entity may hibernate with a step in flight. With an
    /// `effect_latency`, this lets the workload itself interrupt `fetch` and
    /// force a re-launch with a different value, rather than wait on the nemesis.
    pub hibernate_mid_workflow: bool,
    /// How long an effect takes to `tell` its result back. Without it the result
    /// is in the mailbox before any re-activation, so nothing re-launches.
    pub effect_latency: Option<Duration>,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        PipelineConfig {
            sleep: Some(Duration::from_millis(50)),
            hibernate_mid_workflow: false,
            effect_latency: None,
        }
    }
}

pub struct Pipeline<S> {
    fx: Effects,
    cfg: PipelineConfig,
    eph: Mutex<Ephemeral>,
    _system: PhantomData<fn() -> S>,
}

impl<S> Pipeline<S> {
    /// The factory a host is built with.
    pub fn factory(fx: Effects, cfg: PipelineConfig) -> Arc<dyn Fn() -> Pipeline<S> + Send + Sync> {
        Arc::new(move || Pipeline {
            fx: fx.clone(),
            cfg,
            eph: Mutex::new(Ephemeral::default()),
            _system: PhantomData,
        })
    }
}

#[derive(Default)]
struct Ephemeral {
    guard: LaunchGuard,
}

#[derive(Default, Serialize, Deserialize)]
pub struct PipelineState {
    /// The doubled value, once the workflow ran to completion.
    pub finished: Option<u32>,
}

#[derive(Serialize, Deserialize)]
pub enum PipelineEvent {
    Finished(u32),
}

impl<S: EntitySystem> Pipeline<S> {
    fn schedule_drive(&self, ctx: &EntityCtx<Self>) {
        let this = ctx.this();
        ctx.system().launch(Box::pin(async move {
            let _ = this.tell(Drive).await;
        }));
    }

    /// The re-entrant body (facets §5.6): resolve done steps from the memo and
    /// drive the first incomplete one.
    fn drive(&self, state: &PipelineState, ctx: &EntityCtx<Self>) -> Vec<PipelineEvent> {
        if state.finished.is_some() {
            return Vec::new();
        }
        let wf = ctx.steps();
        let fetched: Option<u32> = wf.result(STEP_FETCH).expect("decode");
        let Some(fetched) = fetched else {
            self.launch_fetch(ctx);
            return Vec::new();
        };
        if let Some(after) = self.cfg.sleep
            && !wf.is_done(STEP_WOKE)
        {
            if ctx.alarm().pending().is_none() {
                ctx.alarm().set_after(after);
            }
            return Vec::new();
        }
        // Derived, not fresh: `finished` can only be twice the memo FETCH kept.
        let doubled: Option<u32> = wf.result(STEP_DOUBLE).expect("decode");
        let Some(doubled) = doubled else {
            self.launch_double(ctx, fetched);
            return Vec::new();
        };

        vec![PipelineEvent::Finished(doubled)]
    }

    fn launch_fetch(&self, ctx: &EntityCtx<Self>) {
        if !self.eph.lock().unwrap().guard.claim(STEP_FETCH) {
            return;
        }
        if self.fx.fail_next_fetch.swap(false, Ordering::SeqCst) {
            let this = ctx.this();
            ctx.system().launch(Box::pin(async move {
                let _ = this.tell(Retry { id: STEP_FETCH }).await;
            }));
            return;
        }
        let value = self.fx.launch(ctx.name().key(), STEP_FETCH);
        self.run_effect(ctx, StepDone::new(STEP_FETCH, &value));
    }

    fn launch_double(&self, ctx: &EntityCtx<Self>, value: u32) {
        if !self.eph.lock().unwrap().guard.claim(STEP_DOUBLE) {
            return;
        }
        self.fx.launch(ctx.name().key(), STEP_DOUBLE);
        self.run_effect(ctx, StepDone::new(STEP_DOUBLE, &(value * 2)));
    }

    /// The off-command half of a step (facets §5.6). A refused `tell` is a step
    /// that did not resolve, which the next drive re-launches.
    fn run_effect(&self, ctx: &EntityCtx<Self>, done: StepDone) {
        let this = ctx.this();
        let system = ctx.system().clone();
        let latency = self.cfg.effect_latency;
        ctx.system().launch(Box::pin(async move {
            if let Some(latency) = latency {
                system.sleep(latency).await;
            }
            let _ = this.tell(done).await;
        }));
    }
}

impl<S: EntitySystem> Entity for Pipeline<S> {
    type System = S;
    type State = PipelineState;
    type Event = PipelineEvent;
    type Facets = (Steps, Alarm);
    const ENTITY_TYPE: &'static str = PIPELINE_TYPE;

    fn apply(state: &mut PipelineState, event: &PipelineEvent) {
        match event {
            PipelineEvent::Finished(v) => state.finished = Some(*v),
        }
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Drive>();
        r.accept::<StepDone>();
        r.accept::<Retry>();
        r.accept::<Read>();
        r.accept::<ReadMemo>();
    }

    async fn on_activate(&mut self, ctx: &EntityCtx<Self>) -> Result<(), actor_core::BoxError> {
        self.eph.lock().unwrap().guard.reset();
        // Regression: with no command stage armed, this read must answer from the
        // committed form rather than panic (facets §5.6).
        let _ = ctx.steps().is_done(STEP_FETCH);
        self.schedule_drive(ctx);
        Ok(())
    }

    async fn on_alarm(&self, _state: &PipelineState, ctx: &EntityCtx<Self>) -> Vec<PipelineEvent> {
        ctx.steps().record(STEP_WOKE, &());
        self.schedule_drive(ctx);
        Vec::new()
    }

    fn can_hibernate(&self, state: &PipelineState) -> bool {
        self.cfg.hibernate_mid_workflow || state.finished.is_some()
    }
}

/// Re-run the workflow body.
#[derive(Clone, Serialize, Deserialize)]
pub struct Drive;
impl Message for Drive {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.pipeline.Drive");
}
impl<S: EntitySystem> EntityHandler<Drive> for Pipeline<S> {
    async fn handle(
        &self,
        state: &PipelineState,
        _m: Drive,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<PipelineEvent>, ()) {
        (self.drive(state, ctx), ())
    }
}

impl<S: EntitySystem> EntityHandler<StepDone> for Pipeline<S> {
    async fn handle(
        &self,
        _s: &PipelineState,
        msg: StepDone,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<PipelineEvent>, ()) {
        // The write-once gate: a step already recorded keeps its result.
        let events = complete_step(ctx, msg);
        self.schedule_drive(ctx);
        (events, ())
    }
}

/// A step's effect failed: forget the launch claims so the next drive re-launches
/// it. Only the failed step can be in flight, so a full reset is targeted.
#[derive(Clone, Serialize, Deserialize)]
pub struct Retry {
    pub id: StepId,
}
impl Message for Retry {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.pipeline.Retry");
}
impl<S: EntitySystem> EntityHandler<Retry> for Pipeline<S> {
    async fn handle(
        &self,
        _s: &PipelineState,
        _msg: Retry,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<PipelineEvent>, ()) {
        self.eph.lock().unwrap().guard.reset();
        self.schedule_drive(ctx);
        (vec![], ())
    }
}

/// The workflow's terminal value, or `None` while it is still running.
#[derive(Clone, Serialize, Deserialize)]
pub struct Read;
impl Message for Read {
    type Reply = Option<u32>;
    const MANIFEST: Manifest = Manifest::new("test.pipeline.Read");
}
impl<S: EntitySystem> EntityHandler<Read> for Pipeline<S> {
    async fn handle(
        &self,
        state: &PipelineState,
        _m: Read,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<PipelineEvent>, Option<u32>) {
        (vec![], state.finished)
    }
}

/// What the memo holds for [`STEP_FETCH`]: two reads that answer `Some` must
/// answer the same `Some`.
#[derive(Clone, Serialize, Deserialize)]
pub struct ReadMemo;
impl Message for ReadMemo {
    type Reply = Option<u32>;
    const MANIFEST: Manifest = Manifest::new("test.pipeline.ReadMemo");
}
impl<S: EntitySystem> EntityHandler<ReadMemo> for Pipeline<S> {
    async fn handle(
        &self,
        _s: &PipelineState,
        _m: ReadMemo,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<PipelineEvent>, Option<u32>) {
        let memo: Option<u32> = ctx.steps().result(STEP_FETCH).expect("decode");
        (vec![], memo)
    }
}
