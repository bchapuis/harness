//! What an agent journals, and the fold of it (agent §2, §4.1, §9.2).
//!
//! Every `Serialize` type here is durable, in a journal or in a snapshot, so
//! its fields and their order are a format. So are the two digests and the
//! child derivation.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde_json::Value;

use crate::model::ModelError;
use crate::model::ToolCall;
use crate::sandbox::Tier;
use crate::sandbox::ToolError;

macro_rules! id_string {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
        pub struct $name(String);

        impl $name {
            pub fn new(id: impl Into<String>) -> $name {
                $name(id.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

id_string! {
    /// An agent's application-chosen identity: its entity key (§2).
    AgentId
}
id_string! {
    /// One turn and the run it triggers: the caller's idempotency key (§4.3).
    TurnId
}
id_string! {
    /// One tool call, unique within its run (§2): the model's id, or one the
    /// runtime assigned.
    CallId
}
id_string! {
    /// A kind's name: its agents' entity type (§2).
    KindId
}

/// A run's limit on model tokens, input plus output, and on steps (§8.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Budget {
    pub tokens: u64,
    pub steps: u32,
}

impl Budget {
    pub const fn new(tokens: u64, steps: u32) -> Budget {
        Budget { tokens, steps }
    }
}

/// The usage a model reports for one call (§3.1): all a budget counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    /// The whole request's input: what the provider read from its cache, what
    /// it wrote there, and the rest.
    pub input_tokens: u64,
    /// The part of `input_tokens` the provider read from its cache. What it
    /// wrote there is not in it.
    pub cached_input_tokens: u64,
    pub output_tokens: u64,
}

impl Usage {
    /// Cached input is part of the input, so it is not added again.
    pub fn total(&self) -> u64 {
        self.input_tokens.saturating_add(self.output_tokens)
    }
}

/// A live run's spend (§8.1): its journaled model calls, and the budgets
/// carved for its children.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Spend {
    pub own_tokens: u64,
    pub carved_tokens: u64,
    pub own_steps: u32,
    pub carved_steps: u32,
}

impl Spend {
    pub fn tokens(&self) -> u64 {
        self.own_tokens.saturating_add(self.carved_tokens)
    }

    pub fn remaining_tokens(&self, budget: &Budget) -> u64 {
        budget.tokens.saturating_sub(self.tokens())
    }

    fn remaining_steps(&self, budget: &Budget) -> u32 {
        budget
            .steps
            .saturating_sub(self.own_steps.saturating_add(self.carved_steps))
    }

    /// Whether another model call may be issued (§8.1 item 2). The floor
    /// keeps a run from paying a full input for a near-empty output.
    pub fn allows_call(&self, budget: &Budget, floor: u64) -> bool {
        self.remaining_tokens(budget) > floor && self.remaining_steps(budget) > 0
    }

    /// Take a child's budget out of what the parent has left (§8.1 item 3).
    /// `delegations` counts the ones still to carve, this one included: each
    /// gets at most an equal share, and one more share stays with the parent,
    /// which has yet to read their answers.
    pub fn carve(&mut self, budget: &Budget, requested: Budget, delegations: u32) -> Budget {
        let shares = delegations.saturating_add(1);
        let carved = Budget {
            tokens: requested
                .tokens
                .min(self.remaining_tokens(budget) / u64::from(shares)),
            steps: requested.steps.min(self.remaining_steps(budget) / shares),
        };
        self.reserve(&carved);
        carved
    }

    fn reserve(&mut self, carved: &Budget) {
        self.carved_tokens = self.carved_tokens.saturating_add(carved.tokens);
        self.carved_steps = self.carved_steps.saturating_add(carved.steps);
    }
}

/// One submitted input (§2). `budget` is compared literally on a
/// re-submission (§4.3): `None` differs from the kind's default spelled out.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Turn {
    pub id: TurnId,
    pub content: String,
    #[serde(default)]
    pub budget: Option<Budget>,
}

impl Turn {
    pub fn new(id: TurnId, content: impl Into<String>) -> Turn {
        Turn {
            id,
            content: content.into(),
            budget: None,
        }
    }

    pub fn budget(mut self, budget: Budget) -> Turn {
        self.budget = Some(budget);
        self
    }
}

/// A delegated agent's parent agent and turn, and its tree's root (§2,
/// §7). Nothing routes or folds on it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lineage {
    pub agent: AgentId,
    pub turn: TurnId,
    pub root: AgentId,
}

/// A run's final assistant message and its journaled token spend (§2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Completion {
    content: String,
    tokens: u64,
}

impl Completion {
    pub fn new(content: impl Into<String>, tokens: u64) -> Completion {
        Completion {
            content: content.into(),
            tokens,
        }
    }

    pub fn content(&self) -> &str {
        &self.content
    }

    pub fn tokens(&self) -> u64 {
        self.tokens
    }
}

/// How a run ends other than by completing (§2). A failing tool is not here:
/// it is a transcript value (§5.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunError {
    BudgetExhausted,
    Canceled,
    Model(ModelError),
    /// The agent was deleted (§4.5): what every turn of it reads as from then
    /// on.
    Deleted,
}

// Journaled inside a parent's `ToolError::Delegation`, so the text is a format.
impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunError::BudgetExhausted => f.write_str("budget exhausted"),
            RunError::Canceled => f.write_str("canceled"),
            RunError::Model(e) => write!(f, "model failure: {e}"),
            RunError::Deleted => f.write_str("agent deleted"),
        }
    }
}

pub type RunOutcome = Result<Completion, RunError>;

/// One journal record (§2). `at_nanos` is the writing leader's clock reading,
/// which the fold never reads (§4.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub at_nanos: u64,
    pub body: RecordBody,
}

/// The record kinds (§9.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RecordBody {
    AgentCreated {
        kind: KindId,
        digest: u64,
        parent: Option<Lineage>,
        root: AgentId,
    },
    /// `budget` is resolved here, so replay never reads the kind's current
    /// default; `explicit` says whether the caller stated it (§4.3).
    TurnSubmitted {
        turn: TurnId,
        content: String,
        budget: Budget,
        explicit: bool,
    },
    RunStarted {
        turn: TurnId,
    },
    ModelResponse {
        turn: TurnId,
        content: String,
        calls: Vec<ToolCall>,
        usage: Usage,
        /// [`ModelResponse::provider_data`](crate::ModelResponse::provider_data).
        provider_data: Option<String>,
    },
    ToolOutcome {
        turn: TurnId,
        call: CallId,
        #[serde(with = "crate::json::outcome")]
        outcome: Result<Value, ToolError>,
    },
    ChildRun {
        turn: TurnId,
        call: CallId,
        child_kind: KindId,
        child_agent: AgentId,
        child_turn: TurnId,
        budget: Budget,
    },
    WorkspaceReset,
    TierAcquired {
        turn: TurnId,
        tier: Tier,
    },
    RunEnded {
        turn: TurnId,
        outcome: RunOutcome,
    },
    CancelDelivered {
        turn: TurnId,
        call: CallId,
    },
    AgentArchived,
    AgentUnarchived,
    /// Always the last record but for the `DeleteDelivered` of each child
    /// (§4.5).
    AgentDeleted,
    DeleteDelivered {
        child: AgentId,
    },
}

/// The workspace-reset notice a model renders for `TranscriptEntry::WorkspaceReset`
/// (§9.3).
pub const WORKSPACE_RESET_NOTICE: &str = "[agent] The workspace was reset: files, processes, \
                                          and servers from earlier in this conversation no \
                                          longer exist. Re-derive anything you need before \
                                          relying on it.";

/// One transcript item (§3.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TranscriptEntry {
    User(String),
    Assistant {
        content: String,
        calls: Vec<ToolCall>,
        /// As the model returned it
        /// ([`ModelResponse::provider_data`](crate::ModelResponse::provider_data)).
        provider_data: Option<String>,
    },
    ToolOutcome {
        call: CallId,
        #[serde(with = "crate::json::outcome")]
        outcome: Result<Value, ToolError>,
    },
    WorkspaceReset,
}

/// FNV-1a 64. Kind digests are journaled and compared across the cluster, so
/// the algorithm is fixed. It guards against accident, never against intent
/// (§11).
pub(crate) fn content_digest(content: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in content.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Append `field` to a canonical form as `len:field`, so no two field lists
/// read the same. Bare concatenation would read `ab` then `c` as `a` then
/// `bc`.
pub(crate) fn frame_field(canon: &mut String, field: &str) {
    canon.push_str(&field.len().to_string());
    canon.push(':');
    canon.push_str(field);
}

/// What a re-submission must match (§4.3): the content and the literal
/// budget.
pub(crate) fn turn_digest(content: &str, budget: Option<Budget>) -> u64 {
    let mut canon = String::new();
    let mut frame = |field: &str| frame_field(&mut canon, field);
    frame(content);
    match budget {
        None => frame("none"),
        Some(budget) => {
            frame("some");
            frame(&budget.tokens.to_string());
            frame(&budget.steps.to_string());
        }
    }
    content_digest(&canon)
}

/// A delegation's child agent and turn ids (§7). Each part is framed, so
/// distinct triples derive distinct ids even from ids that contain `/`.
pub(crate) fn derive_child(parent: &AgentId, turn: &TurnId, call: &CallId) -> (AgentId, TurnId) {
    let join = |parts: &[&str]| {
        let mut out = String::new();
        for (i, part) in parts.iter().enumerate() {
            if i > 0 {
                out.push('/');
            }
            frame_field(&mut out, part);
        }
        out
    };
    (
        AgentId::new(join(&[parent.as_str(), turn.as_str(), call.as_str()])),
        TurnId::new(join(&[turn.as_str(), call.as_str()])),
    )
}

/// The digest of a turn that ended before it was submitted (§8.2 item 1): there
/// is no content to compare, so every submit of it matches.
pub(crate) const NEVER_SUBMITTED: u64 = 0;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct TurnFacts {
    /// The [`turn_digest`] of the submitted turn, or [`NEVER_SUBMITTED`].
    pub turn_digest: u64,
    /// `None` while the turn is queued or running.
    pub outcome: Option<RunOutcome>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct QueuedTurn {
    pub turn: TurnId,
    pub content: String,
    pub budget: Budget,
}

/// A call journaled without its outcome.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct UnansweredCall {
    pub name: String,
    #[serde(with = "crate::json::value")]
    pub input: Value,
    /// Set once the delegation's `ChildRun` commits.
    pub child: Option<DelegationTarget>,
}

/// A journaled delegation's target: enough to address and cancel it.
#[derive(Clone, Serialize, Deserialize)]
pub struct DelegationTarget {
    pub kind: KindId,
    pub agent: AgentId,
    pub turn: TurnId,
    pub budget: Budget,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct LiveRun {
    pub turn: TurnId,
    pub budget: Budget,
    pub spend: Spend,
    /// Empty when the next effect is a model call.
    pub unanswered: BTreeMap<CallId, UnansweredCall>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Created {
    pub kind: KindId,
    pub digest: u64,
    pub parent: Option<Lineage>,
    pub root: AgentId,
}

/// The fold of a journal prefix (§4.1).
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct AgentState {
    pub(crate) created: Option<Created>,
    /// Shared with each model request, so building one copies a pointer.
    #[serde(serialize_with = "ser_arc", deserialize_with = "de_arc")]
    pub(crate) transcript: Arc<Vec<TranscriptEntry>>,
    pub(crate) turns: BTreeMap<TurnId, TurnFacts>,
    /// Accepted turns not yet started, in acceptance order.
    pub(crate) queue: VecDeque<QueuedTurn>,
    pub(crate) live: Option<LiveRun>,
    /// The cancels canceled runs still owe their children (§8.2), by the
    /// delegating turn and call.
    pub(crate) cancels_owed: BTreeMap<TurnId, BTreeMap<CallId, DelegationTarget>>,
    /// Accepts no new turn (§4.5).
    pub(crate) archived: bool,
    /// Deleted (§4.5): every other field but `children` is at its default.
    pub(crate) deleted: bool,
    /// Every child a delegation named, by its kind: the deletes a deleted
    /// agent still owes (§4.5).
    pub(crate) children: BTreeMap<AgentId, KindId>,
}

// serde's own `Arc` support is behind its `rc` feature, which the workspace
// leaves off.
fn ser_arc<S: Serializer>(v: &Arc<Vec<TranscriptEntry>>, s: S) -> Result<S::Ok, S::Error> {
    v.as_slice().serialize(s)
}

fn de_arc<'de, D: Deserializer<'de>>(d: D) -> Result<Arc<Vec<TranscriptEntry>>, D::Error> {
    Vec::deserialize(d).map(Arc::new)
}

impl AgentState {
    /// Fold one record. Total: a record that fits no transition is ignored.
    pub(crate) fn apply(&mut self, record: &Record) {
        match &record.body {
            RecordBody::AgentCreated {
                kind,
                digest,
                parent,
                root,
            } => {
                self.created = Some(Created {
                    kind: kind.clone(),
                    digest: *digest,
                    parent: parent.clone(),
                    root: root.clone(),
                });
            }
            RecordBody::TurnSubmitted {
                turn,
                content,
                budget,
                explicit,
            } => {
                self.turns.insert(
                    turn.clone(),
                    TurnFacts {
                        turn_digest: turn_digest(content, explicit.then_some(*budget)),
                        outcome: None,
                    },
                );
                self.queue.push_back(QueuedTurn {
                    turn: turn.clone(),
                    content: content.clone(),
                    budget: *budget,
                });
            }
            RecordBody::RunStarted { turn } => {
                if self.live.is_none()
                    && self.queue.front().is_some_and(|q| &q.turn == turn)
                    && let Some(queued) = self.queue.pop_front()
                {
                    self.live = Some(LiveRun {
                        turn: queued.turn,
                        budget: queued.budget,
                        spend: Spend::default(),
                        unanswered: BTreeMap::new(),
                    });
                    self.push(TranscriptEntry::User(queued.content));
                }
            }
            RecordBody::ModelResponse {
                turn,
                content,
                calls,
                usage,
                provider_data,
            } => {
                let Some(live) = self.live_run(turn) else {
                    return;
                };
                let spend = &mut live.spend;
                spend.own_tokens = spend.own_tokens.saturating_add(usage.total());
                spend.own_steps = spend.own_steps.saturating_add(1);
                for call in calls {
                    live.unanswered.insert(
                        call.id.clone(),
                        UnansweredCall {
                            name: call.name.clone(),
                            input: call.input.clone(),
                            child: None,
                        },
                    );
                }
                self.push(TranscriptEntry::Assistant {
                    content: content.clone(),
                    calls: calls.clone(),
                    provider_data: provider_data.clone(),
                });
            }
            RecordBody::ToolOutcome {
                turn,
                call,
                outcome,
            } => {
                let Some(live) = self.live_run(turn) else {
                    return;
                };
                live.unanswered.remove(call);
                self.push(TranscriptEntry::ToolOutcome {
                    call: call.clone(),
                    outcome: outcome.clone(),
                });
            }
            RecordBody::ChildRun {
                turn,
                call,
                child_kind,
                child_agent,
                child_turn,
                budget,
            } => {
                let Some(live) = self.live_run(turn) else {
                    return;
                };
                live.spend.reserve(budget);
                if let Some(unanswered) = live.unanswered.get_mut(call) {
                    unanswered.child = Some(DelegationTarget {
                        kind: child_kind.clone(),
                        agent: child_agent.clone(),
                        turn: child_turn.clone(),
                        budget: *budget,
                    });
                }
                self.children
                    .insert(child_agent.clone(), child_kind.clone());
            }
            RecordBody::WorkspaceReset => self.push(TranscriptEntry::WorkspaceReset),
            // Held tiers are the activation's, never the fold's (§5.4 item 3).
            RecordBody::TierAcquired { .. } => {}
            RecordBody::RunEnded { turn, outcome } => {
                // Only a cancel ends a run over unresolved calls. The
                // transcript answers each (§3.1), and each journaled child
                // becomes an owed cancel (§8.2 item 2).
                if let Some(live) = self.live.take_if(|l| &l.turn == turn)
                    && outcome == &Err(RunError::Canceled)
                {
                    self.interrupt_unanswered(&live.unanswered);
                    let owed: BTreeMap<CallId, DelegationTarget> = live
                        .unanswered
                        .into_iter()
                        .filter_map(|(call, p)| Some((call, p.child?)))
                        .collect();
                    if !owed.is_empty() {
                        self.cancels_owed.insert(turn.clone(), owed);
                    }
                }
                // A turn canceled while queued ends without ever starting.
                self.queue.retain(|q| &q.turn != turn);
                // A turn not seen before is one a parent canceled before its
                // submit arrived. It is ended here, so the submit starts no run.
                let facts = self.turns.entry(turn.clone()).or_insert(TurnFacts {
                    turn_digest: NEVER_SUBMITTED,
                    outcome: None,
                });
                facts.outcome = Some(outcome.clone());
            }
            RecordBody::CancelDelivered { turn, call } => {
                if let Some(owed) = self.cancels_owed.get_mut(turn) {
                    owed.remove(call);
                    if owed.is_empty() {
                        self.cancels_owed.remove(turn);
                    }
                }
            }
            RecordBody::AgentArchived => self.archived = true,
            RecordBody::AgentUnarchived => self.archived = false,
            // All a deleted agent keeps is that it was deleted, and the
            // children it has yet to delete (§4.5).
            RecordBody::AgentDeleted => {
                *self = AgentState {
                    deleted: true,
                    children: std::mem::take(&mut self.children),
                    ..AgentState::default()
                };
            }
            RecordBody::DeleteDelivered { child } => {
                if self.deleted {
                    self.children.remove(child);
                }
            }
        }
    }

    /// Whether the agent owes work: a run, a queued turn, or a cancel or a delete
    /// its children have not acknowledged.
    pub(crate) fn unfinished(&self) -> bool {
        if self.deleted {
            return !self.children.is_empty();
        }
        self.live.is_some() || !self.queue.is_empty() || !self.cancels_owed.is_empty()
    }

    /// A turn's recorded outcome: `None` while it is queued or running, or was
    /// never accepted. A deleted agent's every turn reads as deleted (§4.5).
    pub(crate) fn outcome(&self, turn: &TurnId) -> Option<RunOutcome> {
        if self.deleted {
            return Some(Err(RunError::Deleted));
        }
        self.turns.get(turn)?.outcome.clone()
    }

    /// The calls of the last response, in the order the model requested them.
    pub(crate) fn requested(&self) -> &[ToolCall] {
        let last = self.transcript.iter().rev().find_map(|entry| match entry {
            TranscriptEntry::Assistant { calls, .. } => Some(calls.as_slice()),
            _ => None,
        });
        last.unwrap_or_default()
    }

    fn live_run(&mut self, turn: &TurnId) -> Option<&mut LiveRun> {
        self.live.as_mut().filter(|l| &l.turn == turn)
    }

    fn push(&mut self, entry: TranscriptEntry) {
        Arc::make_mut(&mut self.transcript).push(entry);
    }

    /// Answer the calls of the last response still in `unanswered` with
    /// `Interrupted`, in the order the model requested them.
    fn interrupt_unanswered(&mut self, unanswered: &BTreeMap<CallId, UnansweredCall>) {
        for call in self.requested().to_vec() {
            if unanswered.contains_key(&call.id) {
                self.push(TranscriptEntry::ToolOutcome {
                    call: call.id,
                    outcome: Err(ToolError::Interrupted),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T1: &str = "t1";

    fn apply(state: &mut AgentState, body: RecordBody) {
        state.apply(&Record { at_nanos: 7, body });
    }

    fn submitted(turn: &str, explicit: bool) -> RecordBody {
        RecordBody::TurnSubmitted {
            turn: TurnId::new(turn),
            content: turn.into(),
            budget: Budget::new(1_000, 5),
            explicit,
        }
    }

    fn ended(turn: &str, outcome: RunOutcome) -> RecordBody {
        RecordBody::RunEnded {
            turn: TurnId::new(turn),
            outcome,
        }
    }

    /// A live run `t1` whose one response requested `calls`, by id and name.
    fn requested(calls: &[(&str, &str)]) -> AgentState {
        let mut state = AgentState::default();
        apply(&mut state, submitted(T1, false));
        let turn = TurnId::new(T1);
        apply(&mut state, RecordBody::RunStarted { turn: turn.clone() });
        let calls = calls.iter().map(|(id, name)| ToolCall {
            id: CallId::new(*id),
            name: name.to_string(),
            input: Value::Null,
        });
        apply(
            &mut state,
            RecordBody::ModelResponse {
                turn,
                content: "calling".into(),
                calls: calls.collect(),
                usage: Usage {
                    input_tokens: 10,
                    cached_input_tokens: 4,
                    output_tokens: 5,
                },
                provider_data: None,
            },
        );
        state
    }

    fn outcome(call: &str, outcome: Result<Value, ToolError>) -> RecordBody {
        RecordBody::ToolOutcome {
            turn: TurnId::new(T1),
            call: CallId::new(call),
            outcome,
        }
    }

    #[test]
    fn a_run_folds_through_its_step_and_a_queued_turn_waits_for_its_start() {
        let mut state = requested(&[("c1", "shell")]);
        apply(&mut state, submitted("t2", true));
        let live = state.live.as_ref().expect("run live");
        assert_eq!((live.spend.own_tokens, live.unanswered.len()), (15, 1));
        assert_eq!((state.queue.len(), state.transcript.len()), (1, 2));

        apply(&mut state, outcome("c1", Ok("done".into())));
        assert!(
            state
                .live
                .as_ref()
                .expect("still live")
                .unanswered
                .is_empty()
        );
        apply(&mut state, ended(T1, Ok(Completion::new("answer", 15))));
        assert!(state.live.is_none(), "the fold starts no turn by itself");
        assert!(state.turns[&TurnId::new(T1)].outcome.is_some());

        apply(
            &mut state,
            RecordBody::RunStarted {
                turn: TurnId::new("t2"),
            },
        );
        assert!(state.queue.is_empty());
        assert_eq!(
            state.live.as_ref().expect("t2 live").turn,
            TurnId::new("t2")
        );
        assert_eq!(
            state.transcript.last(),
            Some(&TranscriptEntry::User("t2".into()))
        );
    }

    #[test]
    fn a_cancel_answers_unresolved_calls_in_request_order_and_owes_their_children() {
        let mut base = requested(&[("c", "shell"), ("b", "shell"), ("a", "delegate")]);
        apply(&mut base, outcome("b", Ok("b: ok".into())));
        let child = RecordBody::ChildRun {
            turn: TurnId::new(T1),
            call: CallId::new("a"),
            child_kind: KindId::new("child"),
            child_agent: AgentId::new("s/t1/a"),
            child_turn: TurnId::new("t1/a"),
            budget: Budget::new(100, 2),
        };
        apply(&mut base, child);

        let mut canceled = base.clone();
        apply(&mut canceled, ended(T1, Err(RunError::Canceled)));
        let interrupted = |id: &str| TranscriptEntry::ToolOutcome {
            call: CallId::new(id),
            outcome: Err(ToolError::Interrupted),
        };
        assert_eq!(
            canceled.transcript[canceled.transcript.len() - 2..],
            [interrupted("c"), interrupted("a")],
        );
        let owed = &canceled.cancels_owed[&TurnId::new(T1)][&CallId::new("a")];
        assert_eq!(owed.agent, AgentId::new("s/t1/a"));
        let delivered = RecordBody::CancelDelivered {
            turn: TurnId::new(T1),
            call: CallId::new("a"),
        };
        apply(&mut canceled, delivered);
        assert!(canceled.cancels_owed.is_empty());

        // No other outcome answers a call or owes a cancel, and a resolved
        // delegation is owed none.
        let mut exhausted = base.clone();
        apply(&mut exhausted, ended(T1, Err(RunError::BudgetExhausted)));
        assert_eq!(exhausted.transcript, base.transcript);
        assert!(exhausted.cancels_owed.is_empty());
        apply(&mut base, outcome("a", Ok("child-answer".into())));
        apply(&mut base, ended(T1, Err(RunError::Canceled)));
        assert!(base.cancels_owed.is_empty());
    }

    #[test]
    fn a_turn_canceled_while_queued_ends_without_starting() {
        let mut state = requested(&[]);
        apply(&mut state, submitted("t2", false));
        apply(&mut state, ended("t2", Err(RunError::Canceled)));
        assert!(state.queue.is_empty());
        assert_eq!(state.live.as_ref().expect("t1 live").turn, TurnId::new(T1));
        let recorded = &state.turns[&TurnId::new("t2")].outcome;
        assert_eq!(recorded, &Some(Err(RunError::Canceled)));
        assert_eq!(state.transcript.len(), 2);
    }

    #[test]
    fn a_turn_canceled_before_its_submit_is_ended_and_nothing_else() {
        let mut state = AgentState::default();
        apply(&mut state, ended(T1, Err(RunError::Canceled)));
        let turn = TurnId::new(T1);
        assert_eq!(state.outcome(&turn), Some(Err(RunError::Canceled)));
        assert_eq!(state.turns[&turn].turn_digest, NEVER_SUBMITTED);
        assert!(state.transcript.is_empty() && !state.unfinished());
    }

    #[test]
    fn an_archive_is_undone_and_a_deletion_keeps_only_the_children_it_owes() {
        let mut state = requested(&[("a", "delegate")]);
        let child = RecordBody::ChildRun {
            turn: TurnId::new(T1),
            call: CallId::new("a"),
            child_kind: KindId::new("child"),
            child_agent: AgentId::new("s/t1/a"),
            child_turn: TurnId::new("t1/a"),
            budget: Budget::new(100, 2),
        };
        apply(&mut state, child);
        apply(&mut state, outcome("a", Ok("child-answer".into())));
        apply(&mut state, ended(T1, Ok(Completion::new("answer", 15))));
        apply(&mut state, RecordBody::AgentArchived);
        assert!(state.archived);
        apply(&mut state, RecordBody::AgentUnarchived);
        assert!(!state.archived);
        assert!(state.outcome(&TurnId::new(T1)).is_some_and(|o| o.is_ok()));
        assert_eq!(state.outcome(&TurnId::new("t2")), None);

        // A child's delete cannot be delivered before the agent is deleted.
        let delivered = RecordBody::DeleteDelivered {
            child: AgentId::new("s/t1/a"),
        };
        apply(&mut state, delivered.clone());
        assert_eq!(state.children.len(), 1);

        apply(&mut state, RecordBody::AgentDeleted);
        assert!(state.deleted && state.created.is_none());
        assert!(state.transcript.is_empty() && state.turns.is_empty());
        assert_eq!(
            state.children[&AgentId::new("s/t1/a")],
            KindId::new("child")
        );
        for turn in [T1, "t2"] {
            let read = state.outcome(&TurnId::new(turn));
            assert_eq!(read, Some(Err(RunError::Deleted)));
        }
        apply(&mut state, delivered);
        assert!(state.children.is_empty() && state.deleted);
    }

    #[test]
    fn the_budget_gates_a_call_and_clamps_a_carve() {
        let budget = Budget::new(1_000, 10);
        let mut spend = Spend {
            own_tokens: 600,
            carved_tokens: 300,
            own_steps: 4,
            carved_steps: 4,
        };
        assert_eq!(
            spend.clone().carve(&budget, Budget::new(500, 5), 1),
            Budget::new(50, 1),
            "a share each for the child and the parent"
        );
        assert_eq!(
            spend.clone().carve(&budget, Budget::new(500, 5), 4),
            Budget::new(20, 0)
        );
        assert!(spend.allows_call(&budget, 99));
        assert!(
            !spend.allows_call(&budget, 100),
            "the remainder must exceed the floor"
        );
        spend.own_steps = 6;
        assert!(!spend.allows_call(&budget, 0), "no step is left");
    }

    #[test]
    fn digests_and_child_ids_are_framed() {
        assert_eq!(turn_digest("go", None), turn_digest("go", None));
        assert_ne!(
            turn_digest("go", None),
            turn_digest("go", Some(Budget::new(100_000, 25)))
        );
        assert_ne!(
            turn_digest("go", Some(Budget::new(1, 2))),
            turn_digest("go", Some(Budget::new(2, 1)))
        );
        assert_ne!(turn_digest("gonone", None), turn_digest("go", None));

        let child = |s: &str, t: &str, c: &str| {
            derive_child(&AgentId::new(s), &TurnId::new(t), &CallId::new(c))
        };
        assert_eq!(child("s", "t", "c1"), child("s", "t", "c1"));
        assert_ne!(child("s", "t", "c1"), child("s", "t", "c2"));
        // A bare `/` join would derive one child agent for both.
        let (a, b) = (child("s", "t/c", "d"), child("s/t", "c", "d"));
        assert!(a.0 != b.0 && a.1 != b.1);
        assert_eq!(a.0.as_str(), "1:s/3:t/c/1:d");
    }
}
