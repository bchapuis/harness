//! The edge's wire (edge §5): its routes, its JSON bodies, and its stream
//! events, declared once for the gateway that serves them and the clients
//! that call them.
//!
//! Every `Serialize` type here is the HTTP API, so its fields and their names
//! are a format. A [`Record`] is declared here and not borrowed from the
//! agent, whose `agent::Record` is the journal's format: the conversion from
//! one to the other names every field, so a change to the journal stops the
//! build here and reaches a front end only as this module decides. The values
//! a record carries are the agent's own, and the tests below pin their JSON.

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

pub use agent::Budget;
pub use agent::CallId;
pub use agent::Completion;
pub use agent::KindId;
pub use agent::Lineage;
pub use agent::RunError;
pub use agent::RunOutcome;
pub use agent::Seq;
pub use agent::SessionId;
pub use agent::Tier;
pub use agent::ToolCall;
pub use agent::ToolError;
pub use agent::TurnId;
pub use agent::Usage;

/// The routes (edge §5.1), as the router matches them.
pub const SESSIONS: &str = "/v1/sessions";
pub const PROMPT: &str = "/v1/{kind}/{session}/prompt";
pub const RECORDS: &str = "/v1/{kind}/{session}/records";
pub const STREAM: &str = "/v1/{kind}/{session}/stream";
pub const CANCEL: &str = "/v1/{kind}/{session}/cancel";
pub const HEALTHZ: &str = "/healthz";
pub const READYZ: &str = "/readyz";

/// The request target of each route, as a client writes it: the path and the
/// query, percent-encoded. `session` is the client session id (edge §2).
pub mod target {
    use super::CANCEL;
    use super::KindId;
    use super::PROMPT;
    use super::RECORDS;
    use super::SESSIONS;
    use super::Seq;
    use super::TurnId;

    pub fn sessions(kind: &KindId) -> String {
        format!("{SESSIONS}?kind={}", encode(kind.as_str()))
    }

    pub fn prompt(kind: &KindId, session: &str, from: Seq) -> String {
        format!("{}?from={}", path(PROMPT, kind, session), from.value())
    }

    pub fn records(kind: &KindId, session: &str, from: Seq) -> String {
        format!("{}?from={}", path(RECORDS, kind, session), from.value())
    }

    pub fn cancel(kind: &KindId, session: &str, turn: &TurnId) -> String {
        let turn = encode(turn.as_str());
        format!("{}?turn={turn}", path(CANCEL, kind, session))
    }

    fn path(route: &str, kind: &KindId, session: &str) -> String {
        route
            .replace("{kind}", &encode(kind.as_str()))
            .replace("{session}", &encode(session))
    }

    /// Percent-encode what would break the request line. `/` passes: the edge
    /// refuses a session id that holds one (edge §4.3), and says so.
    fn encode(segment: &str) -> String {
        let mut out = String::new();
        for byte in segment.bytes() {
            if byte.is_ascii_alphanumeric() || b"-_.~/".contains(&byte) {
                out.push(byte as char);
            } else {
                out.push_str(&format!("%{byte:02X}"));
            }
        }
        out
    }
}

/// The wait of a prompt that states none, in seconds.
pub const DEFAULT_WITHIN_SECS: u64 = 600;

/// The page size of a read that states none.
pub const DEFAULT_LIMIT: u32 = 500;

/// A prompt's body.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Prompt {
    pub content: String,
    pub turn: TurnId,
    /// The caller's wait (edge §4.5). Left out of the body when it is the
    /// default.
    #[serde(default = "default_within", skip_serializing_if = "is_default_within")]
    pub within_secs: u64,
}

impl Prompt {
    /// A prompt that waits the default.
    pub fn new(turn: TurnId, content: impl Into<String>) -> Prompt {
        Prompt {
            content: content.into(),
            turn,
            within_secs: DEFAULT_WITHIN_SECS,
        }
    }
}

fn default_within() -> u64 {
    DEFAULT_WITHIN_SECS
}

fn is_default_within(secs: &u64) -> bool {
    *secs == DEFAULT_WITHIN_SECS
}

/// A prompt's answer when it is not streamed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub outcome: RunOutcome,
}

/// One page of a session's records, and its compaction base.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Records {
    pub base: Seq,
    pub records: Vec<(Seq, Record)>,
}

/// A principal's root sessions of one kind (edge §4.7).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Sessions {
    pub sessions: Vec<SessionEntry>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionEntry {
    pub label: String,
    /// The client session id.
    pub session: String,
}

/// The envelope every failure answers with (edge §4.8).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub error: Failure,
}

/// A failure: a code of edge §5.4, and a message for a person.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Failure {
    pub code: String,
    pub message: String,
}

/// One stream event (edge §5.3).
#[derive(Clone, Debug, PartialEq)]
pub enum StreamEvent {
    Records(Vec<(Seq, Record)>),
    Truncated { base: Seq },
    Outcome(RunOutcome),
    End,
    Error(Failure),
}

/// The data of `truncated`.
#[derive(Serialize, Deserialize)]
struct Base {
    base: Seq,
}

impl StreamEvent {
    /// The event's registered name.
    pub fn name(&self) -> &'static str {
        match self {
            StreamEvent::Records(_) => "records",
            StreamEvent::Truncated { .. } => "truncated",
            StreamEvent::Outcome(_) => "outcome",
            StreamEvent::End => "end",
            StreamEvent::Error(_) => "error",
        }
    }

    /// The event's data: JSON, and nothing for `end`.
    pub fn data(&self) -> String {
        let json = match self {
            StreamEvent::Records(records) => serde_json::to_string(records),
            StreamEvent::Truncated { base } => serde_json::to_string(&Base { base: *base }),
            StreamEvent::Outcome(outcome) => serde_json::to_string(outcome),
            StreamEvent::End => return String::new(),
            StreamEvent::Error(failure) => serde_json::to_string(failure),
        };
        json.unwrap_or_default()
    }

    /// The cursor a reconnect resumes after (edge §4.6), on the events that
    /// move it.
    pub fn id(&self) -> Option<Seq> {
        match self {
            StreamEvent::Records(records) => records.last().map(|(seq, _)| *seq),
            StreamEvent::Truncated { base } => Some(*base),
            _ => None,
        }
    }

    /// The event a frame's `event` and `data` fields carry, and `None` for a
    /// name this registry lacks.
    pub fn parse(name: &str, data: &str) -> Result<Option<StreamEvent>, serde_json::Error> {
        Ok(Some(match name {
            "records" => StreamEvent::Records(serde_json::from_str(data)?),
            "truncated" => {
                let Base { base } = serde_json::from_str(data)?;
                StreamEvent::Truncated { base }
            }
            "outcome" => StreamEvent::Outcome(serde_json::from_str(data)?),
            "end" => StreamEvent::End,
            "error" => StreamEvent::Error(serde_json::from_str(data)?),
            _ => return Ok(None),
        }))
    }
}

/// One committed record as the edge serves it: when it was written, on the
/// writing leader's clock, and one of the record kinds of agent §11.2.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub at_nanos: u64,
    pub body: RecordBody,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RecordBody {
    SessionCreated {
        kind: KindId,
        digest: u64,
        parent: Option<Lineage>,
        root: SessionId,
    },
    TurnSubmitted {
        turn: TurnId,
        content: String,
        budget: Budget,
        explicit: bool,
    },
    TurnStarted {
        turn: TurnId,
    },
    ModelResponse {
        turn: TurnId,
        content: String,
        calls: Vec<ToolCall>,
        usage: Usage,
    },
    ToolOutcome {
        turn: TurnId,
        call: CallId,
        outcome: Result<Value, ToolError>,
    },
    ChildRun {
        turn: TurnId,
        call: CallId,
        child_kind: KindId,
        child_session: SessionId,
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
}

// No arm takes `..`: a field the journal gains has to be placed here.
impl From<agent::Record> for Record {
    fn from(record: agent::Record) -> Record {
        use agent::RecordBody as Journaled;
        let agent::Record { at_nanos, body } = record;
        let body = match body {
            Journaled::SessionCreated {
                kind,
                digest,
                parent,
                root,
            } => RecordBody::SessionCreated {
                kind,
                digest,
                parent,
                root,
            },
            Journaled::TurnSubmitted {
                turn,
                content,
                budget,
                explicit,
            } => RecordBody::TurnSubmitted {
                turn,
                content,
                budget,
                explicit,
            },
            Journaled::TurnStarted { turn } => RecordBody::TurnStarted { turn },
            Journaled::ModelResponse {
                turn,
                content,
                calls,
                usage,
            } => RecordBody::ModelResponse {
                turn,
                content,
                calls,
                usage,
            },
            Journaled::ToolOutcome {
                turn,
                call,
                outcome,
            } => RecordBody::ToolOutcome {
                turn,
                call,
                outcome,
            },
            Journaled::ChildRun {
                turn,
                call,
                child_kind,
                child_session,
                child_turn,
                budget,
            } => RecordBody::ChildRun {
                turn,
                call,
                child_kind,
                child_session,
                child_turn,
                budget,
            },
            Journaled::WorkspaceReset => RecordBody::WorkspaceReset,
            Journaled::TierAcquired { turn, tier } => RecordBody::TierAcquired { turn, tier },
            Journaled::RunEnded { turn, outcome } => RecordBody::RunEnded { turn, outcome },
            Journaled::CancelDelivered { turn, call } => RecordBody::CancelDelivered { turn, call },
        };
        Record { at_nanos, body }
    }
}

/// A batch or a page of journaled records, as the edge serves it.
pub(crate) fn served(records: Vec<(Seq, agent::Record)>) -> Vec<(Seq, Record)> {
    let serve = |(seq, record): (Seq, agent::Record)| (seq, record.into());
    records.into_iter().map(serve).collect()
}

#[cfg(test)]
mod tests {
    use agent::ModelError;
    use agent::RecordBody as Journaled;
    use serde_json::json;

    use super::*;

    fn turn() -> TurnId {
        TurnId::new("t-1")
    }

    fn call() -> CallId {
        CallId::new("c-1")
    }

    /// One journaled record of every kind, with every value a record can
    /// carry, beside the JSON the edge serves for it.
    fn every_kind() -> Vec<(Journaled, &'static str)> {
        let budget = Budget::new(1000, 5);
        let lineage = Lineage {
            session: SessionId::new("p"),
            turn: TurnId::new("pt"),
            root: SessionId::new("r"),
        };
        let tool = |outcome| Journaled::ToolOutcome {
            turn: turn(),
            call: call(),
            outcome,
        };
        let ended = |outcome| Journaled::RunEnded {
            turn: turn(),
            outcome,
        };
        let unknown = ToolError::UnknownTool {
            name: "nope".into(),
        };
        vec![
            (
                Journaled::SessionCreated {
                    kind: KindId::new("worker"),
                    digest: 7,
                    parent: Some(lineage),
                    root: SessionId::new("r"),
                },
                r#"{"SessionCreated":{"kind":"worker","digest":7,"parent":{"session":"p","turn":"pt","root":"r"},"root":"r"}}"#,
            ),
            (
                Journaled::SessionCreated {
                    kind: KindId::new("worker"),
                    digest: 7,
                    parent: None,
                    root: SessionId::new("s"),
                },
                r#"{"SessionCreated":{"kind":"worker","digest":7,"parent":null,"root":"s"}}"#,
            ),
            (
                Journaled::TurnSubmitted {
                    turn: turn(),
                    content: "hi".into(),
                    budget,
                    explicit: true,
                },
                r#"{"TurnSubmitted":{"turn":"t-1","content":"hi","budget":{"tokens":1000,"steps":5},"explicit":true}}"#,
            ),
            (
                Journaled::TurnStarted { turn: turn() },
                r#"{"TurnStarted":{"turn":"t-1"}}"#,
            ),
            (
                Journaled::ModelResponse {
                    turn: turn(),
                    content: "ok".into(),
                    calls: vec![ToolCall {
                        id: call(),
                        name: "shell".into(),
                        input: json!({ "cmd": "ls" }),
                    }],
                    usage: Usage {
                        input_tokens: 10,
                        output_tokens: 5,
                    },
                },
                r#"{"ModelResponse":{"turn":"t-1","content":"ok","calls":[{"id":"c-1","name":"shell","input":{"cmd":"ls"}}],"usage":{"input_tokens":10,"output_tokens":5}}}"#,
            ),
            (
                tool(Ok(json!("a.txt"))),
                r#"{"ToolOutcome":{"turn":"t-1","call":"c-1","outcome":{"Ok":"a.txt"}}}"#,
            ),
            (
                tool(Err(ToolError::Timeout)),
                r#"{"ToolOutcome":{"turn":"t-1","call":"c-1","outcome":{"Err":"Timeout"}}}"#,
            ),
            (
                tool(Err(ToolError::Interrupted)),
                r#"{"ToolOutcome":{"turn":"t-1","call":"c-1","outcome":{"Err":"Interrupted"}}}"#,
            ),
            (
                tool(Err(unknown)),
                r#"{"ToolOutcome":{"turn":"t-1","call":"c-1","outcome":{"Err":{"UnknownTool":{"name":"nope"}}}}}"#,
            ),
            (
                tool(Err(ToolError::InvalidArguments("a".into()))),
                r#"{"ToolOutcome":{"turn":"t-1","call":"c-1","outcome":{"Err":{"InvalidArguments":"a"}}}}"#,
            ),
            (
                tool(Err(ToolError::Sandbox("b".into()))),
                r#"{"ToolOutcome":{"turn":"t-1","call":"c-1","outcome":{"Err":{"Sandbox":"b"}}}}"#,
            ),
            (
                tool(Err(ToolError::EnvironmentLost("c".into()))),
                r#"{"ToolOutcome":{"turn":"t-1","call":"c-1","outcome":{"Err":{"EnvironmentLost":"c"}}}}"#,
            ),
            (
                tool(Err(ToolError::Delegation("d".into()))),
                r#"{"ToolOutcome":{"turn":"t-1","call":"c-1","outcome":{"Err":{"Delegation":"d"}}}}"#,
            ),
            (
                Journaled::ChildRun {
                    turn: turn(),
                    call: call(),
                    child_kind: KindId::new("child"),
                    child_session: SessionId::new("1:s/3:t-1/3:c-1"),
                    child_turn: TurnId::new("3:t-1/3:c-1"),
                    budget,
                },
                r#"{"ChildRun":{"turn":"t-1","call":"c-1","child_kind":"child","child_session":"1:s/3:t-1/3:c-1","child_turn":"3:t-1/3:c-1","budget":{"tokens":1000,"steps":5}}}"#,
            ),
            (Journaled::WorkspaceReset, r#""WorkspaceReset""#),
            (
                Journaled::TierAcquired {
                    turn: turn(),
                    tier: Tier::Workspace,
                },
                r#"{"TierAcquired":{"turn":"t-1","tier":"Workspace"}}"#,
            ),
            (
                Journaled::TierAcquired {
                    turn: turn(),
                    tier: Tier::Compute,
                },
                r#"{"TierAcquired":{"turn":"t-1","tier":"Compute"}}"#,
            ),
            (
                Journaled::TierAcquired {
                    turn: turn(),
                    tier: Tier::Network,
                },
                r#"{"TierAcquired":{"turn":"t-1","tier":"Network"}}"#,
            ),
            (
                Journaled::TierAcquired {
                    turn: turn(),
                    tier: Tier::Native,
                },
                r#"{"TierAcquired":{"turn":"t-1","tier":"Native"}}"#,
            ),
            (
                ended(Ok(Completion::new("done", 15))),
                r#"{"RunEnded":{"turn":"t-1","outcome":{"Ok":{"content":"done","tokens":15}}}}"#,
            ),
            (
                ended(Err(RunError::BudgetExhausted)),
                r#"{"RunEnded":{"turn":"t-1","outcome":{"Err":"BudgetExhausted"}}}"#,
            ),
            (
                ended(Err(RunError::Cancelled)),
                r#"{"RunEnded":{"turn":"t-1","outcome":{"Err":"Cancelled"}}}"#,
            ),
            (
                ended(Err(RunError::Model(ModelError::RateLimited))),
                r#"{"RunEnded":{"turn":"t-1","outcome":{"Err":{"Model":"RateLimited"}}}}"#,
            ),
            (
                ended(Err(RunError::Model(ModelError::Overloaded))),
                r#"{"RunEnded":{"turn":"t-1","outcome":{"Err":{"Model":"Overloaded"}}}}"#,
            ),
            (
                ended(Err(RunError::Model(ModelError::ContextOverflow))),
                r#"{"RunEnded":{"turn":"t-1","outcome":{"Err":{"Model":"ContextOverflow"}}}}"#,
            ),
            (
                ended(Err(RunError::Model(ModelError::InvalidRequest("e".into())))),
                r#"{"RunEnded":{"turn":"t-1","outcome":{"Err":{"Model":{"InvalidRequest":"e"}}}}}"#,
            ),
            (
                ended(Err(RunError::Model(ModelError::Api("f".into())))),
                r#"{"RunEnded":{"turn":"t-1","outcome":{"Err":{"Model":{"Api":"f"}}}}}"#,
            ),
            (
                Journaled::CancelDelivered {
                    turn: turn(),
                    call: call(),
                },
                r#"{"CancelDelivered":{"turn":"t-1","call":"c-1"}}"#,
            ),
        ]
    }

    /// The HTTP API's records, byte for byte: what a journaled record of each
    /// kind is served as, and that a client reads it back.
    #[test]
    fn every_record_kind_is_served_in_its_registered_shape() {
        for (body, json) in every_kind() {
            let journaled = agent::Record { at_nanos: 9, body };
            let served = Record::from(journaled);
            let expected = format!(r#"{{"at_nanos":9,"body":{json}}}"#);
            assert_eq!(serde_json::to_string(&served).unwrap(), expected);
            let read: Record = serde_json::from_str(&expected).unwrap();
            assert_eq!(read, served);
        }
    }

    #[test]
    fn the_bodies_keep_their_shapes() {
        let prompt = Prompt::new(turn(), "say \"hi\"");
        let json = r#"{"content":"say \"hi\"","turn":"t-1"}"#;
        assert_eq!(serde_json::to_string(&prompt).unwrap(), json);
        assert_eq!(serde_json::from_str::<Prompt>(json).unwrap(), prompt);
        let waited = r#"{"turn":"t-1","content":"hi","within_secs":30}"#;
        let waited: Prompt = serde_json::from_str(waited).unwrap();
        assert_eq!(waited.within_secs, 30);
        assert!(
            serde_json::to_string(&waited)
                .unwrap()
                .ends_with(r#","within_secs":30}"#)
        );

        let outcome = Outcome {
            outcome: Ok(Completion::new("done", 2)),
        };
        assert_eq!(
            serde_json::to_string(&outcome).unwrap(),
            r#"{"outcome":{"Ok":{"content":"done","tokens":2}}}"#
        );
        let page = Records {
            base: Seq::new(3),
            records: served(vec![(
                Seq::new(4),
                agent::Record {
                    at_nanos: 7,
                    body: Journaled::WorkspaceReset,
                },
            )]),
        };
        assert_eq!(
            serde_json::to_string(&page).unwrap(),
            r#"{"base":3,"records":[[4,{"at_nanos":7,"body":"WorkspaceReset"}]]}"#
        );
        let sessions = Sessions {
            sessions: vec![SessionEntry {
                label: "Demo".into(),
                session: "demo".into(),
            }],
        };
        assert_eq!(
            serde_json::to_string(&sessions).unwrap(),
            r#"{"sessions":[{"label":"Demo","session":"demo"}]}"#
        );
        let envelope = Envelope {
            error: Failure {
                code: "timeout".into(),
                message: "late".into(),
            },
        };
        assert_eq!(
            serde_json::to_string(&envelope).unwrap(),
            r#"{"error":{"code":"timeout","message":"late"}}"#
        );
    }

    #[test]
    fn a_stream_event_reads_back_from_its_name_and_data() {
        let records = served(vec![(
            Seq::new(7),
            agent::Record {
                at_nanos: 2,
                body: Journaled::TurnStarted { turn: turn() },
            },
        )]);
        let failure = Failure {
            code: "turn_conflict".into(),
            message: "no".into(),
        };
        for (event, name, data, id) in [
            (
                StreamEvent::Records(records),
                "records",
                r#"[[7,{"at_nanos":2,"body":{"TurnStarted":{"turn":"t-1"}}}]]"#,
                Some(7),
            ),
            (
                StreamEvent::Truncated { base: Seq::new(5) },
                "truncated",
                r#"{"base":5}"#,
                Some(5),
            ),
            (
                StreamEvent::Outcome(Err(RunError::Cancelled)),
                "outcome",
                r#"{"Err":"Cancelled"}"#,
                None,
            ),
            (StreamEvent::End, "end", "", None),
            (
                StreamEvent::Error(failure),
                "error",
                r#"{"code":"turn_conflict","message":"no"}"#,
                None,
            ),
        ] {
            assert_eq!((event.name(), event.data().as_str()), (name, data));
            assert_eq!(event.id(), id.map(Seq::new));
            assert_eq!(StreamEvent::parse(name, data).unwrap(), Some(event));
        }
        assert_eq!(StreamEvent::Records(Vec::new()).id(), None);
        assert_eq!(StreamEvent::parse("comment", "").unwrap(), None);
    }

    #[test]
    fn a_target_fills_its_route_percent_encoded() {
        let kind = KindId::new("assist ant");
        assert_eq!(target::sessions(&kind), "/v1/sessions?kind=assist%20ant");
        let kind = KindId::new("assistant");
        assert_eq!(
            target::records(&kind, "de mo/é", Seq::ZERO),
            "/v1/assistant/de%20mo/%C3%A9/records?from=0"
        );
        assert_eq!(
            target::prompt(&kind, "demo", Seq::new(17)),
            "/v1/assistant/demo/prompt?from=17"
        );
        assert_eq!(
            target::cancel(&kind, "demo", &TurnId::new("t-12-3?&")),
            "/v1/assistant/demo/cancel?turn=t-12-3%3F%26"
        );
    }
}
