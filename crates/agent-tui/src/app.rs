//! The client's state, and the two things that change it: a key press and an
//! [`Update`] from a gateway call. Calls run as spawned tasks, so neither
//! waits on the network.

use std::sync::mpsc::Sender;

use agent_gateway::wire::Record;
use agent_gateway::wire::RunOutcome;
use agent_gateway::wire::Seq;
use crossterm::event::KeyCode;

use crate::client::Event;
use crate::client::Gateway;

/// Rows one `PgUp` or `PgDn` scrolls.
const PAGE: usize = 10;

/// What a gateway call reports back.
pub enum Update {
    Sessions(Vec<String>),
    Loaded {
        session: String,
        base: Seq,
        records: Vec<(Seq, Record)>,
    },
    Stream(Event),
    /// The run in flight is over, as far as this client can tell.
    Ended(Result<RunOutcome, String>),
    Status(String),
}

pub struct App {
    gateway: Gateway,
    updates: Sender<Update>,
    /// The open session. It is always in `sessions`: the gateway lists a
    /// session only once its first prompt has recorded it (edge §4.7).
    pub session: String,
    pub sessions: Vec<String>,
    pub input: String,
    /// The open session's records after `base`, in order.
    pub records: Vec<(Seq, Record)>,
    /// The records up to here were compacted away.
    pub base: Seq,
    /// The turn id of the run in flight.
    pub running: Option<String>,
    turns: u64,
    pub status: String,
    /// Rows the transcript is scrolled back from its tail.
    pub scroll_back: usize,
}

impl App {
    /// Open `session` and list the principal's sessions.
    pub fn new(gateway: Gateway, updates: Sender<Update>, session: String) -> App {
        let mut app = App {
            gateway,
            updates,
            session: session.clone(),
            sessions: vec![session.clone()],
            input: String::new(),
            records: Vec::new(),
            base: Seq::ZERO,
            running: None,
            turns: 0,
            status: String::new(),
            scroll_back: 0,
        };
        app.list();
        app.open(session);
        app
    }

    pub fn key(&mut self, key: KeyCode) {
        match key {
            KeyCode::Char(c) => self.input.push(c),
            KeyCode::Backspace => drop(self.input.pop()),
            KeyCode::Enter => self.submit(),
            KeyCode::Esc => self.cancel(),
            KeyCode::Up => self.step(-1),
            KeyCode::Down => self.step(1),
            KeyCode::PageUp => self.scroll_back += PAGE,
            KeyCode::PageDown => self.scroll_back = self.scroll_back.saturating_sub(PAGE),
            _ => {}
        }
    }

    pub fn apply(&mut self, update: Update) {
        match update {
            Update::Sessions(sessions) => {
                self.sessions = sessions;
                if !self.sessions.contains(&self.session) {
                    self.sessions.insert(0, self.session.clone());
                }
            }
            // A load for a session since left is stale. One that lands during
            // a run would overwrite what the run has streamed, and is not
            // needed: a run submitted before its session loaded streams the
            // session from the start.
            Update::Loaded {
                session,
                base,
                records,
            } => {
                if session == self.session && self.running.is_none() {
                    (self.base, self.records) = (base, records);
                    self.status.clear();
                }
            }
            Update::Stream(Event::Records(records)) => self.records.extend(records),
            // What the transcript held is at or below the new base too.
            Update::Stream(Event::Truncated(base)) => {
                self.base = base;
                self.records.clear();
            }
            Update::Ended(outcome) => {
                self.running = None;
                self.status = match outcome {
                    Ok(Ok(completion)) => format!("done: {} tokens", completion.tokens()),
                    Ok(Err(e)) => e.to_string(),
                    Err(e) => format!("error: {e}"),
                };
                self.list();
            }
            Update::Status(status) => self.status = status,
        }
    }

    fn list(&self) {
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        tokio::spawn(async move {
            let _ = updates.send(match gateway.sessions().await {
                Ok(sessions) => Update::Sessions(sessions),
                Err(e) => Update::Status(format!("sessions: {e}")),
            });
        });
    }

    fn open(&mut self, session: String) {
        self.session = session.clone();
        self.records.clear();
        self.base = Seq::ZERO;
        self.scroll_back = 0;
        self.status = format!("loading {session}…");
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        tokio::spawn(async move {
            let _ = updates.send(match gateway.records(&session).await {
                Ok((base, records)) => Update::Loaded {
                    session,
                    base,
                    records,
                },
                Err(e) => Update::Status(format!("load {session}: {e}")),
            });
        });
    }

    /// Open the session `delta` places down the list, wrapping around. Not
    /// during a run: its stream feeds the open transcript.
    fn step(&mut self, delta: isize) {
        if self.running.is_some() {
            return;
        }
        let len = self.sessions.len() as isize;
        let at = self.sessions.iter().position(|s| *s == self.session);
        let next = (at.unwrap_or(0) as isize + delta).rem_euclid(len);
        self.open(self.sessions[next as usize].clone());
    }

    fn submit(&mut self) {
        let content = self.input.trim().to_string();
        if content.is_empty() || self.running.is_some() {
            return;
        }
        self.input.clear();
        // A turn id is the run's idempotency key (agent §7.2), so a new prompt
        // needs one no earlier run of the session holds. The process id sets
        // this process apart from earlier ones: the tree's lints keep the wall
        // clock out of reach.
        self.turns += 1;
        let turn = format!("t-{}-{}", std::process::id(), self.turns);
        self.status = format!("running {turn}…");
        self.scroll_back = 0;
        self.running = Some(turn.clone());
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        let session = self.session.clone();
        let from = self.records.last().map_or(Seq::ZERO, |(seq, _)| *seq);
        tokio::spawn(async move {
            let stream = |event| drop(updates.send(Update::Stream(event)));
            let outcome = gateway
                .prompt(&session, &turn, &content, from, stream)
                .await;
            let _ = updates.send(Update::Ended(outcome));
        });
    }

    fn cancel(&mut self) {
        let Some(turn) = self.running.clone() else {
            return;
        };
        self.status = format!("cancelling {turn}…");
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        let session = self.session.clone();
        tokio::spawn(async move {
            if let Err(e) = gateway.cancel(&session, &turn).await {
                let _ = updates.send(Update::Status(format!("cancel: {e}")));
            }
        });
    }
}

#[cfg(test)]
pub mod tests {
    use std::sync::mpsc::Receiver;

    use agent_gateway::wire::Completion;

    use super::*;

    /// An app whose gateway refuses every connection.
    pub fn offline() -> (App, Receiver<Update>) {
        let (updates, calls) = std::sync::mpsc::channel();
        let gateway = Gateway::new("http://127.0.0.1:1", "alice", "assistant").unwrap();
        (App::new(gateway, updates, "demo".to_string()), calls)
    }

    pub fn record(seq: u64, body: serde_json::Value) -> (Seq, Record) {
        let record = serde_json::json!({ "at_nanos": 0, "body": body });
        (Seq::new(seq), serde_json::from_value(record).unwrap())
    }

    fn seqs(app: &App) -> Vec<u64> {
        app.records.iter().map(|(seq, _)| seq.value()).collect()
    }

    #[tokio::test]
    async fn the_open_session_is_listed_and_only_its_load_lands() {
        let (mut app, _calls) = offline();
        assert_eq!(app.sessions, ["demo"]);
        app.apply(Update::Sessions(vec!["notes".into(), "plans".into()]));
        assert_eq!(app.sessions, ["demo", "notes", "plans"]);

        app.key(KeyCode::Up);
        assert_eq!(app.session, "plans", "the list wraps around");
        app.key(KeyCode::Down);
        app.key(KeyCode::Down);
        assert_eq!(app.session, "notes");

        let load = |session: &str, seq| Update::Loaded {
            session: session.to_string(),
            base: Seq::new(seq - 1),
            records: vec![record(seq, "WorkspaceReset".into())],
        };
        app.apply(load("plans", 9));
        assert!(app.records.is_empty(), "a load for a session since left");
        app.apply(load("notes", 4));
        assert_eq!((app.base, seqs(&app)), (Seq::new(3), vec![4]));
    }

    #[tokio::test]
    async fn a_run_streams_into_the_transcript_until_it_ends() {
        let (mut app, _calls) = offline();
        app.key(KeyCode::Enter);
        assert_eq!(app.running, None, "an empty prompt is not a turn");

        "hi ".chars().for_each(|c| app.key(KeyCode::Char(c)));
        app.key(KeyCode::Enter);
        let first = app.running.clone().expect("a run is in flight");
        assert_eq!(first, format!("t-{}-1", std::process::id()));
        assert_eq!(app.input, "");

        app.apply(Update::Loaded {
            session: "demo".to_string(),
            base: Seq::ZERO,
            records: vec![record(1, "WorkspaceReset".into())],
        });
        assert!(
            app.records.is_empty(),
            "the stream replays what a load holds"
        );
        app.apply(Update::Stream(Event::Records(vec![
            record(1, "WorkspaceReset".into()),
            record(2, "WorkspaceReset".into()),
        ])));
        app.apply(Update::Stream(Event::Truncated(Seq::new(5))));
        app.apply(Update::Stream(Event::Records(vec![record(
            6,
            "WorkspaceReset".into(),
        )])));
        assert_eq!((app.base, seqs(&app)), (Seq::new(5), vec![6]));

        app.key(KeyCode::Down);
        app.key(KeyCode::Char('x'));
        app.key(KeyCode::Enter);
        assert_eq!(app.session, "demo", "no other session opens during a run");
        assert_eq!(app.running.as_ref(), Some(&first), "nor a second run");
        app.key(KeyCode::Esc);
        assert_eq!(app.status, format!("cancelling {first}…"));

        app.apply(Update::Ended(Ok(Ok(Completion::new("ok", 15)))));
        assert_eq!(
            (app.running.as_ref(), app.status.as_str()),
            (None, "done: 15 tokens")
        );
        app.key(KeyCode::Enter);
        assert_ne!(app.running, Some(first), "a new turn takes a new id");
        app.apply(Update::Ended(Err("the stream closed".to_string())));
        assert_eq!(app.status, "error: the stream closed");
    }
}
