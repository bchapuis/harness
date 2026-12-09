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
    Loaded {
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
    /// The session this client opened. Its first prompt creates it.
    pub session: String,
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
    /// Open `session`.
    pub fn new(gateway: Gateway, updates: Sender<Update>, session: String) -> App {
        let app = App {
            status: format!("loading {session}…"),
            gateway,
            updates,
            session,
            input: String::new(),
            records: Vec::new(),
            base: Seq::ZERO,
            running: None,
            turns: 0,
            scroll_back: 0,
        };
        app.load();
        app
    }

    pub fn key(&mut self, key: KeyCode) {
        match key {
            KeyCode::Char(c) => self.input.push(c),
            KeyCode::Backspace => drop(self.input.pop()),
            KeyCode::Enter => self.submit(),
            KeyCode::Esc => self.cancel(),
            KeyCode::PageUp => self.scroll_back += PAGE,
            KeyCode::PageDown => self.scroll_back = self.scroll_back.saturating_sub(PAGE),
            _ => {}
        }
    }

    pub fn apply(&mut self, update: Update) {
        match update {
            // A load that lands during a run would overwrite what the run has
            // streamed, and is not needed: a run submitted before its session
            // loaded streams the session from the start.
            Update::Loaded { base, records } => {
                if self.running.is_none() {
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
            }
            Update::Status(status) => self.status = status,
        }
    }

    /// Read the session's first page of records.
    fn load(&self) {
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        let session = self.session.clone();
        tokio::spawn(async move {
            let _ = updates.send(match gateway.records(&session).await {
                Ok((base, records)) => Update::Loaded { base, records },
                Err(e) => Update::Status(format!("load {session}: {e}")),
            });
        });
    }

    fn submit(&mut self) {
        let content = self.input.trim().to_string();
        if content.is_empty() || self.running.is_some() {
            return;
        }
        self.input.clear();
        // A turn id is the run's idempotency key (agent §4.3), so a new prompt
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
    async fn the_session_opens_and_its_load_lands() {
        let (mut app, _calls) = offline();
        assert_eq!(
            (app.session.as_str(), app.status.as_str()),
            ("demo", "loading demo…")
        );
        app.apply(Update::Loaded {
            base: Seq::new(3),
            records: vec![record(4, "WorkspaceReset".into())],
        });
        assert_eq!((app.base, seqs(&app)), (Seq::new(3), vec![4]));
        assert_eq!(app.status, "");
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

        app.key(KeyCode::Char('x'));
        app.key(KeyCode::Enter);
        assert_eq!(app.running.as_ref(), Some(&first), "no second run");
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
