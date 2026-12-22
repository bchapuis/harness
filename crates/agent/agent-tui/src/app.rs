//! The client's state, and the two things that change it: a key press and an
//! [`Update`] from a gateway call. Calls run as spawned tasks, so neither
//! waits on the network.

use std::sync::mpsc::Sender;

use agent_gateway::wire::Record;
use agent_gateway::wire::RunOutcome;
use agent_gateway::wire::Seq;
use crossterm::event::KeyCode;

use crate::client::GatewayClient;
use crate::client::StreamUpdate;

/// Rows one `PgUp` or `PgDn` scrolls.
const PAGE: usize = 10;

/// A prompt that is one of these words alone is a command on the agent, not
/// a turn.
const ARCHIVE: &str = "/archive";
const UNARCHIVE: &str = "/unarchive";
const DELETE: &str = "/delete";

/// Ends the status of a run whose stream was lost and is being taken up again.
const REATTACHING: &str = "re-attaching…";

/// What a gateway call reports back.
pub enum Update {
    Loaded {
        base: Seq,
        records: Vec<(Seq, Record)>,
    },
    Stream(StreamUpdate),
    /// The run in flight is over, as far as this client can tell.
    Ended(Result<RunOutcome, String>),
    Status(String),
}

pub struct App {
    gateway: GatewayClient,
    updates: Sender<Update>,
    /// The agent this client opened. Its first prompt creates it.
    pub agent: String,
    pub input: String,
    /// The open agent's records after `base`, in order.
    pub records: Vec<(Seq, Record)>,
    /// The records up to here were compacted away.
    pub base: Seq,
    /// The turn id of the run in flight.
    pub running: Option<String>,
    /// Sets this client's turn ids apart from those of every other one.
    session: u64,
    turns: u64,
    pub status: String,
    /// Rows the transcript is scrolled back from its tail.
    pub scroll_back: usize,
    /// `/delete` was entered and waits for the Enter that confirms it.
    pub confirming_delete: bool,
}

impl App {
    /// Open `agent`.
    pub fn new(gateway: GatewayClient, updates: Sender<Update>, agent: String) -> App {
        let app = App {
            status: loading(&agent),
            gateway,
            updates,
            agent,
            input: String::new(),
            records: Vec::new(),
            base: Seq::ZERO,
            running: None,
            session: crate::random(),
            turns: 0,
            scroll_back: 0,
            confirming_delete: false,
        };
        app.load();
        app
    }

    pub fn key(&mut self, key: KeyCode) {
        if self.confirming_delete {
            // A delete cannot be undone, so only Enter goes through with it.
            self.confirming_delete = false;
            match key {
                KeyCode::Enter => self.delete(),
                _ => self.status = format!("kept {}", self.agent),
            }
            return;
        }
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
            // A load and a stream can land in either order, so what reaches
            // further into the journal is kept. A load after a delete reaches
            // past every record.
            Update::Loaded { base, records } => {
                if head(base, &records) >= self.head() {
                    (self.base, self.records) = (base, records);
                }
                if self.status == loading(&self.agent) {
                    self.status.clear();
                }
            }
            Update::Stream(StreamUpdate::Records(records)) => {
                self.resumed();
                let head = self.head();
                let new = records.into_iter().filter(|(seq, _)| *seq > head);
                self.records.extend(new);
            }
            Update::Stream(StreamUpdate::Truncated(base)) => {
                self.resumed();
                self.base = self.base.max(base);
                self.records.retain(|(seq, _)| *seq > base);
            }
            Update::Stream(StreamUpdate::Lost(why)) => {
                self.status = format!("{why} · {REATTACHING}");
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

    /// The last record held, or the base when there is none after it.
    fn head(&self) -> Seq {
        head(self.base, &self.records)
    }

    /// The stream is heard again.
    fn resumed(&mut self) {
        if let Some(turn) = &self.running
            && self.status.ends_with(REATTACHING)
        {
            self.status = running(turn);
        }
    }

    /// Read the agent's first page of records.
    fn load(&self) {
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        let agent = self.agent.clone();
        tokio::spawn(async move {
            let _ = updates.send(match gateway.records(&agent).await {
                Ok((base, records)) => Update::Loaded { base, records },
                Err(e) => Update::Status(format!("load {agent}: {e}")),
            });
        });
    }

    fn submit(&mut self) {
        let content = self.input.trim().to_string();
        // A command is taken during a run too: an archive and a delete end it.
        match content.as_str() {
            ARCHIVE => return self.archive(true),
            UNARCHIVE => return self.archive(false),
            DELETE => {
                self.input.clear();
                self.confirming_delete = true;
                self.status = format!(
                    "delete {} for good? Enter deletes · any other key keeps",
                    self.agent
                );
                return;
            }
            _ => {}
        }
        if content.is_empty() || self.running.is_some() {
            return;
        }
        self.input.clear();
        // A turn id is the run's idempotency key (agent §4.3), so a new prompt
        // needs one no earlier run of the agent holds, from any host.
        self.turns += 1;
        let turn = format!("t-{:016x}-{}", self.session, self.turns);
        self.status = running(&turn);
        self.scroll_back = 0;
        self.running = Some(turn.clone());
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        let agent = self.agent.clone();
        let from = self.records.last().map_or(Seq::ZERO, |(seq, _)| *seq);
        tokio::spawn(async move {
            let stream = |event| drop(updates.send(Update::Stream(event)));
            let outcome = gateway.prompt(&agent, &turn, &content, from, stream).await;
            let _ = updates.send(Update::Ended(outcome));
        });
    }

    /// Archive the agent, or undo it.
    fn archive(&mut self, archive: bool) {
        self.input.clear();
        let (doing, done) = match archive {
            true => ("archiving", "archived"),
            false => ("unarchiving", "unarchived"),
        };
        self.status = format!("{doing} {}…", self.agent);
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        let agent = self.agent.clone();
        tokio::spawn(async move {
            let called = match archive {
                true => gateway.archive(&agent).await,
                false => gateway.unarchive(&agent).await,
            };
            let _ = updates.send(Update::Status(match called {
                Ok(()) => format!("{done} {agent}"),
                Err(e) => format!("{doing} {agent}: {e}"),
            }));
        });
    }

    /// Delete the agent, then read what is left of it: nothing, behind a
    /// compaction base.
    fn delete(&mut self) {
        self.status = format!("deleting {}…", self.agent);
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        let agent = self.agent.clone();
        tokio::spawn(async move {
            if let Err(e) = gateway.delete(&agent).await {
                let _ = updates.send(Update::Status(format!("delete {agent}: {e}")));
                return;
            }
            if let Ok((base, records)) = gateway.records(&agent).await {
                let _ = updates.send(Update::Loaded { base, records });
            }
            let _ = updates.send(Update::Status(format!("deleted {agent}")));
        });
    }

    fn cancel(&mut self) {
        let Some(turn) = self.running.clone() else {
            return;
        };
        self.status = format!("canceling {turn}…");
        let (gateway, updates) = (self.gateway.clone(), self.updates.clone());
        let agent = self.agent.clone();
        tokio::spawn(async move {
            if let Err(e) = gateway.cancel(&agent, &turn).await {
                let _ = updates.send(Update::Status(format!("cancel: {e}")));
            }
        });
    }
}

fn loading(agent: &str) -> String {
    format!("loading {agent}…")
}

fn running(turn: &str) -> String {
    format!("running {turn}…")
}

/// How far into the journal `records` after `base` reach.
fn head(base: Seq, records: &[(Seq, Record)]) -> Seq {
    records.last().map_or(base, |(seq, _)| *seq)
}

#[cfg(test)]
pub mod tests {
    use std::sync::mpsc::Receiver;

    use agent_gateway::wire::Completion;

    use super::*;

    /// An app whose gateway refuses every connection.
    pub fn offline() -> (App, Receiver<Update>) {
        let (updates, calls) = std::sync::mpsc::channel();
        let gateway = GatewayClient::new("http://127.0.0.1:1", "alice", "assistant").unwrap();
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
    async fn the_agent_opens_and_its_load_lands() {
        let (mut app, _calls) = offline();
        assert_eq!(
            (app.agent.as_str(), app.status.as_str()),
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
        assert!(first.starts_with("t-") && first.ends_with("-1"), "{first}");
        assert_eq!(app.input, "");

        app.apply(Update::Loaded {
            base: Seq::ZERO,
            records: vec![record(1, "WorkspaceReset".into())],
        });
        assert_eq!(app.status, format!("running {first}…"));
        app.apply(Update::Stream(StreamUpdate::Records(vec![
            record(1, "WorkspaceReset".into()),
            record(2, "WorkspaceReset".into()),
        ])));
        assert_eq!(seqs(&app), [1, 2], "the stream replays what the load held");
        app.apply(Update::Stream(StreamUpdate::Lost("timed out".to_string())));
        assert_eq!(app.status, "timed out · re-attaching…");
        app.apply(Update::Stream(StreamUpdate::Truncated(Seq::new(5))));
        assert_eq!(app.status, format!("running {first}…"));
        app.apply(Update::Stream(StreamUpdate::Records(vec![record(
            6,
            "WorkspaceReset".into(),
        )])));
        assert_eq!((app.base, seqs(&app)), (Seq::new(5), vec![6]));

        app.key(KeyCode::Char('x'));
        app.key(KeyCode::Enter);
        assert_eq!(app.running.as_ref(), Some(&first), "no second run");
        app.key(KeyCode::Esc);
        assert_eq!(app.status, format!("canceling {first}…"));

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

    /// An agent keeps its turn ids, and another client may have named them.
    #[tokio::test]
    async fn two_clients_never_share_a_turn_id() {
        let turn = || {
            let (mut app, _calls) = offline();
            enter(&mut app, "continue");
            app.running.expect("a run is in flight")
        };
        assert_ne!(turn(), turn());
    }

    fn loaded(base: u64, seqs: &[u64]) -> Update {
        let records = seqs.iter().map(|seq| record(*seq, "WorkspaceReset".into()));
        Update::Loaded {
            base: Seq::new(base),
            records: records.collect(),
        }
    }

    #[tokio::test]
    async fn a_load_that_lands_late_replaces_nothing_newer() {
        let (mut app, _calls) = offline();
        enter(&mut app, "hi");
        let streamed = [1, 2, 3].map(|seq| record(seq, "WorkspaceReset".into()));
        app.apply(Update::Stream(StreamUpdate::Records(streamed.into())));
        app.apply(Update::Ended(Ok(Ok(Completion::new("ok", 15)))));
        app.apply(loaded(0, &[1]));
        assert_eq!(seqs(&app), [1, 2, 3]);
        assert_eq!(app.status, "done: 15 tokens");
    }

    #[tokio::test]
    async fn a_delete_during_a_run_clears_the_transcript() {
        let (mut app, _calls) = offline();
        app.apply(loaded(0, &[1, 2]));
        enter(&mut app, "hi");
        app.apply(loaded(5, &[]));
        assert_eq!((app.base, seqs(&app)), (Seq::new(5), vec![]));
        // What the run's stream still held is gone too.
        let late = vec![record(3, "WorkspaceReset".into())];
        app.apply(Update::Stream(StreamUpdate::Records(late)));
        assert!(app.records.is_empty());
    }

    fn enter(app: &mut App, line: &str) {
        line.chars().for_each(|c| app.key(KeyCode::Char(c)));
        app.key(KeyCode::Enter);
    }

    // The reports are awaited on a blocking channel, so the calls need a
    // thread of their own.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_is_not_a_turn_and_a_delete_waits_for_its_confirmation() {
        let (mut app, calls) = offline();
        enter(&mut app, "/archive");
        assert_eq!((app.running.as_ref(), app.input.as_str()), (None, ""));
        assert_eq!(app.status, "archiving demo…");
        enter(&mut app, " /unarchive ");
        assert_eq!((app.running.as_ref(), app.input.as_str()), (None, ""));
        assert_eq!(app.status, "unarchiving demo…");

        enter(&mut app, "/delete");
        assert!(app.confirming_delete);
        assert!(app.status.starts_with("delete demo for good?"));
        app.key(KeyCode::Char('n'));
        assert_eq!(
            (
                app.confirming_delete,
                app.status.as_str(),
                app.input.as_str()
            ),
            (false, "kept demo", "")
        );

        enter(&mut app, "/delete");
        app.key(KeyCode::Enter);
        assert_eq!(
            (app.confirming_delete, app.status.as_str()),
            (false, "deleting demo…")
        );
        // The gateway is offline, so each call reports its failure.
        let failed = |update: Update| match update {
            Update::Status(status) => status,
            _ => panic!("a failed call reports a status"),
        };
        let wait = std::time::Duration::from_secs(10);
        let mut reports: Vec<String> = (0..4)
            .map(|_| calls.recv_timeout(wait).expect("a report"))
            .map(failed)
            .collect();
        reports.sort();
        assert!(reports[0].starts_with("archiving demo: "), "{reports:?}");
        assert!(reports[1].starts_with("delete demo: "), "{reports:?}");
        assert!(reports[2].starts_with("load demo: "), "{reports:?}");
        assert!(reports[3].starts_with("unarchiving demo: "), "{reports:?}");

        // A line that only starts like a command is a prompt.
        enter(&mut app, "/delete the file");
        assert!(app.running.is_some() && !app.confirming_delete);
    }
}
