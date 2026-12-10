//! `agent-tui`: a terminal client of an `agent-gateway`.
//!
//! It opens one session, the one its argument names or a new one, sends it a
//! turn, shows the records the run commits as they stream in, and cancels the
//! run. It speaks the edge's HTTP/SSE surface (`docs/agent-gateway-spec.md`) and holds
//! no durable state: [`client`] makes the calls, [`app`] holds what they
//! return, and [`ui`] draws it.

mod app;
mod client;
mod ui;

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::mpsc::Receiver;
use std::time::Duration;

use crossterm::event;
use crossterm::event::Event;
use crossterm::event::KeyCode;
use crossterm::event::KeyEventKind;
use crossterm::event::KeyModifiers;
use ratatui::DefaultTerminal;

use crate::app::App;
use crate::app::Update;
use crate::client::Gateway;

const USAGE: &str = "\
usage:
  agent-tui [options] [session]

The session to open; without one, a new session with a random id.

options (defaults in parentheses):
  --url <base>       gateway base url, http(s)://host[:port]  (http://127.0.0.1:8080)
  --token <t>        tenant bearer token; $AGENT_TOKEN, else (anonymous)
  --kind <k>         agent kind to address                    (assistant)

Keys: type a prompt and press Enter · Esc cancels the run · PgUp/PgDn scroll
the transcript · Ctrl-C quits.";

/// How long a gateway update can wait for the next redraw.
const TICK: Duration = Duration::from_millis(50);

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if matches!(args.first().map(String::as_str), Some("--help" | "-h")) {
        println!("{USAGE}");
        return;
    }
    if let Err(message) = run(&args) {
        eprintln!("error: {message}\n\n{USAGE}");
        std::process::exit(1);
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let mut url = "http://127.0.0.1:8080".to_string();
    let mut token = std::env::var("AGENT_TOKEN").unwrap_or_else(|_| "anonymous".to_string());
    let mut kind = "assistant".to_string();
    let mut session = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("{arg} requires a value"));
        match arg.as_str() {
            "--url" => url = value()?.clone(),
            "--token" => token = value()?.clone(),
            "--kind" => kind = value()?.clone(),
            flag if flag.starts_with('-') => return Err(format!("unknown flag: {flag}")),
            _ if session.is_some() => return Err(format!("unexpected argument: {arg}")),
            _ => session = Some(arg.clone()),
        }
    }
    let session = session.unwrap_or_else(new_session);
    let (updates, calls) = std::sync::mpsc::channel();
    let mut app = App::new(Gateway::new(&url, &token, &kind)?, updates, session);

    let mut terminal = ratatui::init();
    let result = drive(&mut terminal, &mut app, &calls);
    ratatui::restore();
    result.map_err(|e| format!("terminal: {e}"))
}

/// A random session id, so that the first prompt creates a new session. The
/// randomness is the seed std draws from the system for its hash maps: the
/// tree's lints keep the wall clock out of reach.
fn new_session() -> String {
    let id = RandomState::new().hash_one(std::process::id());
    format!("s-{id:016x}")
}

/// Draw the app and feed it updates and keys until Ctrl-C.
fn drive(
    terminal: &mut DefaultTerminal,
    app: &mut App,
    calls: &Receiver<Update>,
) -> std::io::Result<()> {
    loop {
        calls.try_iter().for_each(|update| app.apply(update));
        terminal.draw(|frame| ui::render(frame, app))?;
        if !event::poll(TICK)? {
            continue;
        }
        match event::read()? {
            Event::Key(key) if key.kind != KeyEventKind::Press => {}
            Event::Key(key) if !key.modifiers.contains(KeyModifiers::CONTROL) => app.key(key.code),
            Event::Key(key) if key.code == KeyCode::Char('c') => return Ok(()),
            _ => {}
        }
    }
}
