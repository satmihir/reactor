//! reactor runs many re:agent Sessions for one consumer that embeds it. A session is a re:agent
//! Session in a process and git worktree of its own, with labels only the consumer reads.
//! reactor starts, stops and resumes sessions, hands their host-tool calls to the consumer,
//! keeps one durable event stream across them, and meters what they spend.

mod claude;
mod client;
mod follow;
mod host_tools;
mod meter;
mod process;
mod registry;
/// The seat program, which serves one session from a process of its own.
pub mod seat;
mod viewer;
mod watch;
mod worktree;

pub use meter::{Price, UsageRow};
pub use reagent::session_api::{
    EntryView, HostTool, HostToolOutcome, SavedEntryPage, SavedSession, Usage,
};
pub use viewer::Viewer;

use process::Seat;
use reagent::session_api::{CommandInfo, RunInfo, SessionSnapshot};
use reagent::session_socket::Request;
use registry::{Registry, Row};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// REOPEN_AT is how many commands an opening admits before reactor reopens it at its next idle
/// moment, short of the 256 receipts re:agent keeps per opening.
const REOPEN_AT: usize = 224;

/// SOCKET_PATH bounds a Unix socket path; macOS allows 104 bytes.
const SOCKET_PATH: usize = 100;

/// Labels are the consumer's opaque key/value strings on a session.
pub type Labels = BTreeMap<String, String>;

/// ToolHandler answers every host-tool call of every session.
pub type ToolHandler = dyn Fn(&ToolCall) -> HostToolOutcome + Send + Sync;

/// Config says where reactor keeps its files and how it runs seats.
#[derive(Clone, Debug)]
pub struct Config {
    /// dir holds the registry, reactor's socket, seat logs and the worktrees reactor makes.
    pub dir: PathBuf,
    /// seat is the program and leading arguments that run the seat program, such as
    /// `reactor seat`, or the consumer's own binary in a mode that calls `seat::main`.
    pub seat: Vec<OsString>,
    /// seat_env is added to each seat's environment, such as provider endpoints and keys.
    pub seat_env: Vec<(OsString, OsString)>,
    /// idle_exit is how long a seat has nothing to do before its process exits.
    pub idle_exit: Duration,
    /// unwatched_limit is how long a seat's Runs go on with no reactor open to meter them
    /// before the seat cancels them. A running seat keeps the limit it was started with.
    pub unwatched_limit: Duration,
    /// claude says how seats of the Claude Code harness run Claude Code.
    pub claude: Claude,
}

/// Claude says how seats of the Claude Code harness run Claude Code.
#[derive(Clone, Debug)]
pub struct Claude {
    /// program is the Claude Code executable, looked up on the seat's PATH when it is a bare
    /// name. reactor never installs it or signs it in.
    pub program: OsString,
    /// env is added to Claude Code's environment. Before it is, every inherited variable whose
    /// name starts with `ANTHROPIC_` or `CLAUDE` is taken out, except `CLAUDE_CODE_OAUTH_TOKEN`
    /// and `CLAUDE_CONFIG_DIR`, so that Claude Code signs in with the subscription it was
    /// logged in to and not with a key the consumer happens to hold. Name a key or an endpoint
    /// here to use one on purpose.
    pub env: Vec<(OsString, OsString)>,
    /// setting_sources is Claude Code's `--setting-sources`: which of the user's, the
    /// project's and the local settings it loads. The default, `project`, reads the
    /// workspace's own CLAUDE.md and settings and nothing of the user's.
    pub setting_sources: String,
}

impl Default for Claude {
    fn default() -> Self {
        Self {
            program: "claude".into(),
            env: Vec::new(),
            setting_sources: "project".into(),
        }
    }
}

impl Config {
    /// New keeps files in `dir`, runs seats with `seat`, lets them idle ten minutes, and lets
    /// their Runs go on for a minute with no reactor open.
    pub fn new(dir: impl Into<PathBuf>, seat: Vec<OsString>) -> Self {
        Self {
            dir: dir.into(),
            seat,
            seat_env: Vec::new(),
            idle_exit: Duration::from_secs(600),
            unwatched_limit: Duration::from_secs(60),
            claude: Claude::default(),
        }
    }
}

/// Harness is the agent program a session runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Harness {
    /// Reagent is re:agent, built into the seat program.
    #[default]
    Reagent,
    /// ClaudeCode is the Claude Code program the user installed and signed in to, which the
    /// seat runs and drives.
    ClaudeCode,
}

/// Spec says what session `start` makes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Spec {
    /// harness is the agent program; a session keeps it for its whole life.
    #[serde(default)]
    pub harness: Harness,
    pub workspace: Workspace,
    /// model is a re:agent catalog model, or for Claude Code one of its model names (`fable`,
    /// `opus`, `sonnet`, `haiku` or a full `claude-…` ID); a session keeps it for its whole life.
    pub model: String,
    /// effort is one the catalog lists for the model, or None for the model's default. Claude
    /// Code takes `low`, `medium`, `high`, `xhigh` or `max`.
    pub effort: Option<String>,
    /// instructions replace re:agent's own rules, up to 32 KiB. Claude Code keeps its own
    /// rules and is given these after them.
    pub instructions: Option<String>,
    pub permissions: Permissions,
    /// host_tools are tools the consumer answers through `on_tool`.
    pub host_tools: Vec<HostTool>,
    pub labels: Labels,
}

/// Workspace is where a session works.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Workspace {
    /// Worktree is a new worktree of `repo` on a new branch `branch` made from `base`.
    Worktree {
        repo: PathBuf,
        base: String,
        branch: String,
    },
    /// Existing is a folder reactor uses as it is and never removes.
    Existing(PathBuf),
}

/// Permissions say what the session's model may do.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Permissions {
    /// read_only withholds every writing tool and commands.
    pub read_only: bool,
    /// commands offers `exec` and `git_do`.
    pub commands: bool,
    pub web_search: bool,
    /// agents offers re:agent's built-in agents, which the model starts and directs itself.
    /// They may run on models other than the session's, and have no host tools.
    #[serde(default)]
    pub agents: bool,
}

impl Default for Permissions {
    fn default() -> Self {
        Self {
            read_only: false,
            commands: true,
            web_search: false,
            agents: false,
        }
    }
}

/// State is where a session is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Starting,
    /// Idle has no Run; its process may have exited and starts again on the next call.
    Idle,
    Working,
    /// Stopped was stopped by the consumer and resumes on the next call.
    Stopped,
    /// Lost had its process die during a Run, whose effects are unknown; nothing is retried.
    Lost,
    Retired,
}

/// SessionInfo describes one session.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionInfo {
    pub id: String,
    pub state: State,
    pub labels: Labels,
    pub model: String,
    pub workspace: PathBuf,
    pub branch: Option<String>,
    /// pid is the seat process's while one runs.
    pub pid: Option<u32>,
    /// agent_session is the re:agent Session ID, once a seat has opened it.
    pub agent_session: Option<String>,
}

/// RunEnd is how a Run ended.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunEnd {
    pub run: String,
    /// status is re:agent's terminal status, or `lost` when the process died during the Run.
    pub status: String,
    pub reason: String,
    pub reply: String,
    pub steps: u64,
    pub tool_calls: u64,
    pub usage: Usage,
    /// cost prices `usage` at the session's model, or is None when the model has no price.
    pub cost: Option<f64>,
}

/// Event is one entry of reactor's stream, ordered by `seq` across all sessions.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: u64,
    pub at_ms: u64,
    /// session is None for events about all sessions, such as the budget's.
    pub session: Option<String>,
    pub labels: Labels,
    pub kind: String,
    pub payload: Value,
}

/// ToolCall is one host-tool call a session's model made.
#[derive(Clone, Debug)]
pub struct ToolCall {
    pub session: String,
    pub labels: Labels,
    /// call_id is the same each time the same call is asked again.
    pub call_id: String,
    pub name: String,
    pub arguments: Value,
    /// retry is true when this call was handed out before and no answer came back, such as
    /// when the consumer restarted while answering it. Its effects may already have happened.
    pub retry: bool,
}

/// Error is a refused or failed call; `code` is a stable snake_case category, re:agent's own
/// where it comes from re:agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    pub code: String,
    pub message: String,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}

impl From<String> for Error {
    fn from(message: String) -> Self {
        error("internal", message)
    }
}

pub(crate) fn error(code: &str, message: impl Into<String>) -> Error {
    Error {
        code: code.into(),
        message: message.into(),
    }
}

/// Check_model refuses a model or effort the harness does not have. re:agent's catalog decides
/// for re:agent, which would itself accept anything and let the provider fail on every Run.
fn check_model(harness: Harness, model: &str, effort: Option<&str>) -> Result<(), Error> {
    if harness == Harness::ClaudeCode {
        return claude::check_model(model, effort).map_err(|e| error("invalid_argument", e));
    }
    let info = reagent::catalog::model_info(model);
    if info.is_null() {
        let models = reagent::catalog::models();
        let models = models.as_array().into_iter().flatten();
        let known: Vec<&str> = models.filter_map(|m| m["id"].as_str()).collect();
        return Err(error(
            "invalid_argument",
            format!(
                "re:agent has no model {model:?}; it has {}",
                known.join(", ")
            ),
        ));
    }
    let efforts = info["efforts"].as_array().into_iter().flatten();
    let efforts: Vec<&str> = efforts.filter_map(Value::as_str).collect();
    match effort {
        Some(effort) if !efforts.contains(&effort) => Err(error(
            "invalid_argument",
            format!(
                "{model} has no effort {effort:?}; it has {}",
                efforts.join(", ")
            ),
        )),
        _ => Ok(()),
    }
}

/// Reactor is the consumer's handle; clones share it.
#[derive(Clone)]
pub struct Reactor {
    inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub(crate) config: Config,
    pub(crate) db: Mutex<Registry>,
    /// changed wakes waiters on `db` when an event is recorded or a seat has gone.
    pub(crate) changed: Condvar,
    pub(crate) seats: Mutex<HashMap<String, Arc<Seat>>>,
    /// gates serialise the calls that start, use or end one session's process.
    gates: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    pub(crate) handler: Mutex<Option<Arc<ToolHandler>>>,
    listening: Mutex<bool>,
    /// lock is held for as long as this reactor has `dir` open.
    _lock: watch::Lock,
}

impl Inner {
    pub(crate) fn gate(&self, id: &str) -> Arc<Mutex<()>> {
        self.gates
            .lock()
            .unwrap()
            .entry(id.into())
            .or_default()
            .clone()
    }
}

impl Reactor {
    /// Open opens reactor's folder, follows the sessions whose seats still run and settles
    /// the ones whose seats ended while no reactor was watching.
    pub fn open(config: Config) -> Result<Self, Error> {
        if config.seat.is_empty() {
            return Err(error("invalid_argument", "config.seat names no program"));
        }
        std::fs::create_dir_all(config.dir.join("logs"))
            .map_err(|e| error("unavailable", format!("make {}: {e}", config.dir.display())))?;
        if config.dir.join("host.sock").as_os_str().len() > SOCKET_PATH {
            return Err(error(
                "invalid_argument",
                format!(
                    "{} is too long a path for a Unix socket",
                    config.dir.display()
                ),
            ));
        }
        let lock = watch::claim(&config.dir)?;
        let db = Registry::open(&config.dir.join("reactor.db"))?;
        let inner = Arc::new(Inner {
            config,
            db: Mutex::new(db),
            changed: Condvar::new(),
            seats: Mutex::new(HashMap::new()),
            gates: Mutex::new(HashMap::new()),
            handler: Mutex::new(None),
            listening: Mutex::new(false),
            _lock: lock,
        });
        let reactor = Self { inner };
        reactor.recover()?;
        Ok(reactor)
    }

    fn recover(&self) -> Result<(), Error> {
        let inner = &self.inner;
        let (running, starting) = {
            let db = inner.db.lock().unwrap();
            let starting: Vec<Row> = db
                .sessions(&Labels::new())?
                .into_iter()
                .filter(|r| r.state == "starting" && r.agent.is_none())
                .collect();
            (db.with_process()?, starting)
        };
        for row in starting {
            self.retired(&row, false, Some("its start was interrupted"))?;
        }
        for row in running {
            let (Some(pid), Some(agent), Some(socket)) = (row.pid, row.agent, row.socket) else {
                continue;
            };
            if !client::answers(&socket) {
                follow::gone(inner, &row.id, None, pid, &agent);
                continue;
            }
            let seat = Arc::new(Seat::new(pid, agent, socket));
            inner
                .seats
                .lock()
                .unwrap()
                .insert(row.id.clone(), seat.clone());
            follow::start(inner.clone(), row.id, seat);
        }
        Ok(())
    }

    /// On_tool sets the handler for every host-tool call and starts taking calls; set it right
    /// after `open`. Seats whose calls arrive before it wait for it, up to a minute.
    pub fn on_tool(
        &self,
        handler: impl Fn(&ToolCall) -> HostToolOutcome + Send + Sync + 'static,
    ) -> Result<(), Error> {
        *self.inner.handler.lock().unwrap() = Some(Arc::new(handler));
        let mut listening = self.inner.listening.lock().unwrap();
        if !*listening {
            host_tools::listen(&self.inner)?;
            *listening = true;
        }
        Ok(())
    }

    /// Start makes the session's worktree, starts its process and returns its ID.
    pub fn start(&self, spec: Spec) -> Result<String, Error> {
        check_model(spec.harness, &spec.model, spec.effort.as_deref())?;
        let inner = &self.inner;
        let id = reagent::types::new_id();
        let (workspace, branch) = match &spec.workspace {
            Workspace::Worktree { repo, base, branch } => {
                let path = inner.config.dir.join("worktrees").join(&id);
                worktree::add(repo, base, branch, &path)
                    .map_err(|e| error("invalid_argument", e))?;
                (path, Some(branch.clone()))
            }
            Workspace::Existing(path) => (path.clone(), None),
        };
        {
            let db = inner.db.lock().unwrap();
            db.insert_session(&id, &spec, &workspace, branch.is_some())?;
            db.event(
                Some(&id),
                "session_started",
                json!({"workspace": workspace, "branch": branch, "model": spec.model}),
            )?;
            inner.changed.notify_all();
        }
        let gate = inner.gate(&id);
        let _held = gate.lock().unwrap();
        let opening = seat::Opening::New(seat::Open::of(&spec, workspace.clone()));
        match self.spawn(&id, spec.harness, opening) {
            Ok(_) => Ok(id),
            Err(e) => {
                let row = inner.db.lock().unwrap().session(&id)?.unwrap();
                if let Workspace::Worktree { repo, branch, .. } = &spec.workspace {
                    // Nothing was done on the branch yet, so it goes with the worktree.
                    let _ = worktree::remove(repo, &workspace);
                    let _ = worktree::delete_branch(repo, branch);
                }
                self.retired(&row, branch.is_some(), Some(&e.message))?;
                Err(e)
            }
        }
    }

    /// Adopt takes over a session the agent program saved without reactor: `agent` is its
    /// re:agent Session ID, or its Claude Code session ID. Nothing starts until the next call
    /// that needs a process, which resumes it. `spec.workspace` must be the `Existing` folder
    /// it worked in. A re:agent Session keeps the model and permissions it was saved with,
    /// whatever `spec` says; a Claude Code one goes on with those in `spec`. Its past is
    /// neither charged nor turned into events. Refused with `conflict` if reactor has it
    /// already, and with `busy` while another process has a re:agent Session open; Claude Code
    /// has no such lock, so the caller must know that no other process runs the session.
    pub fn adopt(&self, spec: Spec, agent: &str) -> Result<String, Error> {
        let inner = &self.inner;
        let Workspace::Existing(workspace) = spec.workspace.clone() else {
            return Err(error(
                "invalid_argument",
                "an adopted session works where it did before",
            ));
        };
        let saved = match spec.harness {
            Harness::ClaudeCode => {
                check_model(spec.harness, &spec.model, spec.effort.as_deref())?;
                None
            }
            Harness::Reagent => {
                let saved = process::saved(&inner.config, agent)
                    .map_err(|e| error("unavailable", e))?
                    .ok_or_else(|| error("not_found", format!("no re:agent Session {agent}")))?;
                if saved.open {
                    return Err(error(
                        "busy",
                        format!("another process has re:agent Session {agent} open"),
                    ));
                }
                Some(saved)
            }
        };
        let id = reagent::types::new_id();
        let db = inner.db.lock().unwrap();
        let known = db.sessions(&Labels::new())?;
        if known.iter().any(|row| row.agent.as_deref() == Some(agent)) {
            return Err(error(
                "conflict",
                format!("reactor already has session {agent}"),
            ));
        }
        if spec.harness == Harness::ClaudeCode {
            let open = seat::Open::of(&spec, workspace.clone());
            claude::adopt(&inner.config.dir, &id, agent, open)
                .map_err(|e| error("invalid_argument", e))?;
        }
        db.insert_adopted(&id, &spec, &workspace, agent, saved.as_ref())?;
        db.event(
            Some(&id),
            "session_adopted",
            json!({"workspace": workspace, "agent_session": agent, "model": spec.model}),
        )?;
        inner.changed.notify_all();
        Ok(id)
    }

    /// Spawn starts a seat for `opening` and follows it. The caller holds the session's gate.
    fn spawn(
        &self,
        id: &str,
        harness: Harness,
        opening: seat::Opening,
    ) -> Result<Arc<Seat>, Error> {
        let inner = &self.inner;
        let launch = seat::Launch {
            session: id.into(),
            dir: inner.config.dir.clone(),
            idle_exit: inner.config.idle_exit,
            unwatched_limit: inner.config.unwatched_limit,
            opening,
            harness,
            claude: (harness == Harness::ClaudeCode).then(|| claude::Program::of(&inner.config)),
        };
        let log = inner.config.dir.join("logs").join(format!("{id}.log"));
        let ready =
            process::launch(&inner.config, &log, &launch).map_err(|e| error("unavailable", e))?;
        let seat = Arc::new(Seat::new(
            ready.pid,
            ready.agent.clone(),
            ready.socket.clone(),
        ));
        {
            let db = inner.db.lock().unwrap();
            db.set_process(id, &ready.agent, &ready.socket, ready.pid)?;
            db.set_state(id, "idle")?;
            db.event(Some(id), "process_started", json!({"pid": ready.pid}))?;
            inner.changed.notify_all();
        }
        inner.seats.lock().unwrap().insert(id.into(), seat.clone());
        follow::start(inner.clone(), id.into(), seat.clone());
        Ok(seat)
    }

    /// Ensure returns the session's running seat, starting one if it has none. There is no
    /// resume call: this is how a session resumes. The caller holds the session's gate.
    fn ensure(&self, id: &str) -> Result<Arc<Seat>, Error> {
        let row = self.row(id)?;
        if row.state == "retired" {
            return Err(error("retired", format!("session {id} is retired")));
        }
        let current = self.inner.seats.lock().unwrap().get(id).cloned();
        if let Some(seat) = current {
            if !seat.ending() && client::alive(&seat.call::<SessionSnapshot>(&Request::GetSnapshot))
            {
                seat.touch();
                return Ok(seat);
            }
            self.wait_ended(&seat);
        }
        let agent = row
            .agent
            .ok_or_else(|| error("unavailable", format!("session {id} never opened")))?;
        self.spawn(id, row.spec.harness, seat::Opening::Resume(agent))
    }

    /// Ready is `ensure` for a call that admits a command: an opening near re:agent's
    /// command limit is reopened first, once it has no live Run.
    fn ready(&self, id: &str) -> Result<Arc<Seat>, Error> {
        let seat = self.ensure(id)?;
        if seat.commands.load(Ordering::Acquire) < REOPEN_AT {
            return Ok(seat);
        }
        let snapshot: SessionSnapshot = seat.call(&Request::GetSnapshot)?;
        if !snapshot.live_runs.is_empty() {
            return Ok(seat);
        }
        seat.end(&self.inner.config, "reopen");
        self.wait_ended(&seat);
        self.ensure(id)
    }

    /// Wait_ended waits until a seat's process is gone and settled, killing it after a minute.
    fn wait_ended(&self, seat: &Seat) {
        let inner = &self.inner;
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut db = inner.db.lock().unwrap();
        while !seat.ended.load(Ordering::Acquire) {
            if Instant::now() >= deadline {
                drop(db);
                if seat.running(&inner.config) {
                    process::signal(seat.pid, libc::SIGKILL);
                }
                db = inner.db.lock().unwrap();
            }
            db = inner
                .changed
                .wait_timeout(db, Duration::from_secs(1))
                .unwrap()
                .0;
        }
    }

    fn row(&self, id: &str) -> Result<Row, Error> {
        viewer::row(&self.inner.db.lock().unwrap(), id)
    }

    /// Stop cancels the session's live work and ends its process; the session stays resumable.
    pub fn stop(&self, id: &str) -> Result<(), Error> {
        let gate = self.inner.gate(id);
        let _held = gate.lock().unwrap();
        let row = self.row(id)?;
        if row.state == "retired" {
            return Err(error("retired", format!("session {id} is retired")));
        }
        let current = self.inner.seats.lock().unwrap().get(id).cloned();
        if let Some(seat) = current {
            seat.end(&self.inner.config, "stop");
            self.wait_ended(&seat);
        }
        let db = self.inner.db.lock().unwrap();
        db.set_state(id, "stopped")?;
        db.event(Some(id), "session_stopped", json!({}))?;
        self.inner.changed.notify_all();
        Ok(())
    }

    /// Retire ends the session for good, removing the worktree reactor made for it when asked.
    /// The worktree's branch is kept.
    pub fn retire(&self, id: &str, remove_worktree: bool) -> Result<(), Error> {
        let gate = self.inner.gate(id);
        let _held = gate.lock().unwrap();
        let row = self.row(id)?;
        if row.state == "retired" {
            return Ok(());
        }
        let current = self.inner.seats.lock().unwrap().get(id).cloned();
        if let Some(seat) = current {
            seat.end(&self.inner.config, "retire");
            self.wait_ended(&seat);
        }
        let mut removal = Ok(());
        if let (true, true, Workspace::Worktree { repo, .. }) =
            (remove_worktree, row.made_worktree, &row.spec.workspace)
        {
            removal = worktree::remove(repo, &row.workspace);
        }
        self.retired(&row, removal.is_ok() && remove_worktree, None)?;
        removal.map_err(|e| error("unavailable", e))
    }

    fn retired(&self, row: &Row, removed: bool, reason: Option<&str>) -> Result<(), Error> {
        let db = self.inner.db.lock().unwrap();
        db.set_state(&row.id, "retired")?;
        db.event(
            Some(&row.id),
            "session_retired",
            json!({"worktree_removed": removed, "reason": reason}),
        )?;
        self.inner.changed.notify_all();
        Ok(())
    }

    /// List describes the sessions carrying every one of `labels`, oldest first.
    pub fn list(&self, labels: &Labels) -> Result<Vec<SessionInfo>, Error> {
        viewer::list(&self.inner.db.lock().unwrap(), labels)
    }

    /// Status describes one session.
    pub fn status(&self, id: &str) -> Result<SessionInfo, Error> {
        viewer::status(&self.inner.db.lock().unwrap(), id)
    }

    /// Send gives the session a message. It starts a Run, or queues behind the one in
    /// progress, and returns the Run's ID.
    pub fn send(&self, id: &str, text: &str, note: Option<&str>) -> Result<String, Error> {
        self.send_once(id, &reagent::types::new_id(), text, note)
    }

    /// Send_once is `send` for a consumer whose own caller may repeat a request: while the
    /// session's process runs, the same `request_id` is the same message, sent once, and
    /// returns the same Run.
    pub fn send_once(
        &self,
        id: &str,
        request_id: &str,
        text: &str,
        note: Option<&str>,
    ) -> Result<String, Error> {
        let gate = self.inner.gate(id);
        let _held = gate.lock().unwrap();
        self.affordable()?;
        let seat = self.ready(id)?;
        let request = Request::SendMessage {
            request_id: request_id.into(),
            text: text.into(),
            note: note.map(Into::into),
        };
        let info: CommandInfo = seat.call(&request)?;
        seat.commands.fetch_add(1, Ordering::AcqRel);
        seat.touch();
        let run = info
            .run
            .ok_or_else(|| error("internal", "the message was admitted without a Run"))?;
        self.inner.db.lock().unwrap().add_run(id, &run)?;
        Ok(run.run_id)
    }

    /// Steer gives guidance to the Run in progress, applied at its next settled boundary.
    pub fn steer(&self, id: &str, run: &str, text: &str) -> Result<(), Error> {
        let gate = self.inner.gate(id);
        let _held = gate.lock().unwrap();
        self.affordable()?;
        let (reference, end) = self.run(id, run)?;
        if end.is_some() {
            return Err(error("conflict", format!("Run {run} has ended")));
        }
        let seat = self.ensure(id)?;
        let request = Request::Steer {
            request_id: reagent::types::new_id(),
            run: reference,
            text: text.into(),
        };
        seat.call::<CommandInfo>(&request)?;
        seat.commands.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Ask puts a side question to the session's model, about its own work, without tools and
    /// without touching its history, and returns the answer.
    pub fn ask(&self, id: &str, question: &str) -> Result<String, Error> {
        let (seat, run) = {
            let gate = self.inner.gate(id);
            let _held = gate.lock().unwrap();
            self.affordable()?;
            let seat = self.ready(id)?;
            let request = Request::Ask {
                request_id: reagent::types::new_id(),
                question: question.into(),
            };
            let info: CommandInfo = seat.call(&request)?;
            seat.commands.fetch_add(1, Ordering::AcqRel);
            let run = info
                .run
                .ok_or_else(|| error("internal", "the question was admitted without a Run"))?;
            (seat, run)
        };
        let info: RunInfo = client::call(&seat.socket, &Request::WaitRun { run })?;
        seat.touch();
        let result = info
            .result
            .ok_or_else(|| error("internal", "the question ended without a result"))?;
        let model = meter::priced_model(&self.inner, &self.row(id)?);
        // A side question's usage is not in the session's running total.
        let usage = &result.usage;
        let gap = !usage.known || usage.unreported_attempts > 0;
        meter::charge(&self.inner, id, &model, "ask", usage, gap);
        if result.status != "completed" {
            return Err(error(&result.status, result.reason));
        }
        Ok(String::from_utf8_lossy(&result.reply).into_owned())
    }

    /// Cancel asks a Run to stop; it ends with status `cancelled` once it has.
    pub fn cancel(&self, id: &str, run: &str) -> Result<(), Error> {
        let (reference, end) = self.run(id, run)?;
        let seat = self.inner.seats.lock().unwrap().get(id).cloned();
        // With no process, the Run has ended or is being settled.
        let (None, Some(seat)) = (end, seat) else {
            return Ok(());
        };
        seat.call::<RunInfo>(&Request::CancelRun { run: reference })?;
        Ok(())
    }

    /// Wait blocks until a Run has ended and says how.
    pub fn wait(&self, id: &str, run: &str) -> Result<RunEnd, Error> {
        let inner = &self.inner;
        let mut db = inner.db.lock().unwrap();
        loop {
            match db.run(id, run)? {
                None => return Err(error("not_found", format!("no Run {run} in {id}"))),
                Some((_, Some(end))) => return Ok(end),
                Some((_, None)) => {}
            }
            db = inner.changed.wait(db).unwrap();
        }
    }

    fn run(
        &self,
        id: &str,
        run: &str,
    ) -> Result<(reagent::session_api::RunRef, Option<RunEnd>), Error> {
        self.inner
            .db
            .lock()
            .unwrap()
            .run(id, run)?
            .ok_or_else(|| error("not_found", format!("no Run {run} in {id}")))
    }

    /// Events returns the events after `cursor` (zero for all) of sessions carrying every one
    /// of `labels`, waiting up to `wait` for one when there are none yet. The next cursor is
    /// the last event's `seq`.
    pub fn events(
        &self,
        cursor: u64,
        labels: &Labels,
        wait: Duration,
    ) -> Result<Vec<Event>, Error> {
        let inner = &self.inner;
        let deadline = Instant::now() + wait;
        let mut db = inner.db.lock().unwrap();
        loop {
            let events = db.events(cursor, labels, 256)?;
            let now = Instant::now();
            if !events.is_empty() || now >= deadline {
                return Ok(events);
            }
            db = inner.changed.wait_timeout(db, deadline - now).unwrap().0;
        }
    }

    /// Saved returns what is stored for the session, whether or not a process serves it: when
    /// it last changed, its first message, how its last Run ended and its total usage. None
    /// until its process has first saved it.
    pub fn saved(&self, id: &str) -> Result<Option<SavedSession>, Error> {
        viewer::saved(&self.inner.config, &self.inner.db, id)
    }

    /// Read returns a page of the session's history ending before Entry `before`, or its
    /// latest page; the page's `start` is the `before` of the page preceding it.
    pub fn read(&self, id: &str, before: Option<u64>) -> Result<SavedEntryPage, Error> {
        viewer::read(&self.inner.config, &self.inner.db, id, before)
    }

    /// Set_prices replaces the price table, by model; usage is priced when it is recorded.
    pub fn set_prices(&self, table: BTreeMap<String, Price>) -> Result<(), Error> {
        let db = self.inner.db.lock().unwrap();
        db.set_setting("prices", &serde_json::to_value(table).unwrap())?;
        Ok(())
    }

    /// Set_budget sets how many dollars all sessions may spend, or lifts the limit with None.
    /// Once spending reaches it, live Runs are cancelled and new work is refused until it is
    /// raised.
    pub fn set_budget(&self, dollars: Option<f64>) -> Result<(), Error> {
        meter::set_budget(&self.inner, dollars).map_err(Into::into)
    }

    /// Usage totals tokens and dollars by session and model for sessions carrying `labels`.
    pub fn usage(&self, labels: &Labels) -> Result<Vec<UsageRow>, Error> {
        Ok(self.inner.db.lock().unwrap().usage(labels)?)
    }

    fn affordable(&self) -> Result<(), Error> {
        if meter::exhausted(&self.inner) {
            return Err(error(
                "budget_exhausted",
                "the budget is spent; raise it to start more work",
            ));
        }
        Ok(())
    }
}
