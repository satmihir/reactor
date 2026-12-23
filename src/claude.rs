//! The Claude Code harness. A seat of this harness serves the same socket requests a re:agent
//! seat does, for one session, by running Claude Code (`claude -p`) as a child process and
//! speaking its stream-json input and output. It keeps the session's history and usage in a
//! folder of its own under reactor's, and never reads Claude Code's own transcript files.

use crate::registry::{now_ms, Registry};
use crate::seat::{Launch, Open, Opening};
use crate::{host_tools, watch, Config};
use reagent::session_api::{
    AutoInfo, BlockView, CommandInfo, CommandState, ContentBytes, ContextSummary, EntryContent,
    EntryCursor, EntryPage, EntryView, EventCursor, EventKind, EventPage, HostToolCall,
    ObservationEvent, ObservationStamp, RunInfo, RunKind, RunRef, RunResult, RunState,
    SavedEntryPage, SavedSession, SessionLifecycle, SessionRef, SessionSnapshot, ToolOutcomeView,
    Usage, UserAttribution, UserInputKind,
};
use reagent::session_socket::Request;
use reagent::types::new_id;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// SERVER names the MCP server Claude Code reaches the consumer's host tools through.
const SERVER: &str = "host";

/// PREFIX is what Claude Code puts before a host tool's name.
const PREFIX: &str = "mcp__host__";

/// KEPT_EVENTS is how many change events an opening keeps for readers that fall behind.
const KEPT_EVENTS: usize = 4096;

/// ENTRY_TEXT bounds the text one history Entry keeps of a tool's result.
const ENTRY_TEXT: usize = 64 << 10;

/// INTERRUPTED is how long an interrupted turn may take to end before the process is killed.
const INTERRUPTED: Duration = Duration::from_secs(15);

/// EFFORTS are the efforts Claude Code takes.
const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

/// UNATTENDED are tools that reach outside the session or wait on a person, which no
/// orchestrated session is given.
const UNATTENDED: [&str; 10] = [
    "AskUserQuestion",
    "CronCreate",
    "CronDelete",
    "CronList",
    "EnterWorktree",
    "ExitWorktree",
    "PushNotification",
    "RemoteTrigger",
    "SavePlugin",
    "ScheduleWakeup",
];

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn stop(_: libc::c_int) {
    STOP.store(true, Ordering::Release);
}

/// Program is how a seat runs Claude Code, as reactor hands it over on the launch line.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Program {
    pub program: PathBuf,
    pub env: Vec<(String, String)>,
    pub setting_sources: String,
    /// seat is the program and leading arguments that run the seat program, which Claude Code
    /// starts again in its `mcp` mode to reach host tools.
    pub seat: Vec<String>,
}

impl Program {
    pub fn of(config: &Config) -> Self {
        let text = |s: &std::ffi::OsString| s.to_string_lossy().into_owned();
        Self {
            program: PathBuf::from(&config.claude.program),
            env: config
                .claude
                .env
                .iter()
                .map(|(k, v)| (text(k), text(v)))
                .collect(),
            setting_sources: config.claude.setting_sources.clone(),
            seat: config.seat.iter().map(text).collect(),
        }
    }
}

/// Check_model refuses what is plainly not a Claude Code model or effort. Claude Code itself
/// decides which models an account may use, when the first Run starts.
pub(crate) fn check_model(model: &str, effort: Option<&str>) -> Result<(), String> {
    let family = ["fable", "opus", "sonnet", "haiku"].contains(&model);
    if !family && !(model.starts_with("claude-") && model.len() > 7) {
        return Err(format!(
            "Claude Code has no model {model:?}; name fable, opus, sonnet, haiku or a full claude-… ID"
        ));
    }
    match effort {
        Some(effort) if !EFFORTS.contains(&effort) => Err(format!(
            "Claude Code has no effort {effort:?}; it has {}",
            EFFORTS.join(", ")
        )),
        _ => Ok(()),
    }
}

/// Tokens are what one model has used, as Claude Code counts them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Tokens {
    /// input is input read fresh: neither read from the cache nor written to it.
    pub input: i64,
    pub cache_read: i64,
    /// cache_write is all input written to the cache.
    pub cache_write: i64,
    /// cache_write_1h is the part of `cache_write` kept for an hour, which costs more.
    pub cache_write_1h: i64,
    pub output: i64,
}

impl Tokens {
    fn add(&mut self, more: &Tokens) {
        self.input += more.input;
        self.cache_read += more.cache_read;
        self.cache_write += more.cache_write;
        self.cache_write_1h += more.cache_write_1h;
        self.output += more.output;
    }

    fn largest(&mut self, other: &Tokens) {
        self.input = self.input.max(other.input);
        self.cache_read = self.cache_read.max(other.cache_read);
        self.cache_write = self.cache_write.max(other.cache_write);
        self.cache_write_1h = self.cache_write_1h.max(other.cache_write_1h);
        self.output = self.output.max(other.output);
    }

    pub fn nothing(&self) -> bool {
        *self == Tokens::default()
    }

    /// Grown is how far these totals are past `seen`, never less than nothing.
    pub fn grown(&self, seen: &Tokens) -> Tokens {
        Tokens {
            input: (self.input - seen.input).max(0),
            cache_read: (self.cache_read - seen.cache_read).max(0),
            cache_write: (self.cache_write - seen.cache_write).max(0),
            cache_write_1h: (self.cache_write_1h - seen.cache_write_1h).max(0),
            output: (self.output - seen.output).max(0),
        }
    }

    /// Usage puts the counts in re:agent's shape, where input includes what the cache gave
    /// and took.
    pub fn usage(&self) -> Usage {
        Usage {
            known: true,
            input_tokens: self.input + self.cache_read + self.cache_write,
            cached_input_tokens: self.cache_read,
            output_tokens: self.output,
            reasoning_tokens: 0,
            unreported_attempts: 0,
        }
    }

    /// Of_message reads the usage on one of Claude Code's assistant messages.
    fn of_message(usage: &Value) -> Tokens {
        let n = |v: &Value| v.as_i64().unwrap_or(0);
        Tokens {
            input: n(&usage["input_tokens"]),
            cache_read: n(&usage["cache_read_input_tokens"]),
            cache_write: n(&usage["cache_creation_input_tokens"]),
            cache_write_1h: n(&usage["cache_creation"]["ephemeral_1h_input_tokens"]),
            output: n(&usage["output_tokens"]),
        }
    }

    /// Of_models reads the per-model totals on one of Claude Code's turn results.
    fn of_models(models: &Value) -> BTreeMap<String, Tokens> {
        let n = |v: &Value| v.as_i64().unwrap_or(0);
        let models = models.as_object().into_iter().flatten();
        models
            .map(|(model, u)| {
                let tokens = Tokens {
                    input: n(&u["inputTokens"]),
                    cache_read: n(&u["cacheReadInputTokens"]),
                    cache_write: n(&u["cacheCreationInputTokens"]),
                    cache_write_1h: n(&u["cacheCreationEphemeral1hInputTokens"]),
                    output: n(&u["outputTokens"]),
                };
                (model.clone(), tokens)
            })
            .collect()
    }
}

/// Saved is what a Claude Code seat keeps of its session in `state.json`, for the next seat to
/// resume from and for reactor to read whether or not a seat runs.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Saved {
    /// session is reactor's session ID.
    pub session: String,
    /// claude_session is Claude Code's session ID, which reactor knows the session by.
    pub claude_session: String,
    pub open: Open,
    /// started is true once Claude Code has saved the session, so the next process resumes it.
    pub started: bool,
    /// phase is `tool` while a Run is in progress and `idle` otherwise.
    pub phase: String,
    pub last_status: String,
    pub last_reason: String,
    pub first_message: String,
    pub entries: u64,
    /// model is the model Claude Code says it runs, once it has said so.
    pub model: String,
    /// usage totals what each model has used over the session's whole life.
    pub usage: BTreeMap<String, Tokens>,
    /// child is the Claude Code process, while the seat believes one runs.
    pub child: Option<u32>,
    pub modified_at_ms: u64,
}

impl Saved {
    fn new(session: &str, claude_session: &str, open: Open, started: bool) -> Self {
        Self {
            session: session.into(),
            claude_session: claude_session.into(),
            model: open.model.clone(),
            open,
            started,
            phase: "idle".into(),
            last_status: String::new(),
            last_reason: String::new(),
            first_message: String::new(),
            entries: 0,
            usage: BTreeMap::new(),
            child: None,
            modified_at_ms: now_ms(),
        }
    }
}

/// Adopt makes the folder of a session Claude Code already has, so a seat resumes it. Its
/// history here starts empty, since Claude Code's own transcript is never read.
pub(crate) fn adopt(
    dir: &Path,
    session: &str,
    claude_session: &str,
    open: Open,
) -> Result<(), String> {
    // The ID names a folder here and goes on Claude Code's command line.
    let uuid = claude_session.len() == 36
        && claude_session.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        });
    if !uuid {
        return Err(format!(
            "{claude_session:?} is not a Claude Code session ID"
        ));
    }
    let folder = folder(dir, claude_session);
    std::fs::create_dir_all(&folder).map_err(|e| format!("make {}: {e}", folder.display()))?;
    let saved = Saved::new(session, claude_session, open, true);
    std::fs::write(
        folder.join("state.json"),
        serde_json::to_vec(&saved).unwrap(),
    )
    .map_err(|e| format!("write in {}: {e}", folder.display()))
}

/// Folder is where a Claude Code session's seat keeps its files.
pub(crate) fn folder(dir: &Path, claude_session: &str) -> PathBuf {
    dir.join("claude").join(claude_session)
}

fn load(folder: &Path) -> Option<Saved> {
    serde_json::from_slice(&std::fs::read(folder.join("state.json")).ok()?).ok()
}

/// Usage reads a Claude Code session's totals by model, for reactor to charge.
pub(crate) fn usage(dir: &Path, claude_session: &str) -> Option<BTreeMap<String, Tokens>> {
    Some(load(&folder(dir, claude_session))?.usage)
}

/// Model reads the model a Claude Code session says it runs.
pub(crate) fn model(dir: &Path, claude_session: &str) -> Option<String> {
    Some(load(&folder(dir, claude_session))?.model)
}

fn flock(file: &File, how: libc::c_int) -> bool {
    unsafe { libc::flock(file.as_raw_fd(), how | libc::LOCK_NB) == 0 }
}

/// Saved answers `seat saved` for a Claude Code session, or None when `id` is not one. The
/// session is open while a seat holds its lease.
pub(crate) fn saved(dir: &Path, id: &str) -> Option<SavedSession> {
    let folder = folder(dir, id);
    let saved = load(&folder)?;
    let open = match File::open(folder.join("lease")) {
        Ok(lease) => !flock(&lease, libc::LOCK_SH),
        Err(_) => false,
    };
    let mut total = Tokens::default();
    saved.usage.values().for_each(|t| total.add(t));
    Some(SavedSession {
        session_id: saved.claude_session,
        origin: "reactor".into(),
        workspace: saved.open.workspace.to_string_lossy().into_owned(),
        model: saved.model,
        reasoning_effort: saved.open.effort.unwrap_or_default(),
        modified_at_ms: saved.modified_at_ms,
        first_message: saved.first_message,
        open,
        phase: saved.phase,
        blocked: String::new(),
        last_status: saved.last_status,
        last_reason: saved.last_reason,
        usage: total.usage(),
        entries: saved.entries,
    })
}

fn journal(folder: &Path) -> Vec<EntryView> {
    let text = std::fs::read_to_string(folder.join("entries.jsonl")).unwrap_or_default();
    // A line cut short by a crash is the last one, and is dropped.
    text.lines()
        .map_while(|line| serde_json::from_str(line).ok())
        .collect()
}

/// Entries answers `seat entries` for a Claude Code session, or None when `id` is not one.
pub(crate) fn entries(
    dir: &Path,
    id: &str,
    before: Option<u64>,
    limit: usize,
) -> Option<Result<SavedEntryPage, String>> {
    let folder = folder(dir, id);
    load(&folder)?;
    if !(1..=100).contains(&limit) {
        return Some(Err("page limit must be between 1 and 100".into()));
    }
    let all = journal(&folder);
    let total = all.len() as u64;
    let end = before.unwrap_or(total).min(total);
    let start = end.saturating_sub(limit as u64);
    Some(Ok(SavedEntryPage {
        session_id: id.into(),
        entries: all[start as usize..end as usize].to_vec(),
        start,
        total,
    }))
}

/// Uuid makes a random version 4 UUID, which Claude Code wants for session and message IDs.
fn uuid() -> String {
    let h = format!("{}{}", new_id(), new_id());
    format!(
        "{}-{}-4{}-a{}-{}",
        &h[0..8],
        &h[8..12],
        &h[13..16],
        &h[17..20],
        &h[20..32]
    )
}

fn bytes(text: &str) -> ContentBytes {
    ContentBytes {
        bytes: text.as_bytes().to_vec(),
        original_bytes: text.len() as u64,
        omitted_bytes: 0,
    }
}

/// Clipped keeps the start of a long text and says how much it left out.
fn clipped(text: &str, limit: usize) -> ContentBytes {
    if text.len() <= limit {
        return bytes(text);
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    ContentBytes {
        bytes: text.as_bytes()[..end].to_vec(),
        original_bytes: text.len() as u64,
        omitted_bytes: (text.len() - end) as u64,
    }
}

fn no_usage() -> Usage {
    Tokens::default().usage()
}

/// Frame is one user message written to Claude Code that it has not finished with.
struct Frame {
    id: String,
    /// started is true once Claude Code has taken the message into a turn.
    started: bool,
}

/// Run is one Run of this opening.
struct Run {
    run: RunRef,
    kind: RunKind,
    request_id: String,
    state: RunState,
    cancel_requested: bool,
    steps: u64,
    tool_calls: u64,
    activity: String,
    tokens: Tokens,
    result: Option<RunResult>,
    /// text is the message that starts the Run, kept for when it is written to Claude Code.
    text: String,
    frames: Vec<Frame>,
    /// outcome is the latest turn result Claude Code gave while this Run was the current one.
    outcome: Option<Value>,
    /// reply is the latest text the model wrote in this Run.
    reply: String,
    messages: HashSet<String>,
    /// retried is true once the Run's message was written again to a second process.
    retried: bool,
    interrupted: Option<Instant>,
    /// asking is the process answering a side question.
    asking: Option<u32>,
}

impl Run {
    fn new(run: RunRef, kind: RunKind, request_id: &str, text: &str) -> Self {
        Self {
            run,
            kind,
            request_id: request_id.into(),
            state: RunState::Queued,
            cancel_requested: false,
            steps: 0,
            tool_calls: 0,
            activity: String::new(),
            tokens: Tokens::default(),
            result: None,
            text: text.into(),
            frames: Vec::new(),
            outcome: None,
            reply: String::new(),
            messages: HashSet::new(),
            retried: false,
            interrupted: None,
            asking: None,
        }
    }

    fn info(&self) -> RunInfo {
        RunInfo {
            run: self.run.clone(),
            kind: self.kind,
            source: None,
            trace_path: None,
            request_id: self.request_id.clone(),
            state: self.state,
            cancel_requested: self.cancel_requested,
            steps: self.steps,
            tool_calls: self.tool_calls,
            activity: self.activity.clone(),
            usage: self.tokens.usage(),
            result: self.result.clone(),
        }
    }

    fn live(&self) -> bool {
        self.state != RunState::Terminal
    }
}

/// Child is the running Claude Code process.
struct Child {
    pid: u32,
    stdin: ChildStdin,
    /// generation tells this process's output from an earlier one's.
    generation: u64,
    /// spoke is true once the process has written anything.
    spoke: bool,
}

/// Core is everything a seat knows, under one lock.
struct Core {
    saved: Saved,
    folder: PathBuf,
    opening: SessionRef,
    runs: Vec<Run>,
    queue: VecDeque<String>,
    current: Option<String>,
    events: VecDeque<ObservationEvent>,
    sequence: u64,
    revision: u64,
    entries: Vec<EntryView>,
    journal: File,
    child: Option<Child>,
    generation: u64,
    /// calls names the tool of each call Claude Code has made, to label its result.
    calls: HashMap<String, String>,
    /// live is the usage of each model message since the last turn result.
    live: HashMap<String, (String, Tokens)>,
    /// settled is what the session had used by its last turn result. Each result adds what
    /// Claude Code says the turn used. Claude Code's own running totals are not used: a
    /// resumed process starts them from the session's past or from nothing, depending on how
    /// the process before it ended.
    settled: BTreeMap<String, Tokens>,
    /// limit is the plan's rate-limit status as Claude Code last gave it.
    limit: String,
    /// lifecycle is true once Claude Code has said when it takes and finishes messages.
    lifecycle: bool,
    stderr: String,
    closing: bool,
    /// drained is true once a reader has been told the opening ended.
    drained: bool,
}

/// Seat is one running Claude Code seat.
struct Seat {
    core: Mutex<Core>,
    changed: Condvar,
    program: Program,
    /// dir is reactor's folder.
    dir: PathBuf,
}

fn refuse(code: &str, message: impl Into<String>) -> Value {
    json!({"error": {"code": code, "message": message.into()}})
}

impl Core {
    fn stamp(&self) -> ObservationStamp {
        ObservationStamp {
            revision: self.revision,
            event_cursor: self.cursor(),
            observed_at_ms: now_ms(),
        }
    }

    fn cursor(&self) -> EventCursor {
        EventCursor {
            session: self.opening.clone(),
            sequence: self.sequence,
        }
    }

    fn context(&self) -> ContextSummary {
        ContextSummary {
            history_generation: 1,
            entry_count: self.entries.len() as u64,
            settled: self.current.is_none(),
            effects_unknown: false,
            components: Vec::new(),
        }
    }

    fn event(&mut self, change: EventKind, entries: bool) {
        self.sequence += 1;
        self.revision += 1;
        let event = ObservationEvent {
            cursor: self.cursor(),
            revision: self.revision,
            observed_at_ms: now_ms(),
            change,
            entries_available: entries.then(|| self.context()),
            history_rewritten: false,
            context_available: false,
            agents_generation: None,
        };
        self.events.push_back(event);
        if self.events.len() > KEPT_EVENTS {
            self.events.pop_front();
        }
    }

    fn changed(&mut self, id: &str, entries: bool) {
        let Some(run) = self.runs.iter().find(|r| r.run.run_id == id) else {
            return;
        };
        let change = EventKind::RunChanged {
            run: run.run.clone(),
            state: run.state,
            activity: run.activity.clone(),
        };
        self.event(change, entries);
    }

    fn run(&mut self, id: &str) -> Option<&mut Run> {
        self.runs.iter_mut().find(|r| r.run.run_id == id)
    }

    fn current(&mut self) -> Option<&mut Run> {
        let id = self.current.clone()?;
        self.run(&id)
    }

    /// Entry appends one Entry to the session's history, in memory and in the journal.
    fn entry(&mut self, run: Option<RunRef>, step: Option<u64>, content: EntryContent) {
        let mut view = EntryView {
            index: self.entries.len() as u64,
            observed: self.stamp(),
            run,
            step,
            original_bytes: 0,
            content,
        };
        view.original_bytes = serde_json::to_vec(&view.content).map_or(0, |b| b.len() as u64);
        let mut line = serde_json::to_vec(&view).unwrap();
        line.push(b'\n');
        if let Err(e) = self.journal.write_all(&line) {
            eprintln!("reactor seat: write the journal: {e}");
        }
        self.entries.push(view);
        self.saved.entries = self.entries.len() as u64;
    }

    /// Totals is what each model has used over the session's life, as far as is known now.
    fn totals(&self) -> BTreeMap<String, Tokens> {
        let mut totals = self.settled.clone();
        for (model, tokens) in self.live.values() {
            totals.entry(model.clone()).or_default().add(tokens);
        }
        totals.retain(|_, tokens| !tokens.nothing());
        totals
    }

    /// Totals_live is what each model has used since the last turn result.
    fn totals_live(&self) -> BTreeMap<String, Tokens> {
        let mut totals: BTreeMap<String, Tokens> = BTreeMap::new();
        for (model, tokens) in self.live.values() {
            totals.entry(model.clone()).or_default().add(tokens);
        }
        totals
    }

    /// Save writes `state.json` whole, so a reader never sees half of it.
    fn save(&mut self) {
        self.saved.usage = self.totals();
        self.saved.child = self.child.as_ref().map(|c| c.pid);
        self.saved.modified_at_ms = now_ms();
        let path = self.folder.join("state.json");
        let temp = self.folder.join("state.json.new");
        let written = std::fs::write(&temp, serde_json::to_vec(&self.saved).unwrap())
            .and_then(|_| std::fs::rename(&temp, &path));
        if let Err(e) = written {
            eprintln!("reactor seat: save {}: {e}", path.display());
        }
    }

    fn write(&mut self, frame: &Value) -> Result<(), String> {
        let child = self.child.as_mut().ok_or("Claude Code is not running")?;
        let mut line = frame.to_string();
        line.push('\n');
        child
            .stdin
            .write_all(line.as_bytes())
            .and_then(|_| child.stdin.flush())
            .map_err(|e| format!("write to Claude Code: {e}"))
    }

    /// Say writes a user message to Claude Code for `run` and notes it in the history.
    fn say(&mut self, id: &str, text: &str, kind: UserInputKind) -> Result<(), String> {
        let frame = uuid();
        self.write(&json!({
            "type": "user",
            "uuid": frame,
            "session_id": self.saved.claude_session,
            "parent_tool_use_id": null,
            "message": {"role": "user", "content": [{"type": "text", "text": text}]},
        }))?;
        let Some(run) = self.run(id) else {
            return Ok(());
        };
        run.frames.push(Frame {
            id: frame,
            started: false,
        });
        let (target, request_id) = (run.run.clone(), run.request_id.clone());
        let content = EntryContent::User {
            text: bytes(text),
            source: bytes("reactor"),
            attribution: Some(UserAttribution {
                request_id,
                target: target.clone(),
                kind,
                boundary_step: None,
            }),
            plan: bytes(""),
            workspace: None,
            roster: None,
        };
        self.entry(Some(target), None, content);
        Ok(())
    }

    /// Finish ends a Run and tells whoever watches.
    fn finish(&mut self, id: &str, status: &str, reason: &str, reply: &str) {
        let Some(run) = self.run(id) else {
            return;
        };
        if run.state == RunState::Terminal {
            return;
        }
        run.state = RunState::Terminal;
        run.activity = String::new();
        run.frames.clear();
        run.result = Some(RunResult {
            status: status.into(),
            reason: reason.into(),
            reply: reply.as_bytes().to_vec(),
            suggested_reply: None,
            steps: run.steps,
            tool_calls: run.tool_calls,
            usage: run.tokens.usage(),
            router_usage: None,
            tree_cost: None,
            effects: Vec::new(),
            web_searches: 0,
            sources: Vec::new(),
            resumable: true,
        });
        let conversation = run.kind == RunKind::Conversation;
        self.queue.retain(|queued| queued != id);
        if self.current.as_deref() == Some(id) {
            self.current = None;
        }
        if conversation {
            self.saved.phase = "idle".into();
            self.saved.last_status = status.into();
            self.saved.last_reason = reason.into();
            self.changed(id, true);
        } else {
            self.revision += 1;
        }
        self.save();
    }

    /// Conclude ends the current Run from the turn result Claude Code gave for it.
    fn conclude(&mut self) {
        let Some(run) = self.current() else {
            return;
        };
        let Some(outcome) = run.outcome.clone() else {
            return;
        };
        let failed = outcome["is_error"].as_bool().unwrap_or(false)
            || outcome["subtype"].as_str().is_some_and(|s| s != "success");
        let said = outcome["result"].as_str().unwrap_or("").to_owned();
        let reply = if said.is_empty() || failed {
            run.reply.clone()
        } else {
            said.clone()
        };
        let cancelled = run.cancel_requested && failed;
        let id = run.run.run_id.clone();
        let limited = outcome["api_error_status"] == 429 || self.limit == "rejected";
        let (status, reason) = if cancelled {
            ("cancelled", "the Run was cancelled".to_owned())
        } else if !failed {
            ("completed", String::new())
        } else {
            let errors: Vec<&str> = outcome["errors"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let reason = if !said.is_empty() {
                said
            } else if !errors.is_empty() {
                errors.join("; ")
            } else {
                format!(
                    "Claude Code ended the turn: {}",
                    outcome["subtype"].as_str().unwrap_or("error")
                )
            };
            (if limited { "rate_limited" } else { "failed" }, reason)
        };
        self.finish(&id, status, &reason, &reply);
    }

    /// Assistant takes one line of a model message: its usage always, and for the session's
    /// own model its text and tool calls. An agent the model started is metered and not shown.
    fn assistant(&mut self, frame: &Value) {
        let message = &frame["message"];
        let model = message["model"].as_str().unwrap_or("").to_owned();
        let id = message["id"].as_str().unwrap_or("").to_owned();
        if !id.is_empty() && !model.is_empty() && !model.starts_with('<') {
            // A message's lines repeat its usage while the output count grows.
            let tokens = Tokens::of_message(&message["usage"]);
            let slot = self.live.entry(id.clone()).or_insert((model, tokens));
            slot.1.largest(&tokens);
        }
        if !frame["parent_tool_use_id"].is_null() {
            return;
        }
        let Some(run) = self.current() else {
            return;
        };
        if !id.is_empty() && run.messages.insert(id) {
            run.steps += 1;
        }
        let (target, step) = (run.run.clone(), run.steps);
        let mut blocks = Vec::new();
        let mut omitted = 0;
        let mut calls = Vec::new();
        for block in message["content"].as_array().into_iter().flatten() {
            match block["type"].as_str().unwrap_or("") {
                "text" => {
                    let text = block["text"].as_str().unwrap_or("");
                    if text.is_empty() {
                        continue;
                    }
                    run.reply = text.into();
                    run.activity = "replying".into();
                    blocks.push(BlockView::Text { text: bytes(text) });
                }
                "tool_use" => {
                    let name = block["name"].as_str().unwrap_or("");
                    let name = name.strip_prefix(PREFIX).unwrap_or(name);
                    let call = block["id"].as_str().unwrap_or("");
                    run.tool_calls += 1;
                    run.activity = name.into();
                    calls.push((call.to_owned(), name.to_owned()));
                    blocks.push(BlockView::ToolCall {
                        call_id: bytes(call),
                        name: bytes(name),
                        arguments: bytes(&block["input"].to_string()),
                    });
                }
                _ => omitted += 1,
            }
        }
        self.calls.extend(calls);
        if blocks.is_empty() {
            return;
        }
        let content = EntryContent::Assistant {
            blocks,
            omitted_blocks: omitted,
            native_bytes_omitted: 0,
        };
        self.entry(Some(target.clone()), Some(step), content);
        self.changed(&target.run_id, true);
    }

    /// User takes the tool results Claude Code reports; its echo of a message is not news.
    fn user(&mut self, frame: &Value) {
        if frame["isReplay"] == true || !frame["parent_tool_use_id"].is_null() {
            return;
        }
        let Some(run) = self.current() else {
            return;
        };
        let (target, step) = (run.run.clone(), run.steps);
        run.activity = "thinking".into();
        let mut any = false;
        for block in frame["message"]["content"].as_array().into_iter().flatten() {
            if block["type"] != "tool_result" {
                continue;
            }
            let call = block["tool_use_id"].as_str().unwrap_or("");
            let text = match &block["content"] {
                Value::String(text) => text.clone(),
                Value::Array(parts) => {
                    let texts = parts.iter().filter_map(|p| p["text"].as_str());
                    texts.collect::<Vec<_>>().join("\n")
                }
                _ => String::new(),
            };
            let failed = block["is_error"] == true;
            let message = clipped(&text, ENTRY_TEXT);
            let content = EntryContent::Tool {
                call_id: bytes(call),
                name: bytes(self.calls.get(call).map_or("", String::as_str)),
                outcome: ToolOutcomeView {
                    ok: !failed,
                    code: bytes(if failed { "error" } else { "" }),
                    truncated: message.omitted_bytes > 0,
                    message,
                    data: bytes(""),
                    workspace: bytes(""),
                    effect: bytes(""),
                    effect_unknown: false,
                },
            };
            self.entry(Some(target.clone()), Some(step), content);
            any = true;
        }
        if any {
            self.changed(&target.run_id, true);
        }
    }

    /// Result takes the end of a turn: Claude Code's own totals, and the current Run's outcome.
    fn result(&mut self, frame: &Value) {
        // What the turn used replaces the count kept while it ran, which lacks the models
        // that write no messages and the last of each message's output.
        let turn = &frame["model_usage_since_last_result"];
        let used = match turn.is_object() {
            true => Tokens::of_models(turn),
            false => self.totals_live(),
        };
        self.live.clear();
        for (model, tokens) in &used {
            self.settled.entry(model.clone()).or_default().add(tokens);
        }
        self.saved.started = true;
        let lifecycle = self.lifecycle;
        let Some(run) = self.current() else {
            return;
        };
        for tokens in used.values() {
            run.tokens.add(tokens);
        }
        run.outcome = Some(frame.clone());
        // A cancelled Run ends with this turn, whatever else was written for it. Without
        // word of when messages finish, every Run ends with its turn.
        if run.cancel_requested || !lifecycle {
            let stray = run.frames.iter().any(|f| !f.started);
            run.frames.clear();
            if stray {
                // A message Claude Code still holds would start a turn nobody asked for.
                self.end_child(libc::SIGKILL);
            }
        }
    }

    /// Command takes word of a message being taken into a turn or finished with.
    fn command(&mut self, frame: &Value) {
        self.lifecycle = true;
        let id = frame["command_uuid"].as_str().unwrap_or("");
        let state = frame["state"].as_str().unwrap_or("");
        for run in &mut self.runs {
            match state {
                "queued" => {}
                "started" => {
                    if let Some(f) = run.frames.iter_mut().find(|f| f.id == id) {
                        f.started = true;
                    }
                }
                _ => run.frames.retain(|f| f.id != id),
            }
        }
    }

    /// Limited takes the plan's rate-limit status and reports a change in reactor's stream.
    fn limited(&mut self, frame: &Value, dir: &Path) {
        let info = &frame["rate_limit_info"];
        let status = info["status"].as_str().unwrap_or("").to_owned();
        if status.is_empty() || status == self.limit {
            return;
        }
        let before = std::mem::replace(&mut self.limit, status.clone());
        if status == "allowed" && before.is_empty() {
            return;
        }
        let payload = json!({
            "status": status,
            "window": info["rateLimitType"],
            "resets_at": info["resetsAt"],
        });
        let session = self.saved.session.clone();
        let recorded = Registry::open(&dir.join("reactor.db"))
            .and_then(|db| db.event(Some(&session), "plan_limit", payload));
        if let Err(e) = recorded {
            eprintln!("reactor seat: record the plan limit: {e}");
        }
    }

    fn system(&mut self, frame: &Value) {
        match frame["subtype"].as_str().unwrap_or("") {
            "init" => {
                if let Some(model) = frame["model"].as_str() {
                    self.saved.model = model.into();
                }
                self.saved.started = true;
            }
            "compact_boundary" => {
                let Some(run) = self.current() else {
                    return;
                };
                let run = run.run.clone();
                let reason = frame["compact_metadata"]["trigger"].as_str();
                self.event(
                    EventKind::PreTurnCompaction {
                        run,
                        status: "completed".into(),
                        reason: reason.map(Into::into),
                        context_percent: 0,
                        summary_bytes: 0,
                        replaced_entries: 0,
                    },
                    false,
                );
            }
            _ => {}
        }
    }

    /// End_child signals Claude Code's whole process group, which holds the commands it runs.
    fn end_child(&mut self, signal: libc::c_int) {
        if let Some(child) = &self.child {
            unsafe {
                libc::kill(-(child.pid as libc::pid_t), signal);
            }
        }
    }

    fn live_runs(&self) -> Vec<RunInfo> {
        let live = self.runs.iter().filter(|r| r.live());
        live.map(Run::info).collect()
    }

    fn snapshot(&self) -> SessionSnapshot {
        let open = &self.saved.open;
        let running = self.runs.iter().any(|r| r.state == RunState::Running);
        let lifecycle = match (self.closing, running) {
            (true, _) => SessionLifecycle::Closing,
            (false, true) => SessionLifecycle::Running,
            (false, false) => SessionLifecycle::Idle,
        };
        let active = self.current.as_ref().and_then(|id| {
            let run = self.runs.iter().find(|r| &r.run.run_id == id)?;
            Some(run.run.clone())
        });
        SessionSnapshot {
            session: self.opening.clone(),
            event_cursor: self.cursor(),
            observed_at_ms: now_ms(),
            context: self.context(),
            replacement_session: None,
            revision: self.revision,
            lifecycle,
            active_conversation_run: active,
            active_control_request_id: None,
            live_runs: self.live_runs(),
            pending_request_ids: Vec::new(),
            pending_workspace_approval: None,
            mcp_consent_pending: false,
            mcp_notice: None,
            model: self.saved.model.clone(),
            provider: "claude-code".into(),
            reasoning_effort: open.effort.clone().unwrap_or_default(),
            fast: false,
            auth_mode: "claude-code".into(),
            read_only: open.permissions.read_only,
            tool_free: false,
            web_search: open.permissions.web_search,
            image_generation: false,
            exec: open.permissions.commands,
            plan: false,
            auto: AutoInfo {
                enabled: false,
                fallback: None,
                allowed_routes: Vec::new(),
                usage: no_usage(),
                attempts: 0,
                data_sharing_notice: String::new(),
            },
            workspace: open.workspace.clone(),
            approved_workspaces: Vec::new(),
            ordinary_user_turns: 0,
            last_trace: None,
            // reactor charges a Claude Code session from its totals by model, in the folder.
            usage: no_usage(),
            last_request: no_usage(),
            context_window_override: None,
            max_steps: 0,
            max_tool_calls: 0,
            context_window_tokens: None,
            blocked: None,
            persistence_error: None,
            checkpoint_enabled: true,
            recovery_notice: None,
        }
    }
}

/// Disallowed lists the tools a session's permissions withhold.
fn disallowed(open: &Open) -> Vec<&'static str> {
    let mut tools = UNATTENDED.to_vec();
    let permissions = &open.permissions;
    if permissions.read_only {
        tools.extend(["Edit", "Write", "NotebookEdit"]);
    }
    if permissions.read_only || !permissions.commands {
        tools.extend(["Bash", "Monitor"]);
    }
    if !permissions.web_search {
        tools.extend(["WebSearch", "WebFetch"]);
    }
    if !permissions.agents {
        tools.extend(["Task", "Agent", "Workflow", "SendMessage", "ListAgents"]);
    }
    tools
}

/// Environment gives a Claude Code process the seat's environment without the variables that
/// would change how it signs in or make it think it runs inside another Claude Code.
fn environment(command: &mut Command, program: &Program) {
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        let ours = name.starts_with("ANTHROPIC_") || name.starts_with("CLAUDE");
        if ours && name != "CLAUDE_CODE_OAUTH_TOKEN" && name != "CLAUDE_CONFIG_DIR" {
            command.env_remove(&key);
        }
    }
    // A host tool may wait as long as the consumer takes to answer it.
    command.env("MCP_TOOL_TIMEOUT", "86400000");
    command.env("CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT", "86400000");
    command.envs(program.env.iter().map(|(k, v)| (k, v)));
}

impl Seat {
    /// Spawn starts Claude Code for the session and reads what it writes on threads of their
    /// own. The caller holds the lock.
    fn spawn(self: &Arc<Self>, core: &mut Core) -> Result<(), String> {
        let open = core.saved.open.clone();
        let mut command = Command::new(&self.program.program);
        command.args([
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
            "--replay-user-messages",
            "--permission-mode",
            "bypassPermissions",
            "--strict-mcp-config",
        ]);
        command.args(["--setting-sources", &self.program.setting_sources]);
        command.args(["--model", &open.model]);
        if let Some(effort) = &open.effort {
            command.args(["--effort", effort]);
        }
        if !open.host_tools.is_empty() {
            command
                .arg("--mcp-config")
                .arg(core.folder.join("mcp.json"));
        }
        command.args(["--disallowedTools", &disallowed(&open).join(",")]);
        if let Some(instructions) = &open.instructions {
            command.args(["--append-system-prompt", instructions]);
        }
        let how = if core.saved.started {
            "--resume"
        } else {
            "--session-id"
        };
        command.args([how, &core.saved.claude_session]);
        environment(&mut command, &self.program);
        let mut child = command
            .current_dir(&open.workspace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .map_err(|e| format!("start {}: {e}", self.program.program.display()))?;
        core.generation += 1;
        let generation = core.generation;
        core.child = Some(Child {
            pid: child.id(),
            stdin: child.stdin.take().unwrap(),
            generation,
            spoke: false,
        });
        core.stderr.clear();
        core.save();
        let stderr = child.stderr.take().unwrap();
        let seat = self.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                eprintln!("claude: {line}");
                if !line.trim().is_empty() {
                    seat.core.lock().unwrap().stderr = line;
                }
            }
        });
        let stdout = child.stdout.take().unwrap();
        let seat = self.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(frame) = serde_json::from_str::<Value>(&line) {
                    seat.frame(generation, &frame);
                }
            }
            let status = child.wait();
            seat.gone(
                generation,
                status.map_or("unknown".into(), |s| s.to_string()),
            );
        });
        Ok(())
    }

    /// Frame takes one line Claude Code wrote.
    fn frame(self: &Arc<Self>, generation: u64, frame: &Value) {
        let mut core = self.core.lock().unwrap();
        match &mut core.child {
            Some(child) if child.generation == generation => child.spoke = true,
            _ => return,
        }
        match frame["type"].as_str().unwrap_or("") {
            "system" => core.system(frame),
            "assistant" => core.assistant(frame),
            "user" => core.user(frame),
            "result" => core.result(frame),
            "command_lifecycle" => core.command(frame),
            "rate_limit_event" => core.limited(frame, &self.dir),
            _ => {}
        }
        let ended = core
            .current()
            .is_some_and(|run| run.outcome.is_some() && run.frames.is_empty());
        if ended {
            core.conclude();
            self.pump(&mut core);
        } else if frame["type"] != "command_lifecycle" {
            core.save();
        }
        self.changed.notify_all();
    }

    /// Gone takes the end of a Claude Code process. A Run it was in the middle of failed,
    /// unless the process never spoke: then it may only have been started the wrong way, to
    /// make a session that exists or resume one that does not, and is started the other way.
    fn gone(self: &Arc<Self>, generation: u64, status: String) {
        let mut core = self.core.lock().unwrap();
        let Some(child) = &core.child else {
            return;
        };
        if child.generation != generation {
            return;
        }
        let spoke = child.spoke;
        core.child = None;
        // What the process used since its last result is all that will be known of it.
        core.settled = core.totals();
        core.live.clear();
        let closing = core.closing;
        let stderr = core.stderr.clone();
        if let Some(run) = core.current() {
            let id = run.run.run_id.clone();
            let cancelled = run.cancel_requested;
            if !spoke && !run.retried && !cancelled && !closing {
                run.retried = true;
                run.frames.clear();
                let text = run.text.clone();
                core.saved.started = !core.saved.started;
                let again = self
                    .spawn(&mut core)
                    .and_then(|_| core.say(&id, &text, UserInputKind::Message));
                if let Err(e) = again {
                    core.finish(&id, "failed", &e, "");
                }
            } else if cancelled {
                core.finish(&id, "cancelled", "the Run was cancelled", "");
            } else {
                let reason = format!("Claude Code exited ({status}) during the Run: {stderr}");
                let reply = core.current().map(|r| r.reply.clone()).unwrap_or_default();
                core.finish(&id, "failed", reason.trim_end_matches([':', ' ']), &reply);
            }
        }
        core.save();
        self.pump(&mut core);
        self.changed.notify_all();
    }

    /// Pump starts the next queued Run when none is in progress.
    fn pump(self: &Arc<Self>, core: &mut Core) {
        while core.current.is_none() && !core.closing {
            let Some(id) = core.queue.pop_front() else {
                return;
            };
            let Some(run) = core.run(&id) else {
                continue;
            };
            run.state = RunState::Running;
            run.activity = "thinking".into();
            let text = run.text.clone();
            core.current = Some(id.clone());
            core.saved.phase = "tool".into();
            if core.saved.first_message.is_empty() {
                core.saved.first_message = text.chars().take(200).collect();
            }
            let started = match core.child {
                Some(_) => Ok(()),
                None => self.spawn(core),
            };
            match started.and_then(|_| core.say(&id, &text, UserInputKind::Message)) {
                Ok(()) => {
                    core.changed(&id, true);
                    core.save();
                }
                // A process that just died is reported by its reader, which ends the Run.
                Err(_) if core.child.is_some() => {}
                Err(e) => core.finish(&id, "failed", &e, ""),
            }
        }
    }

    fn send(self: &Arc<Self>, request_id: &str, text: &str, note: Option<&str>) -> Value {
        let mut core = self.core.lock().unwrap();
        if core.closing {
            return refuse("closed", "the session is closing");
        }
        let known = core.runs.iter().find(|r| r.request_id == request_id);
        let run = match known {
            Some(run) => run.run.clone(),
            None => {
                let run = RunRef {
                    session: core.opening.clone(),
                    run_id: new_id(),
                };
                let text = match note {
                    Some(note) => format!("{text}\n\n{note}"),
                    None => text.to_owned(),
                };
                let made = Run::new(run.clone(), RunKind::Conversation, request_id, &text);
                core.runs.push(made);
                core.queue.push_back(run.run_id.clone());
                core.changed(&run.run_id, false);
                self.pump(&mut core);
                self.changed.notify_all();
                run
            }
        };
        command(request_id, Some(run))
    }

    fn steer(&self, request_id: &str, run: &RunRef, text: &str) -> Value {
        let mut core = self.core.lock().unwrap();
        if core.current.as_deref() != Some(run.run_id.as_str()) {
            return refuse("conflict", "that Run is not the one in progress");
        }
        match core.say(&run.run_id, text, UserInputKind::Steer) {
            Ok(()) => {
                core.changed(&run.run_id, true);
                self.changed.notify_all();
                command(request_id, Some(run.clone()))
            }
            Err(e) => refuse("unavailable", e),
        }
    }

    /// Ask answers a side question with a copy of the session that has no tools and is never
    /// saved, in a process of its own, so the session is not interrupted and never sees it.
    fn ask(self: &Arc<Self>, request_id: &str, question: &str) -> Value {
        let mut core = self.core.lock().unwrap();
        if core.closing {
            return refuse("closed", "the session is closing");
        }
        if let Some(run) = core.runs.iter().find(|r| r.request_id == request_id) {
            return command(request_id, Some(run.run.clone()));
        }
        let open = core.saved.open.clone();
        let mut command_line = Command::new(&self.program.program);
        command_line.args(["-p", "--output-format", "json", "--strict-mcp-config"]);
        command_line.args(["--setting-sources", &self.program.setting_sources]);
        command_line.args(["--tools", "", "--no-session-persistence"]);
        command_line.args(["--model", &open.model]);
        if let Some(effort) = &open.effort {
            command_line.args(["--effort", effort]);
        }
        if core.saved.started {
            command_line.args(["--resume", &core.saved.claude_session, "--fork-session"]);
        }
        command_line.arg("--").arg(question);
        environment(&mut command_line, &self.program);
        let child = command_line
            .current_dir(&open.workspace)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn();
        let child = match child {
            Ok(child) => child,
            Err(e) => return refuse("unavailable", format!("start Claude Code: {e}")),
        };
        let run = RunRef {
            session: SessionRef {
                session_id: core.saved.claude_session.clone(),
                instance_id: format!("ask-{}", new_id()),
            },
            run_id: new_id(),
        };
        let mut made = Run::new(run.clone(), RunKind::Btw, request_id, question);
        made.state = RunState::Running;
        made.asking = Some(child.id());
        core.runs.push(made);
        core.revision += 1;
        let (seat, id) = (self.clone(), run.run_id.clone());
        std::thread::spawn(move || {
            let output = child.wait_with_output();
            let mut core = seat.core.lock().unwrap();
            let cancelled = core.run(&id).is_some_and(|r| r.cancel_requested);
            let answer: Value = output
                .as_ref()
                .ok()
                .and_then(|o| serde_json::from_slice(&o.stdout).ok())
                .unwrap_or(Value::Null);
            let used = Tokens::of_models(&answer["modelUsage"]);
            if let Some(run) = core.run(&id) {
                run.steps = 1;
                used.values().for_each(|tokens| run.tokens.add(tokens));
            }
            // A question asked before any Run is the first to hear which model the session's
            // name for it means; reactor prices the answer at that model.
            let busiest = used.iter().max_by_key(|(_, t)| t.usage().input_tokens);
            if let (Some((model, _)), true) = (busiest, core.saved.model == core.saved.open.model) {
                core.saved.model = model.clone();
            }
            let said = answer["result"].as_str().unwrap_or("");
            if cancelled {
                core.finish(&id, "cancelled", "the question was cancelled", "");
            } else if answer["is_error"] == false {
                core.finish(&id, "completed", "", said);
            } else {
                let stderr = output.map_or_else(
                    |e| e.to_string(),
                    |o| String::from_utf8_lossy(&o.stderr).trim().to_owned(),
                );
                let reason = if said.is_empty() { &stderr } else { said };
                core.finish(&id, "failed", reason, "");
            }
            seat.changed.notify_all();
        });
        command(request_id, Some(run))
    }

    fn cancel(&self, run: &RunRef) -> Value {
        let mut core = self.core.lock().unwrap();
        let Some(found) = core.run(&run.run_id) else {
            return refuse("not_found", format!("no Run {}", run.run_id));
        };
        match (found.state, found.kind) {
            (RunState::Terminal, _) => {}
            (RunState::Queued, _) => {
                found.cancel_requested = true;
                core.finish(
                    &run.run_id,
                    "cancelled",
                    "the Run was cancelled before it started",
                    "",
                );
            }
            (RunState::Running, RunKind::Btw) => {
                found.cancel_requested = true;
                if let Some(pid) = found.asking {
                    unsafe {
                        libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
                    }
                }
            }
            (RunState::Running, RunKind::Conversation) => {
                if !found.cancel_requested {
                    found.cancel_requested = true;
                    found.interrupted = Some(Instant::now());
                    let interrupt = json!({
                        "type": "control_request",
                        "request_id": new_id(),
                        "request": {"subtype": "interrupt"},
                    });
                    if core.write(&interrupt).is_err() {
                        core.end_child(libc::SIGKILL);
                    }
                    core.revision += 1;
                }
            }
        }
        self.changed.notify_all();
        let info = core.run(&run.run_id).map(|r| r.info());
        json!({"ok": info})
    }

    fn wait(&self, run: &RunRef) -> Value {
        let mut core = self.core.lock().unwrap();
        loop {
            match core.run(&run.run_id) {
                None => return refuse("not_found", format!("no Run {}", run.run_id)),
                Some(found) if found.state == RunState::Terminal => {
                    return json!({"ok": found.info()})
                }
                Some(_) => {}
            }
            core = self.changed.wait(core).unwrap();
        }
    }

    fn read_entries(&self, cursor: Option<EntryCursor>, limit: usize) -> Value {
        let core = self.core.lock().unwrap();
        let position = cursor.as_ref().map_or(0, |c| c.position) as usize;
        let stale = cursor.is_some_and(|c| c.generation != 1 || c.session != core.opening);
        if stale || position > core.entries.len() {
            return refuse(
                "cursor_expired",
                "the history position is not this opening's",
            );
        }
        let end = (position + limit.clamp(1, 100)).min(core.entries.len());
        let page = EntryPage {
            observed: core.stamp(),
            entries: core.entries[position..end].to_vec(),
            next_cursor: EntryCursor {
                session: core.opening.clone(),
                generation: 1,
                position: end as u64,
            },
            has_more: end < core.entries.len(),
        };
        json!({"ok": page})
    }

    fn read_events(&self, cursor: EventCursor, limit: usize, wait_ms: u64) -> Value {
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        let mut core = self.core.lock().unwrap();
        loop {
            let oldest = core
                .events
                .front()
                .map_or(core.sequence + 1, |e| e.cursor.sequence);
            if cursor.session != core.opening || cursor.sequence + 1 < oldest {
                return refuse("cursor_expired", "the event position is no longer kept");
            }
            let after = core
                .events
                .iter()
                .filter(|e| e.cursor.sequence > cursor.sequence);
            let events: Vec<ObservationEvent> = after.take(limit.clamp(1, 256)).cloned().collect();
            let left = deadline.saturating_duration_since(Instant::now());
            if events.is_empty() && !core.closing && !left.is_zero() {
                core = self.changed.wait_timeout(core, left).unwrap().0;
                continue;
            }
            let next = events.last().map_or(cursor.sequence, |e| e.cursor.sequence);
            let end = core.closing && next == core.sequence;
            if end {
                core.drained = true;
                self.changed.notify_all();
            }
            let page = EventPage {
                observed: core.stamp(),
                has_more: next < core.sequence,
                events,
                next_cursor: EventCursor {
                    session: core.opening.clone(),
                    sequence: next,
                },
                end_of_opening: end,
            };
            return json!({"ok": page});
        }
    }

    fn dispatch(self: &Arc<Self>, request: Request) -> Value {
        match request {
            Request::GetSnapshot => json!({"ok": self.core.lock().unwrap().snapshot()}),
            Request::SendMessage {
                request_id,
                text,
                note,
            }
            | Request::SendMessageWithOptions {
                request_id,
                text,
                note,
                ..
            } => self.send(&request_id, &text, note.as_deref()),
            Request::Ask {
                request_id,
                question,
            } => self.ask(&request_id, &question),
            Request::Steer {
                request_id,
                run,
                text,
            } => self.steer(&request_id, &run, &text),
            Request::GetRun { run } => match self.core.lock().unwrap().run(&run.run_id) {
                Some(found) => json!({"ok": found.info()}),
                None => refuse("not_found", format!("no Run {}", run.run_id)),
            },
            Request::WaitRun { run } => self.wait(&run),
            Request::CancelRun { run } => self.cancel(&run),
            Request::ReadEntries { cursor, limit } => self.read_entries(cursor, limit),
            Request::ReadEvents {
                cursor,
                limit,
                wait_ms,
            } => self.read_events(cursor, limit, wait_ms),
            _ => refuse(
                "invalid_argument",
                "a Claude Code session has no such request",
            ),
        }
    }

    /// Answer serves one connection, a request and its result per line.
    fn answer(self: &Arc<Self>, stream: UnixStream, busy: &AtomicUsize, last: &Mutex<Instant>) {
        let _ = stream.set_nonblocking(false);
        let Ok(mut writer) = stream.try_clone() else {
            return;
        };
        let mut reader = BufReader::new(stream);
        loop {
            let mut line = String::new();
            match (&mut reader).take(11 << 20).read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            busy.fetch_add(1, Ordering::AcqRel);
            let reply = match serde_json::from_str::<Request>(&line) {
                Ok(request) => self.dispatch(request),
                Err(e) => refuse("invalid_argument", format!("not a request: {e}")),
            };
            *last.lock().unwrap() = Instant::now();
            busy.fetch_sub(1, Ordering::AcqRel);
            if writer.write_all(format!("{reply}\n").as_bytes()).is_err() {
                return;
            }
        }
    }

    /// Tick kills a Claude Code process that did not end an interrupted turn in time; its
    /// reader then ends the Run as cancelled.
    fn tick(&self) {
        let mut core = self.core.lock().unwrap();
        let late = core
            .current()
            .and_then(|run| run.interrupted)
            .is_some_and(|at| at.elapsed() >= INTERRUPTED);
        if late {
            core.end_child(libc::SIGKILL);
        }
    }

    /// Close cancels what is live, ends Claude Code, and lets a reader see the opening end.
    fn close(self: &Arc<Self>) {
        let live: Vec<RunRef> = {
            let mut core = self.core.lock().unwrap();
            core.closing = true;
            core.live_runs().into_iter().rev().map(|r| r.run).collect()
        };
        for run in &live {
            self.cancel(run);
        }
        let mut core = self.core.lock().unwrap();
        let end = Instant::now() + INTERRUPTED;
        while core.runs.iter().any(Run::live) && Instant::now() < end {
            core = self
                .changed
                .wait_timeout(core, Duration::from_millis(100))
                .unwrap()
                .0;
        }
        // Closing its input lets Claude Code leave by itself; its group is killed if not.
        let pid = core.child.take().map(|child| child.pid);
        core.settled = core.totals();
        core.live.clear();
        let ids: Vec<String> = core
            .runs
            .iter()
            .filter(|r| r.live())
            .map(|r| r.run.run_id.clone())
            .collect();
        for id in ids {
            core.finish(&id, "cancelled", "the seat was stopped", "");
        }
        core.saved.phase = "idle".into();
        core.save();
        core.event(EventKind::Closed, false);
        self.changed.notify_all();
        let end = Instant::now() + Duration::from_secs(2);
        while !core.drained && Instant::now() < end {
            core = self
                .changed
                .wait_timeout(core, Duration::from_millis(50))
                .unwrap()
                .0;
        }
        drop(core);
        if let Some(pid) = pid {
            let group = -(pid as libc::pid_t);
            let gone = || unsafe { libc::kill(group, 0) != 0 };
            let end = Instant::now() + Duration::from_secs(3);
            while !gone() && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(50));
            }
            if !gone() {
                unsafe {
                    libc::kill(group, libc::SIGKILL);
                }
            }
        }
        let mut core = self.core.lock().unwrap();
        core.save();
    }
}

fn command(request_id: &str, run: Option<RunRef>) -> Value {
    let info = CommandInfo {
        request_id: request_id.into(),
        run,
        replacement_session: None,
        cancel_requested: false,
        result: None,
        state: CommandState::Applied,
        reason: None,
    };
    json!({"ok": info})
}

/// Live lets the watch for an absent reactor cancel a Claude Code seat's Runs.
struct Live(Arc<Seat>);

impl watch::Runs for Live {
    fn live(&self) -> Result<Vec<RunInfo>, String> {
        Ok(self.0.core.lock().unwrap().live_runs())
    }

    fn cancel(&self, run: &RunRef) -> Result<RunInfo, String> {
        let answer = self.0.cancel(run);
        serde_json::from_value(answer["ok"].clone()).map_err(|e| e.to_string())
    }
}

/// End_stale kills a Claude Code process an earlier seat of this session left running, which
/// happens when that seat was killed. The process is ended only if it still is this session's.
fn end_stale(saved: &Saved) {
    let Some(pid) = saved.child else {
        return;
    };
    let listed = Command::new("ps")
        .args(["-o", "command=", "-p", &pid.to_string()])
        .output();
    let ours =
        listed.is_ok_and(|o| String::from_utf8_lossy(&o.stdout).contains(&saved.claude_session));
    if ours {
        unsafe {
            libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
        }
    }
}

/// Serve runs a Claude Code seat: it opens or resumes the session's folder, listens on a
/// socket, prints the ready line, and answers requests until it has been idle for the launch's
/// `idle_exit` or is told to stop.
pub(crate) fn serve(launch: Launch) -> Result<(), String> {
    let program = launch
        .claude
        .clone()
        .ok_or("the launch line does not say how to run Claude Code")?;
    let (folder, mut saved) = match launch.opening {
        Opening::New(open) => {
            let id = uuid();
            let folder = folder(&launch.dir, &id);
            std::fs::create_dir_all(&folder)
                .map_err(|e| format!("make {}: {e}", folder.display()))?;
            let found = Command::new(&program.program)
                .arg("--version")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            if let Err(e) = found {
                return Err(format!(
                    "Claude Code is not installed as {}: {e}",
                    program.program.display()
                ));
            }
            let saved = Saved::new(&launch.session, &id, open, false);
            (folder, saved)
        }
        Opening::Resume(id) => {
            let folder = folder(&launch.dir, &id);
            let saved = load(&folder).ok_or_else(|| {
                format!("no Claude Code session is saved in {}", folder.display())
            })?;
            (folder, saved)
        }
    };
    let lease = File::create(folder.join("lease")).map_err(|e| format!("open the lease: {e}"))?;
    if !flock(&lease, libc::LOCK_EX) {
        return Err(format!(
            "another seat serves session {}",
            saved.claude_session
        ));
    }
    end_stale(&saved);
    saved.child = None;
    saved.phase = "idle".into();
    if !saved.open.host_tools.is_empty() {
        let tools = folder.join("tools.json");
        std::fs::write(&tools, serde_json::to_vec(&saved.open.host_tools).unwrap())
            .map_err(|e| format!("write {}: {e}", tools.display()))?;
        let mut args = program.seat[1..].to_vec();
        args.extend([
            "mcp".into(),
            launch.dir.to_string_lossy().into_owned(),
            launch.session.clone(),
            tools.to_string_lossy().into_owned(),
        ]);
        let servers = json!({"mcpServers": {SERVER: {"command": program.seat[0], "args": args}}});
        std::fs::write(folder.join("mcp.json"), servers.to_string())
            .map_err(|e| format!("write the MCP configuration: {e}"))?;
    }
    let entries = journal(&folder);
    let journal = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(folder.join("entries.jsonl"))
        .map_err(|e| format!("open the journal: {e}"))?;
    let opening = SessionRef {
        session_id: saved.claude_session.clone(),
        instance_id: new_id(),
    };
    let mut core = Core {
        settled: saved.usage.clone(),
        saved,
        folder,
        opening: opening.clone(),
        runs: Vec::new(),
        queue: VecDeque::new(),
        current: None,
        events: VecDeque::new(),
        sequence: 0,
        revision: 0,
        entries,
        journal,
        child: None,
        generation: 0,
        calls: HashMap::new(),
        live: HashMap::new(),
        limit: String::new(),
        lifecycle: false,
        stderr: String::new(),
        closing: false,
        drained: false,
    };
    core.save();
    // The whole ID would not fit a socket path beside reactor's own in a long folder name.
    let name = format!("{}.s", &launch.session[..launch.session.len().min(10)]);
    let path = launch.dir.join(name);
    let _ = std::fs::remove_file(&path);
    let listener =
        UnixListener::bind(&path).map_err(|e| format!("listen on {}: {e}", path.display()))?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| format!("protect the socket: {e}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("listen: {e}"))?;
    unsafe {
        libc::signal(libc::SIGINT, stop as *const () as libc::sighandler_t);
        libc::signal(libc::SIGTERM, stop as *const () as libc::sighandler_t);
    }
    let seat = Arc::new(Seat {
        core: Mutex::new(core),
        changed: Condvar::new(),
        program,
        dir: launch.dir.clone(),
    });
    let ready = json!({"session_id": opening.session_id, "socket": path});
    let mut stdout = std::io::stdout().lock();
    let _ = writeln!(stdout, "{ready}").and_then(|_| stdout.flush());
    drop(stdout);
    watch::start(
        Live(seat.clone()),
        launch.dir,
        launch.session,
        launch.unwatched_limit,
    );
    let busy = Arc::new(AtomicUsize::new(0));
    let last = Arc::new(Mutex::new(Instant::now()));
    while !STOP.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                let (seat, busy, last) = (seat.clone(), busy.clone(), last.clone());
                std::thread::spawn(move || seat.answer(stream, &busy, &last));
                continue;
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(format!("accept: {e}")),
        }
        std::thread::sleep(Duration::from_millis(50));
        seat.tick();
        if seat.core.lock().unwrap().runs.iter().any(Run::live) {
            *last.lock().unwrap() = Instant::now();
        }
        if busy.load(Ordering::Acquire) == 0 && last.lock().unwrap().elapsed() >= launch.idle_exit {
            break;
        }
    }
    seat.close();
    let _ = std::fs::remove_file(&path);
    drop(lease);
    Ok(())
}

/// Bridge is the MCP server Claude Code starts to reach the consumer's host tools: it lists
/// the tools in `tools` and hands each call to reactor on its socket in `dir`, as a re:agent
/// seat does, waiting as long as the consumer takes.
pub(crate) fn bridge(dir: &Path, session: &str, tools: &Path) -> Result<(), String> {
    let declared: Vec<crate::HostTool> = std::fs::read(tools)
        .map_err(|e| e.to_string())
        .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
        .map_err(|e| format!("read {}: {e}", tools.display()))?;
    let listed: Vec<Value> = declared
        .iter()
        .map(|tool| {
            json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": tool.input_schema,
                "annotations": {"readOnlyHint": tool.read_only},
            })
        })
        .collect();
    let socket = dir.join("host.sock");
    let out = Arc::new(Mutex::new(std::io::stdout()));
    let reply = |out: &Mutex<std::io::Stdout>, id: &Value, body: Value| {
        let mut message = json!({"jsonrpc": "2.0", "id": id});
        message
            .as_object_mut()
            .unwrap()
            .extend(body.as_object().unwrap().clone());
        let mut out = out.lock().unwrap();
        let _ = writeln!(out, "{message}").and_then(|_| out.flush());
    };
    let waiting: Arc<Mutex<HashMap<String, Arc<AtomicBool>>>> = Arc::default();
    for line in std::io::stdin().lock().lines().map_while(Result::ok) {
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let id = message["id"].clone();
        let params = &message["params"];
        match message["method"].as_str().unwrap_or("") {
            "initialize" => {
                let version = params["protocolVersion"].as_str().unwrap_or("2025-06-18");
                let result = json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "reactor", "version": env!("CARGO_PKG_VERSION")},
                });
                reply(&out, &id, json!({"result": result}));
            }
            "ping" => reply(&out, &id, json!({"result": {}})),
            "tools/list" => reply(&out, &id, json!({"result": {"tools": listed}})),
            "tools/call" => {
                let call = HostToolCall {
                    name: params["name"].as_str().unwrap_or("").to_owned(),
                    arguments: params["arguments"].clone(),
                    cancelled: Arc::new(AtomicBool::new(false)),
                };
                let key = id.to_string();
                waiting
                    .lock()
                    .unwrap()
                    .insert(key.clone(), call.cancelled.clone());
                let (socket, session) = (socket.clone(), session.to_owned());
                let (out, waiting) = (out.clone(), waiting.clone());
                std::thread::spawn(move || {
                    let outcome = host_tools::forward(&socket, &session, &call);
                    waiting.lock().unwrap().remove(&key);
                    let text = match (outcome.message.is_empty(), outcome.data.is_null()) {
                        (_, true) => outcome.message,
                        (true, false) => outcome.data.to_string(),
                        (false, false) => format!("{}\n{}", outcome.message, outcome.data),
                    };
                    let result = json!({
                        "content": [{"type": "text", "text": text}],
                        "isError": !outcome.ok,
                    });
                    let mut message = json!({"jsonrpc": "2.0", "id": id, "result": result});
                    if call.cancelled.load(Ordering::Acquire) {
                        message = Value::Null;
                    }
                    if !message.is_null() {
                        let mut out = out.lock().unwrap();
                        let _ = writeln!(out, "{message}").and_then(|_| out.flush());
                    }
                });
            }
            "notifications/cancelled" => {
                let key = params["requestId"].to_string();
                if let Some(cancelled) = waiting.lock().unwrap().get(&key) {
                    cancelled.store(true, Ordering::Release);
                }
            }
            method if !id.is_null() => {
                let error = json!({"code": -32601, "message": format!("no method {method}")});
                reply(&out, &id, json!({"error": error}));
            }
            _ => {}
        }
    }
    // Claude Code has gone; calls still waiting stop waiting.
    for cancelled in waiting.lock().unwrap().values() {
        cancelled.store(true, Ordering::Release);
    }
    Ok(())
}
