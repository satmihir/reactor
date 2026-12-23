use crate::{Event, Labels, RunEnd, Spec, UsageRow};
use reagent::session_api::{RunRef, SavedSession, Usage};
use rusqlite::{params, params_from_iter, Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    created_ms INTEGER NOT NULL,
    state TEXT NOT NULL,
    spec TEXT NOT NULL,
    workspace TEXT NOT NULL,
    made_worktree INTEGER NOT NULL,
    agent TEXT,
    socket TEXT,
    pid INTEGER,
    entry_position INTEGER NOT NULL DEFAULT 0,
    seen_usage TEXT
);
CREATE TABLE IF NOT EXISTS labels (
    session TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (session, key)
);
CREATE TABLE IF NOT EXISTS runs (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    run TEXT NOT NULL UNIQUE,
    session TEXT NOT NULL,
    ref TEXT NOT NULL,
    state TEXT NOT NULL,
    ended TEXT
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ms INTEGER NOT NULL,
    session TEXT,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS usage (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ms INTEGER NOT NULL,
    session TEXT NOT NULL,
    model TEXT NOT NULL,
    source TEXT NOT NULL,
    input INTEGER NOT NULL,
    cached_input INTEGER NOT NULL,
    output INTEGER NOT NULL,
    reasoning INTEGER NOT NULL,
    unreported INTEGER NOT NULL,
    known INTEGER NOT NULL,
    cost REAL
);
CREATE TABLE IF NOT EXISTS agents (
    session TEXT NOT NULL,
    agent TEXT NOT NULL,
    model TEXT NOT NULL,
    seen_usage TEXT NOT NULL,
    PRIMARY KEY (session, agent)
);
CREATE TABLE IF NOT EXISTS claude_usage (
    session TEXT NOT NULL,
    model TEXT NOT NULL,
    seen TEXT NOT NULL,
    PRIMARY KEY (session, model)
);
CREATE TABLE IF NOT EXISTS host_calls (
    session TEXT NOT NULL,
    call_id TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    answer TEXT,
    PRIMARY KEY (session, call_id)
);
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
";

/// Registry is reactor's SQLite file: sessions, their Runs, the event stream, usage and settings.
pub(crate) struct Registry {
    db: Connection,
}

/// Row is one session as the registry keeps it.
pub(crate) struct Row {
    pub id: String,
    pub state: String,
    pub spec: Spec,
    pub workspace: PathBuf,
    pub made_worktree: bool,
    /// agent is the re:agent Session ID, known once a seat has opened it.
    pub agent: Option<String>,
    pub socket: Option<PathBuf>,
    /// pid is set while reactor believes the session's seat process runs.
    pub pid: Option<u32>,
    /// entry_position is the next history Entry reactor has not turned into events.
    pub entry_position: u64,
    /// seen_usage is the last running total read from re:agent, so only increases are charged.
    pub seen_usage: Option<Usage>,
}

/// Unended is a Run reactor knows of that has no recorded end.
pub(crate) struct Unended {
    pub run: RunRef,
    pub state: String,
}

/// HostCall says whether a host-tool call was answered before, or how often it was attempted.
pub(crate) enum HostCall {
    Answered(Value),
    Attempt(u64),
}

fn text(e: rusqlite::Error) -> String {
    format!("registry: {e}")
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Label_filter keeps rows whose `column` names a session carrying every one of `labels`.
fn label_filter(column: &str, labels: &Labels) -> (String, Vec<String>) {
    let mut sql = String::new();
    let mut args = Vec::new();
    for (key, value) in labels {
        sql.push_str(&format!(
            " AND {column} IN (SELECT session FROM labels WHERE key = ? AND value = ?)"
        ));
        args.push(key.clone());
        args.push(value.clone());
    }
    (sql, args)
}

impl Registry {
    /// Open opens or creates the registry file.
    pub fn open(path: &Path) -> Result<Self, String> {
        let db = Connection::open(path).map_err(text)?;
        // WAL keeps a reader from blocking the writer; NORMAL still survives a process crash.
        db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")
            .map_err(text)?;
        db.execute_batch(SCHEMA).map_err(text)?;
        Ok(Self { db })
    }

    /// View opens an existing registry file to read it beside whoever writes it.
    pub fn view(path: &Path) -> Result<Self, String> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let db = Connection::open_with_flags(path, flags).map_err(text)?;
        Ok(Self { db })
    }

    pub fn insert_session(
        &self,
        id: &str,
        spec: &Spec,
        workspace: &Path,
        made_worktree: bool,
    ) -> Result<(), String> {
        let tx = self.db.unchecked_transaction().map_err(text)?;
        tx.execute(
            "INSERT INTO sessions (id, created_ms, state, spec, workspace, made_worktree)
             VALUES (?, ?, 'starting', ?, ?, ?)",
            params![
                id,
                now_ms(),
                serde_json::to_string(spec).unwrap(),
                workspace.to_string_lossy(),
                made_worktree
            ],
        )
        .map_err(text)?;
        for (key, value) in &spec.labels {
            tx.execute(
                "INSERT INTO labels (session, key, value) VALUES (?, ?, ?)",
                params![id, key, value],
            )
            .map_err(text)?;
        }
        tx.commit().map_err(text)
    }

    /// Insert_adopted adds a session the agent program already has. History and usage from
    /// before now, as `saved` counts them, are passed over.
    pub fn insert_adopted(
        &self,
        id: &str,
        spec: &Spec,
        workspace: &Path,
        agent: &str,
        saved: Option<&SavedSession>,
    ) -> Result<(), String> {
        self.insert_session(id, spec, workspace, false)?;
        self.db
            .execute(
                "UPDATE sessions SET state = 'idle', agent = ?, entry_position = ?, seen_usage = ?
                 WHERE id = ?",
                params![
                    agent,
                    saved.map_or(0, |s| s.entries),
                    saved.map(|s| serde_json::to_string(&s.usage).unwrap()),
                    id
                ],
            )
            .map(drop)
            .map_err(text)
    }

    fn rows(&self, filter: &str, args: Vec<String>) -> Result<Vec<Row>, String> {
        let sql = format!(
            "SELECT id, state, spec, workspace, made_worktree, agent, socket, pid, entry_position,
                    seen_usage
             FROM sessions WHERE 1 = 1 {filter} ORDER BY created_ms, id"
        );
        let mut statement = self.db.prepare(&sql).map_err(text)?;
        let rows = statement
            .query_map(params_from_iter(args), |r| {
                let spec: String = r.get(2)?;
                let seen: Option<String> = r.get(9)?;
                Ok(Row {
                    id: r.get(0)?,
                    state: r.get(1)?,
                    spec: serde_json::from_str(&spec).unwrap(),
                    workspace: PathBuf::from(r.get::<_, String>(3)?),
                    made_worktree: r.get(4)?,
                    agent: r.get(5)?,
                    socket: r.get::<_, Option<String>>(6)?.map(PathBuf::from),
                    pid: r.get(7)?,
                    entry_position: r.get(8)?,
                    seen_usage: seen.map(|s| serde_json::from_str(&s).unwrap()),
                })
            })
            .map_err(text)?;
        rows.collect::<Result<_, _>>().map_err(text)
    }

    pub fn session(&self, id: &str) -> Result<Option<Row>, String> {
        Ok(self
            .rows("AND id = ?", vec![id.to_owned()])?
            .into_iter()
            .next())
    }

    /// Sessions lists the sessions carrying every one of `labels`, oldest first.
    pub fn sessions(&self, labels: &Labels) -> Result<Vec<Row>, String> {
        let (filter, args) = label_filter("id", labels);
        self.rows(&filter, args)
    }

    /// With_process lists the sessions whose seat process reactor last knew to be running.
    pub fn with_process(&self) -> Result<Vec<Row>, String> {
        self.rows("AND pid IS NOT NULL", vec![])
    }

    pub fn labels(&self, id: &str) -> Result<Labels, String> {
        let mut statement = self
            .db
            .prepare("SELECT key, value FROM labels WHERE session = ?")
            .map_err(text)?;
        let labels = statement
            .query_map([id], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(text)?;
        labels.collect::<Result<_, _>>().map_err(text)
    }

    pub fn set_state(&self, id: &str, state: &str) -> Result<(), String> {
        self.db
            .execute(
                "UPDATE sessions SET state = ? WHERE id = ?",
                params![state, id],
            )
            .map(drop)
            .map_err(text)
    }

    /// Set_process records a seat that has opened the session and listens on `socket`.
    pub fn set_process(
        &self,
        id: &str,
        agent: &str,
        socket: &Path,
        pid: u32,
    ) -> Result<(), String> {
        self.db
            .execute(
                "UPDATE sessions SET agent = ?, socket = ?, pid = ? WHERE id = ?",
                params![agent, socket.to_string_lossy(), pid, id],
            )
            .map(drop)
            .map_err(text)
    }

    pub fn clear_process(&self, id: &str) -> Result<(), String> {
        self.db
            .execute("UPDATE sessions SET pid = NULL WHERE id = ?", [id])
            .map(drop)
            .map_err(text)
    }

    pub fn set_seen_usage(&self, id: &str, usage: &Usage) -> Result<(), String> {
        self.db
            .execute(
                "UPDATE sessions SET seen_usage = ? WHERE id = ?",
                params![serde_json::to_string(usage).unwrap(), id],
            )
            .map(drop)
            .map_err(text)
    }

    /// Agent returns the model of one of a session's built-in agents and the total last read for
    /// it, if reactor has charged it before.
    pub fn agent(&self, id: &str, agent: &str) -> Result<Option<(String, Usage)>, String> {
        self.db
            .query_row(
                "SELECT model, seen_usage FROM agents WHERE session = ? AND agent = ?",
                [id, agent],
                |r| {
                    let seen: String = r.get(1)?;
                    Ok((r.get(0)?, serde_json::from_str(&seen).unwrap()))
                },
            )
            .optional()
            .map_err(text)
    }

    pub fn set_agent(
        &self,
        id: &str,
        agent: &str,
        model: &str,
        seen: &Usage,
    ) -> Result<(), String> {
        self.db
            .execute(
                "INSERT INTO agents (session, agent, model, seen_usage) VALUES (?, ?, ?, ?)
                 ON CONFLICT DO UPDATE SET seen_usage = excluded.seen_usage",
                params![id, agent, model, serde_json::to_string(seen).unwrap()],
            )
            .map(drop)
            .map_err(text)
    }

    /// Claude_seen returns the total last read for one model of a Claude Code session.
    pub fn claude_seen(&self, id: &str, model: &str) -> Result<Option<Value>, String> {
        let seen: Option<String> = self
            .db
            .query_row(
                "SELECT seen FROM claude_usage WHERE session = ? AND model = ?",
                [id, model],
                |r| r.get(0),
            )
            .optional()
            .map_err(text)?;
        Ok(seen.map(|s| serde_json::from_str(&s).unwrap_or(Value::Null)))
    }

    pub fn set_claude_seen(&self, id: &str, model: &str, seen: &Value) -> Result<(), String> {
        self.db
            .execute(
                "INSERT INTO claude_usage (session, model, seen) VALUES (?, ?, ?)
                 ON CONFLICT DO UPDATE SET seen = excluded.seen",
                params![id, model, seen.to_string()],
            )
            .map(drop)
            .map_err(text)
    }

    /// Event appends one event to the stream and returns its sequence number.
    pub fn event(&self, session: Option<&str>, kind: &str, payload: Value) -> Result<u64, String> {
        self.db
            .execute(
                "INSERT INTO events (at_ms, session, kind, payload) VALUES (?, ?, ?, ?)",
                params![now_ms(), session, kind, payload.to_string()],
            )
            .map_err(text)?;
        Ok(self.db.last_insert_rowid() as u64)
    }

    /// Record_entries appends the events made from a page of history and moves the session's
    /// entry position past it, together, so a restart neither repeats nor skips them.
    pub fn record_entries(
        &self,
        id: &str,
        events: &[(&str, Value)],
        position: u64,
    ) -> Result<(), String> {
        let tx = self.db.unchecked_transaction().map_err(text)?;
        for (kind, payload) in events {
            self.event(Some(id), kind, payload.clone())?;
        }
        tx.execute(
            "UPDATE sessions SET entry_position = ? WHERE id = ?",
            params![position, id],
        )
        .map_err(text)?;
        tx.commit().map_err(text)
    }

    /// Events reads up to `limit` events after `after`, of sessions carrying every one of
    /// `labels`; events that belong to no session, such as budget ones, always match.
    pub fn events(&self, after: u64, labels: &Labels, limit: usize) -> Result<Vec<Event>, String> {
        let (filter, mut args) = label_filter("session", labels);
        let sql = format!(
            "SELECT seq, at_ms, session, kind, payload FROM events
             WHERE seq > ? AND (session IS NULL OR (1 = 1 {filter}))
             ORDER BY seq LIMIT ?"
        );
        args.insert(0, after.to_string());
        args.push(limit.to_string());
        let mut statement = self.db.prepare(&sql).map_err(text)?;
        let rows = statement
            .query_map(params_from_iter(args), |r| {
                let payload: String = r.get(4)?;
                Ok(Event {
                    seq: r.get(0)?,
                    at_ms: r.get(1)?,
                    session: r.get(2)?,
                    labels: Labels::new(),
                    kind: r.get(3)?,
                    payload: serde_json::from_str(&payload).unwrap_or(Value::Null),
                })
            })
            .map_err(text)?;
        let mut events: Vec<Event> = rows.collect::<Result<_, _>>().map_err(text)?;
        let mut known: HashMap<String, Labels> = HashMap::new();
        for event in &mut events {
            if let Some(session) = &event.session {
                if !known.contains_key(session) {
                    known.insert(session.clone(), self.labels(session)?);
                }
                event.labels = known[session].clone();
            }
        }
        Ok(events)
    }

    /// Note_run records a Run's latest state, adding the Run if reactor has not seen it yet.
    pub fn note_run(&self, id: &str, run: &RunRef, state: &str) -> Result<(), String> {
        self.db
            .execute(
                "INSERT INTO runs (run, session, ref, state) VALUES (?, ?, ?, ?)
                 ON CONFLICT (run) DO UPDATE SET state = excluded.state WHERE ended IS NULL",
                params![run.run_id, id, serde_json::to_string(run).unwrap(), state],
            )
            .map(drop)
            .map_err(text)
    }

    /// Add_run records a Run reactor admitted, unless the follower already saw it.
    pub fn add_run(&self, id: &str, run: &RunRef) -> Result<(), String> {
        self.db
            .execute(
                "INSERT OR IGNORE INTO runs (run, session, ref, state) VALUES (?, ?, ?, 'queued')",
                params![run.run_id, id, serde_json::to_string(run).unwrap()],
            )
            .map(drop)
            .map_err(text)
    }

    /// Unended lists a session's Runs with no recorded end, oldest first.
    pub fn unended(&self, id: &str) -> Result<Vec<Unended>, String> {
        let mut statement = self
            .db
            .prepare("SELECT ref, state FROM runs WHERE session = ? AND ended IS NULL ORDER BY seq")
            .map_err(text)?;
        let rows = statement
            .query_map([id], |r| {
                let run: String = r.get(0)?;
                Ok(Unended {
                    run: serde_json::from_str(&run).unwrap(),
                    state: r.get(1)?,
                })
            })
            .map_err(text)?;
        rows.collect::<Result<_, _>>().map_err(text)
    }

    /// End_run records how a Run ended and its `run_ended` event, once; false if it had ended.
    pub fn end_run(&self, id: &str, run: &RunRef, end: &RunEnd) -> Result<bool, String> {
        let tx = self.db.unchecked_transaction().map_err(text)?;
        let ended = serde_json::to_string(end).unwrap();
        tx.execute(
            "INSERT INTO runs (run, session, ref, state) VALUES (?, ?, ?, 'terminal')
             ON CONFLICT (run) DO NOTHING",
            params![run.run_id, id, serde_json::to_string(run).unwrap()],
        )
        .map_err(text)?;
        let changed = tx
            .execute(
                "UPDATE runs SET state = 'terminal', ended = ? WHERE run = ? AND ended IS NULL",
                params![ended, run.run_id],
            )
            .map_err(text)?;
        if changed == 0 {
            return Ok(false);
        }
        self.event(Some(id), "run_ended", serde_json::to_value(end).unwrap())?;
        tx.commit().map_err(text)?;
        Ok(true)
    }

    /// Run finds a Run of session `id`: None if unknown, else its end once it has one.
    pub fn run(&self, id: &str, run: &str) -> Result<Option<(RunRef, Option<RunEnd>)>, String> {
        self.db
            .query_row(
                "SELECT ref, ended FROM runs WHERE session = ? AND run = ?",
                [id, run],
                |r| {
                    let reference: String = r.get(0)?;
                    let ended: Option<String> = r.get(1)?;
                    Ok((
                        serde_json::from_str(&reference).unwrap(),
                        ended.map(|e| serde_json::from_str(&e).unwrap()),
                    ))
                },
            )
            .optional()
            .map_err(text)
    }

    pub fn add_usage(
        &self,
        id: &str,
        model: &str,
        source: &str,
        usage: &Usage,
        cost: Option<f64>,
    ) -> Result<(), String> {
        self.db
            .execute(
                "INSERT INTO usage (at_ms, session, model, source, input, cached_input, output,
                                    reasoning, unreported, known, cost)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                params![
                    now_ms(),
                    id,
                    model,
                    source,
                    usage.input_tokens,
                    usage.cached_input_tokens,
                    usage.output_tokens,
                    usage.reasoning_tokens,
                    usage.unreported_attempts,
                    usage.known,
                    cost
                ],
            )
            .map(drop)
            .map_err(text)
    }

    /// Spent totals every priced dollar recorded so far.
    pub fn spent(&self) -> Result<f64, String> {
        self.db
            .query_row("SELECT COALESCE(SUM(cost), 0) FROM usage", [], |r| r.get(0))
            .map_err(text)
    }

    /// Usage totals tokens and dollars by session and model for sessions carrying `labels`.
    pub fn usage(&self, labels: &Labels) -> Result<Vec<UsageRow>, String> {
        let (filter, args) = label_filter("session", labels);
        let sql = format!(
            "SELECT session, model, SUM(input), SUM(cached_input), SUM(output), SUM(reasoning),
                    SUM(unreported), MIN(known), COALESCE(SUM(cost), 0), COUNT(*) - COUNT(cost)
             FROM usage WHERE 1 = 1 {filter} GROUP BY session, model ORDER BY session, model"
        );
        let mut statement = self.db.prepare(&sql).map_err(text)?;
        let rows = statement
            .query_map(params_from_iter(args), |r| {
                Ok(UsageRow {
                    session: r.get(0)?,
                    model: r.get(1)?,
                    input_tokens: r.get(2)?,
                    cached_input_tokens: r.get(3)?,
                    output_tokens: r.get(4)?,
                    reasoning_tokens: r.get(5)?,
                    unreported_attempts: r.get(6)?,
                    known: r.get(7)?,
                    dollars: r.get(8)?,
                    priced: r.get::<_, i64>(9)? == 0,
                })
            })
            .map_err(text)?;
        rows.collect::<Result<_, _>>().map_err(text)
    }

    /// Host_call_begin returns a call's stored answer, or counts one more attempt at it.
    pub fn host_call_begin(&self, id: &str, call_id: &str) -> Result<HostCall, String> {
        let tx = self.db.unchecked_transaction().map_err(text)?;
        tx.execute(
            "INSERT INTO host_calls (session, call_id, attempts) VALUES (?, ?, 0)
             ON CONFLICT DO NOTHING",
            [id, call_id],
        )
        .map_err(text)?;
        let (attempts, answer): (u64, Option<String>) = tx
            .query_row(
                "SELECT attempts, answer FROM host_calls WHERE session = ? AND call_id = ?",
                [id, call_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(text)?;
        if let Some(answer) = answer {
            return Ok(HostCall::Answered(serde_json::from_str(&answer).unwrap()));
        }
        tx.execute(
            "UPDATE host_calls SET attempts = attempts + 1 WHERE session = ? AND call_id = ?",
            [id, call_id],
        )
        .map_err(text)?;
        tx.commit().map_err(text)?;
        Ok(HostCall::Attempt(attempts + 1))
    }

    pub fn host_call_answer(&self, id: &str, call_id: &str, answer: &Value) -> Result<(), String> {
        self.db
            .execute(
                "UPDATE host_calls SET answer = ? WHERE session = ? AND call_id = ?",
                params![answer.to_string(), id, call_id],
            )
            .map(drop)
            .map_err(text)
    }

    pub fn setting(&self, key: &str) -> Result<Option<Value>, String> {
        let value: Option<String> = self
            .db
            .query_row("SELECT value FROM settings WHERE key = ?", [key], |r| {
                r.get(0)
            })
            .optional()
            .map_err(text)?;
        Ok(value.map(|v| serde_json::from_str(&v).unwrap_or(Value::Null)))
    }

    pub fn set_setting(&self, key: &str, value: &Value) -> Result<(), String> {
        self.db
            .execute(
                "INSERT INTO settings (key, value) VALUES (?, ?)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                params![key, value.to_string()],
            )
            .map(drop)
            .map_err(text)
    }
}

/// Clip bounds text put into an event, at a character boundary.
pub(crate) fn clip(text: &str, limit: usize) -> Value {
    if text.len() <= limit {
        return json!(text);
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    json!(format!("{}…", &text[..end]))
}
