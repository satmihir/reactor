use crate::registry::{Registry, Row};
use crate::{
    claude, error, process, Config, Error, Event, Harness, Labels, SavedEntryPage, SavedSession,
    SessionInfo, State, UsageRow, Workspace,
};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// HISTORY_PAGE is how many Entries one `read` returns.
const HISTORY_PAGE: usize = 50;

/// POLL is how often a viewer looks for events another process may have recorded.
const POLL: Duration = Duration::from_millis(100);

/// Viewer reads a reactor's folder and can change nothing in it. Any number may be open, in any
/// process, whether or not a reactor is. It shows what reactors have recorded: with none open,
/// what seats did since the last one is missing until the next opens.
pub struct Viewer {
    config: Config,
    db: Mutex<Registry>,
}

impl Viewer {
    /// Open opens the folder a reactor was opened on before, with the same `config`.
    pub fn open(config: Config) -> Result<Self, Error> {
        let path = config.dir.join("reactor.db");
        if !path.exists() {
            return Err(error(
                "not_found",
                format!("no reactor has opened {}", config.dir.display()),
            ));
        }
        let db = Mutex::new(Registry::view(&path)?);
        Ok(Self { config, db })
    }

    /// List is `Reactor::list`.
    pub fn list(&self, labels: &Labels) -> Result<Vec<SessionInfo>, Error> {
        list(&self.db.lock().unwrap(), labels)
    }

    /// Status is `Reactor::status`.
    pub fn status(&self, id: &str) -> Result<SessionInfo, Error> {
        status(&self.db.lock().unwrap(), id)
    }

    /// Usage is `Reactor::usage`.
    pub fn usage(&self, labels: &Labels) -> Result<Vec<UsageRow>, Error> {
        Ok(self.db.lock().unwrap().usage(labels)?)
    }

    /// Events is `Reactor::events`, and sees an event within a tenth of a second.
    pub fn events(
        &self,
        cursor: u64,
        labels: &Labels,
        wait: Duration,
    ) -> Result<Vec<Event>, Error> {
        let start = Instant::now();
        loop {
            let events = self.db.lock().unwrap().events(cursor, labels, 256)?;
            let left = wait.saturating_sub(start.elapsed());
            if !events.is_empty() || left.is_zero() {
                return Ok(events);
            }
            std::thread::sleep(left.min(POLL));
        }
    }

    /// Saved is `Reactor::saved`.
    pub fn saved(&self, id: &str) -> Result<Option<SavedSession>, Error> {
        saved(&self.config, &self.db, id)
    }

    /// Read is `Reactor::read`.
    pub fn read(&self, id: &str, before: Option<u64>) -> Result<SavedEntryPage, Error> {
        read(&self.config, &self.db, id, before)
    }
}

/// Row finds a session, or refuses with `not_found`.
pub(crate) fn row(db: &Registry, id: &str) -> Result<Row, Error> {
    db.session(id)?
        .ok_or_else(|| error("not_found", format!("no session {id}")))
}

pub(crate) fn list(db: &Registry, labels: &Labels) -> Result<Vec<SessionInfo>, Error> {
    let rows = db.sessions(labels)?;
    rows.into_iter().map(|row| info(db, row)).collect()
}

pub(crate) fn status(db: &Registry, id: &str) -> Result<SessionInfo, Error> {
    info(db, row(db, id)?)
}

pub(crate) fn saved(
    config: &Config,
    db: &Mutex<Registry>,
    id: &str,
) -> Result<Option<SavedSession>, Error> {
    let row = row(&db.lock().unwrap(), id)?;
    let Some(agent) = row.agent else {
        return Ok(None);
    };
    // Reactor's folder is the same one whoever reads it; only re:agent's store depends on the
    // seats' environment.
    if row.spec.harness == Harness::ClaudeCode {
        return Ok(claude::saved(&config.dir, &agent));
    }
    process::saved(config, &agent).map_err(|e| error("unavailable", e))
}

pub(crate) fn read(
    config: &Config,
    db: &Mutex<Registry>,
    id: &str,
    before: Option<u64>,
) -> Result<SavedEntryPage, Error> {
    let row = row(&db.lock().unwrap(), id)?;
    let agent = row
        .agent
        .ok_or_else(|| error("unavailable", format!("session {id} never opened")))?;
    process::entries(config, &agent, before, HISTORY_PAGE).map_err(|e| error("unavailable", e))
}

fn info(db: &Registry, row: Row) -> Result<SessionInfo, Error> {
    let state = match row.state.as_str() {
        "starting" => State::Starting,
        "stopped" => State::Stopped,
        "lost" => State::Lost,
        "retired" => State::Retired,
        _ if !db.unended(&row.id)?.is_empty() => State::Working,
        _ => State::Idle,
    };
    let branch = match &row.spec.workspace {
        Workspace::Worktree { branch, .. } => Some(branch.clone()),
        Workspace::Existing(_) => None,
    };
    Ok(SessionInfo {
        state,
        labels: db.labels(&row.id)?,
        id: row.id,
        model: row.spec.model,
        workspace: row.workspace,
        branch,
        // The registry clears the pid together with the `process_exited` event.
        pid: row.pid,
        agent_session: row.agent,
    })
}
