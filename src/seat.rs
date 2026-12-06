use crate::{host_tools, watch, Permissions};
use reagent::session_api::{
    open_session, read_saved_entries, resume_session, saved_sessions, HostTool, SessionOptions,
};
use serde::{Deserialize, Serialize};
use std::io::BufRead;
use std::path::PathBuf;
use std::time::Duration;

/// Launch is the one line reactor writes to a seat's stdin: which session to open, how, and
/// where reactor is.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Launch {
    /// session is reactor's session ID, which names the session in host-tool calls.
    pub session: String,
    /// dir is reactor's folder, with the socket for host-tool calls and the lock that shows
    /// whether a reactor is open.
    pub dir: PathBuf,
    pub idle_exit: Duration,
    pub unwatched_limit: Duration,
    pub opening: Opening,
}

/// Opening starts a new re:agent Session or resumes the one with this ID.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Opening {
    New(Open),
    Resume(String),
}

/// Open is the part of `SessionOptions` reactor chooses; the seat fills in the rest.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Open {
    pub workspace: PathBuf,
    pub model: String,
    pub effort: Option<String>,
    pub instructions: Option<String>,
    pub permissions: Permissions,
    pub host_tools: Vec<HostTool>,
}

/// Main runs the seat program with the arguments that follow its name and returns the exit
/// status. With no arguments it serves the session named on stdin; `saved ID` and
/// `entries ID BEFORE LIMIT` print what re:agent's store holds, as JSON, so reactor reads the
/// same store its seats write whatever environment they were given.
pub fn main(args: &[String]) -> i32 {
    let result = match args {
        [] => seat(),
        [mode, id] if mode == "saved" => saved(id),
        [mode, id, before, limit] if mode == "entries" => entries(id, before, limit),
        _ => Err("usage: seat | seat saved ID | seat entries ID BEFORE|- LIMIT".into()),
    };
    match result {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("reactor seat: {e}");
            1
        }
    }
}

fn seat() -> Result<(), String> {
    let mut line = String::new();
    std::io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|e| format!("read the launch line: {e}"))?;
    let launch: Launch =
        serde_json::from_str(&line).map_err(|e| format!("not a launch line: {e}"))?;
    let api = match launch.opening {
        Opening::New(open) => open_session(SessionOptions {
            workspace: open.workspace,
            model: Some(open.model),
            reasoning_effort: open.effort,
            instructions: open.instructions,
            read_only: open.permissions.read_only,
            exec: open.permissions.commands,
            web_search: open.permissions.web_search,
            agents: open.permissions.agents,
            host_tools: open.host_tools,
            checkpoint: true,
            origin: Some("reactor".into()),
            ..Default::default()
        }),
        Opening::Resume(agent) => resume_session(&agent),
    }
    .map_err(|e| format!("{}: {}", e.code, e.message))?;
    // re:agent restores host-tool declarations on resume but never the handler, so every
    // opening sets it.
    let (socket, session) = (launch.dir.join("host.sock"), launch.session.clone());
    api.set_host_tools(move |call| host_tools::forward(&socket, &session, call));
    watch::start(
        api.clone(),
        launch.dir,
        launch.session,
        launch.unwatched_limit,
    );
    reagent::session_socket::serve(api, launch.idle_exit)
}

fn saved(id: &str) -> Result<(), String> {
    let saved = saved_sessions().map_err(|e| e.message)?;
    let found = saved.into_iter().find(|s| s.session_id == id);
    println!("{}", serde_json::to_string(&found).unwrap());
    Ok(())
}

fn entries(id: &str, before: &str, limit: &str) -> Result<(), String> {
    let before = match before {
        "-" => None,
        n => Some(n.parse().map_err(|_| format!("{n} is not a position"))?),
    };
    let limit = limit
        .parse()
        .map_err(|_| format!("{limit} is not a limit"))?;
    let page = read_saved_entries(id, before, limit).map_err(|e| e.message)?;
    println!("{}", serde_json::to_string(&page).unwrap());
    Ok(())
}
