use crate::client::Connection;
use crate::seat::Launch;
use crate::{Config, Error};
use reagent::session_api::{SavedEntryPage, SavedSession, SessionRef};
use reagent::session_socket::Request;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{mpsc, Mutex};
use std::time::{Duration, Instant};

/// READY bounds how long a seat may take to open its Session and listen.
const READY: Duration = Duration::from_secs(60);

/// Seat is a running seat process as reactor knows it while it runs.
pub(crate) struct Seat {
    pub pid: u32,
    /// agent is the re:agent Session ID the seat serves.
    pub agent: String,
    pub socket: PathBuf,
    /// opening is the live opening, read by the follower when it attaches.
    pub opening: Mutex<Option<SessionRef>>,
    /// commands counts messages, questions and steers admitted by this opening.
    pub commands: AtomicUsize,
    /// ended is set, under the registry lock, once the process is gone.
    pub ended: AtomicBool,
    /// ending names why reactor asked the process to end, if it did.
    pub ending: Mutex<Option<&'static str>>,
    /// active is when the session last did or was asked anything, for the idle exit.
    pub active: Mutex<Instant>,
    /// connection carries short calls; re:agent's serve is slow to accept new ones.
    connection: Mutex<Option<Connection>>,
}

impl Seat {
    pub fn new(pid: u32, agent: String, socket: PathBuf) -> Self {
        Self {
            pid,
            agent,
            socket,
            opening: Mutex::new(None),
            commands: AtomicUsize::new(0),
            ended: AtomicBool::new(false),
            ending: Mutex::new(None),
            active: Mutex::new(Instant::now()),
            connection: Mutex::new(None),
        }
    }

    /// Call sends a request that is answered at once on the seat's held connection. A call
    /// that waits, such as `WaitRun`, takes a connection of its own instead.
    pub fn call<T: DeserializeOwned>(&self, request: &Request) -> Result<T, Error> {
        let mut held = self.connection.lock().unwrap();
        if held.is_none() {
            *held = Some(Connection::open(&self.socket)?);
        }
        let result = held.as_mut().unwrap().call(request);
        if result.as_ref().is_err_and(|e| e.code == "unavailable") {
            *held = None;
        }
        result
    }

    /// Answers says whether the seat answers on a connection of its own.
    pub fn answers(&self) -> bool {
        crate::client::answers(&self.socket)
    }

    /// Running says whether the seat's process still runs, so that a signal to its process
    /// ID reaches it and no other process: it answers, or it still owns its Session's lease,
    /// which re:agent holds for as long as the process lives and no other process can take.
    pub fn running(&self, config: &Config) -> bool {
        self.answers() || saved(config, &self.agent).is_ok_and(|s| s.is_some_and(|s| s.open))
    }

    pub fn touch(&self) {
        *self.active.lock().unwrap() = Instant::now();
    }

    pub fn ending(&self) -> bool {
        self.ending.lock().unwrap().is_some()
    }

    /// End asks the process to finish: re:agent's serve cancels live Runs, waits for them and
    /// closes the Session on SIGTERM. A process that no longer runs is not signalled, since
    /// its process ID may now belong to another.
    pub fn end(&self, config: &Config, why: &'static str) {
        self.ending.lock().unwrap().get_or_insert(why);
        if self.running(config) {
            signal(self.pid, libc::SIGTERM);
        }
    }
}

/// Ready is what a seat reports once its Session is open and listening.
pub(crate) struct Ready {
    pub pid: u32,
    pub agent: String,
    pub socket: PathBuf,
}

/// Launch starts a seat process in its own process group, so it outlives the consumer and a
/// signal meant for the consumer misses it, and waits for its ready line. Its stderr goes to
/// `log`.
pub(crate) fn launch(config: &Config, log: &Path, launch: &Launch) -> Result<Ready, String> {
    let stderr = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
        .map_err(|e| format!("open {}: {e}", log.display()))?;
    let mut child = Command::new(&config.seat[0])
        .args(&config.seat[1..])
        .envs(config.seat_env.iter().map(|(k, v)| (k, v)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(stderr)
        .process_group(0)
        .spawn()
        .map_err(|e| format!("start the seat program: {e}"))?;
    let pid = child.id();
    let mut stdin = child.stdin.take().unwrap();
    let line = format!("{}\n", serde_json::to_string(launch).unwrap());
    // A seat that dies before reading its line is reported below, from its log.
    let _ = stdin.write_all(line.as_bytes());
    drop(stdin);
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        // re:agent's serve prints one ready line and nothing more on stdout, so the pipe can
        // be left once it is read.
        let ready = BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
            .find_map(|line| serde_json::from_str::<Value>(&line).ok());
        let _ = tx.send(ready);
    });
    let ready = rx.recv_timeout(READY).ok().flatten();
    let ready = ready.and_then(|r| {
        Some(Ready {
            pid,
            agent: r["session_id"].as_str()?.to_owned(),
            socket: PathBuf::from(r["socket"].as_str()?),
        })
    });
    if ready.is_none() {
        let _ = child.kill();
    }
    // The process outlives this call; a thread reaps it when it exits.
    std::thread::spawn(move || {
        let _ = child.wait();
    });
    ready.ok_or_else(|| format!("the seat did not start: {}", last_line(log)))
}

/// Signal sends `signal` to a seat process.
pub(crate) fn signal(pid: u32, signal: libc::c_int) {
    unsafe {
        libc::kill(pid as libc::pid_t, signal);
    }
}

/// Released waits, up to `limit`, until no process owns a Session's lease, and returns what
/// re:agent saved for it then. A seat that is not reactor's child cannot be waited for, and its
/// process ID may already belong to another process, so this asks re:agent's store instead:
/// the lease is released when the process that held it is gone.
pub(crate) fn released(config: &Config, agent: &str, limit: Duration) -> Option<SavedSession> {
    let end = Instant::now() + limit;
    loop {
        let saved = saved(config, agent).ok().flatten();
        if saved.as_ref().is_none_or(|s| !s.open) || Instant::now() >= end {
            return saved;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Saved reads what re:agent's store holds for a Session, through the seat program.
pub(crate) fn saved(config: &Config, agent: &str) -> Result<Option<SavedSession>, String> {
    let output = read(config, &["saved", agent])?;
    serde_json::from_str(&output).map_err(|e| format!("the seat printed no saved Session: {e}"))
}

/// Entries reads a page of a Session's saved history ending before `before`.
pub(crate) fn entries(
    config: &Config,
    agent: &str,
    before: Option<u64>,
    limit: usize,
) -> Result<SavedEntryPage, String> {
    let before = before.map_or("-".into(), |b| b.to_string());
    let output = read(config, &["entries", agent, &before, &limit.to_string()])?;
    serde_json::from_str(&output).map_err(|e| format!("the seat printed no history: {e}"))
}

fn read(config: &Config, args: &[&str]) -> Result<String, String> {
    // reactor's folder comes last, where a Claude Code session's store is.
    let output = Command::new(&config.seat[0])
        .args(&config.seat[1..])
        .args(args)
        .arg(&config.dir)
        .envs(config.seat_env.iter().map(|(k, v)| (k, v)))
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("run the seat program: {e}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    // The answer is the last line; a consumer's own binary may print before it, as it may
    // before a seat's ready line.
    let output = String::from_utf8_lossy(&output.stdout);
    Ok(output.trim_end().lines().last().unwrap_or("").to_owned())
}

fn last_line(log: &Path) -> String {
    let mut text = String::new();
    let _ = std::fs::File::open(log).and_then(|mut f| f.read_to_string(&mut text));
    let line = text.lines().rev().find(|l| !l.trim().is_empty());
    match line {
        Some(line) => format!("{line} (log: {})", log.display()),
        None => format!("see {}", log.display()),
    }
}
