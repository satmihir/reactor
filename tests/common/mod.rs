//! Shared fixtures: a loopback server playing the model, a git repository to make worktrees
//! from, and a reactor whose seats are the real `reactor seat` processes.
#![allow(dead_code)]

use reactor::{Config, Event, HostTool, Labels, Permissions, Reactor, Spec, Workspace};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub const MODEL: &str = "gpt-6.1-sol";

/// LIMIT bounds every wait on something a test expects to happen.
pub const LIMIT: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Seen {
    requests: Vec<Value>,
    held: usize,
}

/// Provider plays the model over the OpenAI Responses protocol. Its answer depends on the
/// request's latest input item: a tool's output is echoed back as `Tool said: …`; words
/// `CALL name` make a call to tool `name`; `SPAWN model` starts a built-in agent on that model,
/// told to say hello; `HOLD` keeps the response open until the test ends or the client goes
/// away; anything else gets `Done.`. Every response reports 11 input and 3 output tokens, except
/// one whose input says `UNMETERED`, which reports none.
pub struct Provider {
    pub url: String,
    stop: Arc<AtomicBool>,
    seen: Arc<(Mutex<Seen>, Condvar)>,
}

impl Provider {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let seen: Arc<(Mutex<Seen>, Condvar)> = Arc::default();
        let (thread_stop, thread_seen) = (stop.clone(), seen.clone());
        std::thread::spawn(move || {
            while !thread_stop.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        let (stop, seen) = (thread_stop.clone(), thread_seen.clone());
                        std::thread::spawn(move || answer(stream, &stop, &seen));
                    }
                    Err(_) => std::thread::sleep(Duration::from_millis(5)),
                }
            }
        });
        Self { url, stop, seen }
    }

    /// Wait_held waits until `n` responses have been held open in all.
    pub fn wait_held(&self, n: usize) {
        let (seen, changed) = &*self.seen;
        let guard = seen.lock().unwrap();
        let (guard, timeout) = changed
            .wait_timeout_while(guard, LIMIT, |s| s.held < n)
            .unwrap();
        assert!(
            !timeout.timed_out(),
            "only {} responses were held",
            guard.held
        );
    }

    pub fn requests(&self) -> usize {
        self.seen.0.lock().unwrap().requests.len()
    }

    /// Requests_to counts the requests made to one model.
    pub fn requests_to(&self, model: &str) -> usize {
        let seen = self.seen.0.lock().unwrap();
        seen.requests.iter().filter(|r| r["model"] == model).count()
    }
}

impl Drop for Provider {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

fn read_request(stream: &mut TcpStream) -> Option<String> {
    let mut header = vec![];
    while !header.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).ok()?;
        header.push(byte[0]);
    }
    let size = String::from_utf8(header).ok()?.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.eq_ignore_ascii_case("content-length")
            .then(|| v.trim().parse::<usize>().unwrap())
    })?;
    let mut body = vec![0; size];
    stream.read_exact(&mut body).ok()?;
    String::from_utf8(body).ok()
}

fn answer(mut stream: TcpStream, stop: &AtomicBool, seen: &(Mutex<Seen>, Condvar)) {
    let Some(body) = read_request(&mut stream) else {
        return;
    };
    let request: Value = serde_json::from_str(&body).unwrap();
    let number = {
        let mut seen = seen.0.lock().unwrap();
        seen.requests.push(request.clone());
        seen.requests.len()
    };
    let _ = write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
    );
    let latest = request["input"].as_array().unwrap().last().unwrap().clone();
    let said = latest.to_string();
    let text = |text: &str| json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":text}]});
    let output = if latest["type"] == "function_call_output" {
        text(&format!(
            "Tool said: {}",
            latest["output"].as_str().unwrap_or("")
        ))
    } else if let Some(model) = said.split("SPAWN ").nth(1) {
        let model: String = model
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || "-.".contains(*c))
            .collect();
        let arguments = json!({"task":"Say hello.","context":{},"model":model}).to_string();
        json!({"type":"function_call","status":"completed","call_id":format!("call-spawn-{number}"),"name":"spawn","arguments":arguments})
    } else if let Some(name) = said.split("CALL ").nth(1) {
        let name: String = name
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        json!({"type":"function_call","status":"completed","call_id":format!("call-{name}"),"name":name,"arguments":r#"{"q":"the answer"}"#})
    } else if said.contains("HOLD") {
        {
            let mut s = seen.0.lock().unwrap();
            s.held += 1;
            seen.1.notify_all();
        }
        while !stop.load(Ordering::Acquire) && stream.write_all(b": held\n\n").is_ok() {
            std::thread::sleep(Duration::from_millis(10));
        }
        return;
    } else {
        text("Done.")
    };
    let mut response = json!({"id":"fixture","status":"completed","model":MODEL,"output":[output],"usage":{"input_tokens":11,"output_tokens":3}});
    if said.contains("UNMETERED") {
        response.as_object_mut().unwrap().remove("usage");
    }
    let event = json!({"type":"response.completed","response":response});
    let _ = write!(stream, "event: response.completed\ndata: {event}\n\n");
}

/// Root is a test's folder, under /tmp so socket paths inside it stay short on macOS.
pub fn root() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("rx")
        .tempdir_in("/tmp")
        .unwrap()
}

/// Config runs seats from the `reactor` binary with their own HOME under `root`, against
/// `provider`.
pub fn config(root: &Path, provider_url: &str) -> Config {
    let mut config = Config::new(
        root.join("reactor"),
        vec![env!("CARGO_BIN_EXE_reactor").into(), "seat".into()],
    );
    config.seat_env = vec![
        ("HOME".into(), root.into()),
        ("XDG_CACHE_HOME".into(), root.join("cache").into()),
        ("OPENAI_API_KEY".into(), "offline-fixture".into()),
        ("REAGENT_OPENAI_BASE_URL".into(), provider_url.into()),
    ];
    config
}

/// Repo makes a git repository with one commit on `main`.
pub fn repo(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(repo.join("README"), "fixture\n").unwrap();
    for args in [
        &["init", "--quiet", "--initial-branch", "main"][..],
        &["add", "README"],
        &[
            "-c",
            "user.name=fixture",
            "-c",
            "user.email=fixture@example.com",
            "commit",
            "--quiet",
            "-m",
            "start",
        ],
    ] {
        let status = Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }
    repo
}

pub fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// Spec makes a worktree of `repo` on `branch`.
pub fn spec(repo: &Path, branch: &str, pairs: &[(&str, &str)]) -> Spec {
    Spec {
        harness: Default::default(),
        workspace: Workspace::Worktree {
            repo: repo.into(),
            base: "main".into(),
            branch: branch.into(),
        },
        model: MODEL.into(),
        effort: None,
        instructions: Some("You are a fixture. Answer briefly.".into()),
        permissions: Permissions::default(),
        host_tools: vec![],
        labels: labels(pairs),
    }
}

pub fn lookup_tool() -> HostTool {
    HostTool {
        name: "lookup".into(),
        description: "Look something up in the consumer's records.".into(),
        input_schema: json!({"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}),
        read_only: true,
    }
}

/// Fixture is one test's provider, folder and reactor. Dropping it ends every seat it started.
pub struct Fixture {
    pub reactor: Reactor,
    pub provider: Provider,
    pub repo: PathBuf,
    pub root: tempfile::TempDir,
}

impl Fixture {
    pub fn new() -> Self {
        Self::with(|_| {})
    }

    pub fn with(adjust: impl FnOnce(&mut Config)) -> Self {
        let root = root();
        let provider = Provider::start();
        let repo = repo(root.path());
        let mut config = config(root.path(), &provider.url);
        adjust(&mut config);
        let reactor = Reactor::open(config).unwrap();
        Self {
            reactor,
            provider,
            repo,
            root,
        }
    }

    /// Event waits for the first event after `after` of `kind` that `matches`.
    pub fn event(&self, after: u64, kind: &str, matches: impl Fn(&Event) -> bool) -> Event {
        event(&self.reactor, after, kind, matches)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        kill_seats(&self.reactor);
    }
}

/// Event waits for the first event after `after` of `kind` that `matches`.
pub fn event(reactor: &Reactor, after: u64, kind: &str, matches: impl Fn(&Event) -> bool) -> Event {
    let end = Instant::now() + LIMIT;
    let mut cursor = after;
    loop {
        let left = end.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "no {kind} event after {after}");
        for event in reactor.events(cursor, &Labels::new(), left).unwrap() {
            cursor = event.seq;
            if event.kind == kind && matches(&event) {
                return event;
            }
        }
    }
}

/// CONSUMER names the environment variable that makes a test run as a child consumer, in a
/// process the parent test can kill, against the parent's folder and provider.
pub const CONSUMER: &str = "REACTOR_TEST_CONSUMER";

/// As_consumer returns the root and provider URL when this process is a child consumer.
pub fn as_consumer() -> Option<(PathBuf, String)> {
    let value = std::env::var(CONSUMER).ok()?;
    let (root, url) = value.split_once('|').unwrap();
    Some((root.into(), url.into()))
}

/// Consumer runs test `name` again as a child consumer and returns it, its stdout piped.
pub fn consumer(name: &str, root: &Path, provider_url: &str) -> std::process::Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--test-threads=1"])
        .env(CONSUMER, format!("{}|{provider_url}", root.display()))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap()
}

/// Said reads the child's stdout until it has said each of `words`, in any order, and returns
/// the words after each on its line.
pub fn said(
    lines: &mut impl Iterator<Item = std::io::Result<String>>,
    words: &[&str],
) -> Vec<Vec<String>> {
    let mut found: Vec<Option<Vec<String>>> = vec![None; words.len()];
    while found.iter().any(Option::is_none) {
        let line = lines.next().expect("the consumer ended early").unwrap();
        for (n, word) in words.iter().enumerate() {
            // The harness may have begun the line with the test's name.
            if let Some((_, rest)) = line.split_once(word) {
                found[n] = Some(rest.split_whitespace().map(str::to_owned).collect());
            }
        }
    }
    found.into_iter().map(Option::unwrap).collect()
}

/// Tell writes a line for the parent test, straight to stdout, which the harness's capture of
/// `println!` does not reach.
pub fn tell(line: &str) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}").unwrap();
    stdout.flush().unwrap();
}

/// Kill ends a process at once, as a crash would.
pub fn kill(child: &mut std::process::Child) {
    child.kill().unwrap();
    child.wait().unwrap();
}

/// Kill_seats ends every seat a reactor knows of, for a test's cleanup.
pub fn kill_seats(reactor: &Reactor) {
    for session in reactor.list(&Labels::new()).unwrap_or_default() {
        if let Some(pid) = session.pid {
            unsafe { libc::kill(pid as i32, libc::SIGKILL) };
        }
    }
}
