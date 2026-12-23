//! A stand-in for the Claude Code program, for the offline tests. It speaks the parts of
//! Claude Code's command line and stream-json protocol a seat uses, as Claude Code 2.1.357
//! was seen to speak them, and does what a message's words say:
//!
//! - `CALL name` calls the host tool `name` through the MCP server it was configured with and
//!   replies `Tool said: …`;
//! - `SLEEP n` runs a command for `n` milliseconds, taking any message that arrives meanwhile
//!   into the turn and replying `Steered: …` with it;
//! - `HOLD` runs a command until the turn is interrupted;
//! - `FAIL` ends the turn with an error, `LIMIT` with the plan's rate limit, `DIE` by exiting;
//! - `REPEAT` replies with the first message the session was ever sent;
//! - anything else gets `Done.`.
//!
//! Every model message reports 5 fresh input tokens, 4 read from the cache, 2 written to it
//! for an hour, and 3 output tokens. FAKE_CLAUDE_HOME is where it keeps sessions (one file
//! each, as Claude Code keeps transcripts), and logs each start's arguments, the names of the
//! ANTHROPIC and CLAUDE variables it was given, and its process ID.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, TryRecvError};
use std::time::{Duration, Instant};

const MODEL: &str = "fake-model-1";

fn flag(args: &[String], name: &str) -> Option<String> {
    let at = args.iter().position(|a| a == name)?;
    args.get(at + 1).cloned()
}

fn emit(frame: Value) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{frame}").unwrap();
    out.flush().unwrap();
}

fn log(home: &Path, name: &str, line: &Value) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(home.join(name))
        .unwrap();
    writeln!(file, "{line}").unwrap();
}

/// Used is what `messages` model messages used, in the shape of Claude Code's totals by model.
fn used(messages: u64, extra: u64) -> Value {
    json!({MODEL: {
        "inputTokens": 5 * messages + extra,
        "outputTokens": 3 * messages,
        "cacheReadInputTokens": 4 * messages,
        "cacheCreationInputTokens": 2 * messages,
        "cacheCreationEphemeral1hInputTokens": 2 * messages,
        "cacheCreationEphemeral5mInputTokens": 0,
        "costUSD": 0.0,
    }})
}

/// Host is the MCP server the seat configured, started when a tool is first called.
struct Host {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next: u64,
}

impl Host {
    fn start(config: &Path) -> Self {
        let config: Value = serde_json::from_slice(&std::fs::read(config).unwrap()).unwrap();
        let server = &config["mcpServers"]["host"];
        let args = server["args"].as_array().unwrap();
        let mut child = Command::new(server["command"].as_str().unwrap())
            .args(args.iter().map(|a| a.as_str().unwrap()))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let mut host = Self {
            _child: child,
            stdin,
            stdout,
            next: 0,
        };
        host.request(
            "initialize",
            json!({"protocolVersion": "2025-06-18", "capabilities": {}}),
        );
        writeln!(
            host.stdin,
            r#"{{"jsonrpc":"2.0","method":"notifications/initialized"}}"#
        )
        .unwrap();
        host
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next += 1;
        let message =
            json!({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params});
        writeln!(self.stdin, "{message}").unwrap();
        self.stdin.flush().unwrap();
        loop {
            let mut line = String::new();
            if self.stdout.read_line(&mut line).unwrap() == 0 {
                return json!({"isError": true, "content": [{"type": "text", "text": "gone"}]});
            }
            let answer: Value = serde_json::from_str(&line).unwrap();
            if answer["id"] == self.next {
                return answer["result"].clone();
            }
        }
    }
}

/// Input is what arrived on stdin: a user message, or a request to interrupt the turn.
enum Input {
    Message { id: Value, text: String },
    Interrupt,
}

struct Fake {
    session: String,
    file: PathBuf,
    mcp: Option<PathBuf>,
    host: Option<Host>,
    input: Receiver<Input>,
    waiting: Vec<(Value, String)>,
    closed: bool,
    messages: u64,
    turns: u64,
    /// total is what the process says it has used in all, which a resumed process starts
    /// from a made-up past, as Claude Code does after a clean exit.
    total: u64,
    past: u64,
}

impl Fake {
    /// Poll takes what has arrived on stdin; true if the turn was asked to stop.
    fn poll(&mut self) -> bool {
        let mut interrupted = false;
        loop {
            match self.input.try_recv() {
                Ok(Input::Message { id, text }) => {
                    emit(
                        json!({"type": "command_lifecycle", "command_uuid": id, "state": "queued"}),
                    );
                    self.waiting.push((id, text));
                }
                Ok(Input::Interrupt) => interrupted = true,
                Err(TryRecvError::Empty) => return interrupted,
                Err(TryRecvError::Disconnected) => {
                    self.closed = true;
                    return interrupted;
                }
            }
        }
    }

    fn assistant(&mut self, block: Value) {
        self.messages += 1;
        emit(json!({
            "type": "assistant",
            "parent_tool_use_id": null,
            "session_id": self.session,
            "message": {
                "id": format!("msg-{}-{}", std::process::id(), self.messages),
                "role": "assistant",
                "model": MODEL,
                "content": [block],
                "usage": {
                    "input_tokens": 5,
                    "cache_read_input_tokens": 4,
                    "cache_creation_input_tokens": 2,
                    "cache_creation": {"ephemeral_1h_input_tokens": 2, "ephemeral_5m_input_tokens": 0},
                    "output_tokens": 3,
                },
            },
        }));
    }

    fn tool_result(&self, call: &str, text: &str, failed: bool) {
        emit(json!({
            "type": "user",
            "parent_tool_use_id": null,
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": call, "content": text, "is_error": failed},
            ]},
        }));
    }

    /// Take starts a waiting message: says so, echoes it, and remembers it.
    fn take(&mut self, id: &Value, text: &str) {
        emit(json!({"type": "command_lifecycle", "command_uuid": id, "state": "started"}));
        emit(json!({
            "type": "user",
            "isReplay": true,
            "uuid": id,
            "parent_tool_use_id": null,
            "message": {"role": "user", "content": [{"type": "text", "text": text}]},
        }));
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.file)
            .unwrap();
        writeln!(file, "{}", text.replace('\n', " ")).unwrap();
    }

    /// Run runs a command for `limit`, or until interrupted when there is none. It returns
    /// false if the turn was interrupted.
    fn command(&mut self, call: &str, limit: Option<Duration>) -> bool {
        self.assistant(
            json!({"type": "tool_use", "id": call, "name": "Bash", "input": {"command": "sleep"}}),
        );
        let start = Instant::now();
        // With its input closed it goes on a while, as Claude Code finishes its turn.
        let orphaned = Duration::from_secs(20);
        while limit.is_none_or(|limit| start.elapsed() < limit) {
            if self.closed && start.elapsed() > orphaned {
                std::process::exit(0);
            }
            if self.poll() {
                self.tool_result(
                    call,
                    "The user doesn't want to proceed with this tool use.",
                    true,
                );
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        self.tool_result(call, "slept", false);
        true
    }

    fn turn(&mut self, id: Value, text: String) {
        self.turns += 1;
        let before = self.messages;
        emit(
            json!({"type": "system", "subtype": "init", "model": MODEL, "session_id": self.session}),
        );
        self.take(&id, &text);
        let mut taken = vec![id];
        let word = |name: &str| {
            text.split(name).nth(1).map(|rest| {
                rest.trim_start()
                    .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .next()
                    .unwrap_or("")
                    .to_owned()
            })
        };
        let call = format!("call-{}", self.turns);
        let mut failure: Option<Value> = None;
        let mut reply = "Done.".to_owned();
        if let Some(name) = word("CALL ") {
            let name_given = format!("mcp__host__{name}");
            self.assistant(json!({"type": "tool_use", "id": call, "name": name_given, "input": {"q": "the answer"}}));
            if self.host.is_none() {
                self.host = Some(Host::start(self.mcp.as_ref().expect("no --mcp-config")));
            }
            let host = self.host.as_mut().unwrap();
            let listed = host.request("tools/list", json!({}));
            let known = listed["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == name);
            assert!(known, "the server does not list {name}");
            let result = host.request(
                "tools/call",
                json!({"name": name, "arguments": {"q": "the answer"}}),
            );
            let said = result["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .to_owned();
            self.tool_result(&call, &said, result["isError"] == true);
            reply = format!("Tool said: {said}");
        } else if let Some(ms) = word("SLEEP ") {
            let limit = Duration::from_millis(ms.parse().unwrap());
            if !self.command(&call, Some(limit)) {
                failure = Some(json!({"subtype": "error_during_execution"}));
            }
        } else if text.contains("HOLD") {
            self.command(&call, None);
            failure = Some(json!({"subtype": "error_during_execution"}));
        } else if text.contains("FAIL") {
            failure = Some(
                json!({"subtype": "success", "api_error_status": 500, "result": "It failed."}),
            );
        } else if text.contains("LIMIT") {
            emit(json!({"type": "rate_limit_event", "rate_limit_info": {
                "status": "rejected", "rateLimitType": "five_hour", "resetsAt": 1798552800u64,
            }}));
            failure = Some(
                json!({"subtype": "success", "api_error_status": 429, "result": "You've hit your limit."}),
            );
        } else if text.contains("DIE") {
            self.assistant(json!({"type": "text", "text": "Dying."}));
            eprintln!("the fake was told to die");
            std::process::exit(3);
        } else if text.contains("REPEAT") {
            let saved = std::fs::read_to_string(&self.file).unwrap();
            reply = format!("Remembered: {}", saved.lines().next().unwrap_or(""));
        }
        // A message that arrived during the turn is taken into it.
        if failure.is_none() {
            self.poll();
            for (id, text) in std::mem::take(&mut self.waiting) {
                self.take(&id, &text);
                taken.push(id);
                reply = format!("{reply} Steered: {text}");
            }
            self.assistant(json!({"type": "text", "text": reply}));
        }
        let turn = self.messages - before;
        self.total += turn;
        let mut result = json!({
            "type": "result",
            "subtype": "success",
            "is_error": failure.is_some(),
            "session_id": self.session,
            "model_usage_since_last_result": used(turn, 0),
            "modelUsage": used(self.total, self.past),
        });
        match failure {
            Some(failure) => result
                .as_object_mut()
                .unwrap()
                .extend(failure.as_object().unwrap().clone()),
            None => result["result"] = json!(reply),
        }
        emit(result);
        for id in taken {
            emit(json!({"type": "command_lifecycle", "command_uuid": id, "state": "completed"}));
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--version") {
        println!("0.0.0 (fake Claude Code)");
        return;
    }
    let home = PathBuf::from(std::env::var_os("FAKE_CLAUDE_HOME").expect("FAKE_CLAUDE_HOME"));
    std::fs::create_dir_all(&home).unwrap();
    let given: Vec<String> = std::env::vars()
        .map(|(name, _)| name)
        .filter(|name| name.starts_with("ANTHROPIC") || name.starts_with("CLAUDE"))
        .collect();
    log(
        &home,
        "starts.log",
        &json!({"pid": std::process::id(), "args": args, "env": given}),
    );

    let resumed = flag(&args, "--resume");
    let session = resumed
        .clone()
        .or_else(|| flag(&args, "--session-id"))
        .unwrap_or_default();
    let file = home.join(format!("session-{session}"));
    // The first start can be made to find the session already there, as happens when a seat
    // dies before learning that Claude Code saved it.
    let trap = home.join("refuse-first");
    if resumed.is_none() && trap.exists() {
        std::fs::remove_file(&trap).unwrap();
        std::fs::write(&file, "").unwrap();
    }
    if args.iter().any(|a| a == "--no-session-persistence") {
        // A side question: one answer as one JSON object.
        let question = args.last().unwrap();
        let past = std::fs::read_to_string(&file)
            .unwrap_or_default()
            .lines()
            .count();
        let forked = args.iter().any(|a| a == "--fork-session");
        println!(
            "{}",
            json!({
                "type": "result",
                "is_error": false,
                "result": format!("Asked: {question} (after {past} messages, forked: {forked})"),
                "modelUsage": used(1, 0),
            })
        );
        return;
    }
    match (&resumed, file.exists()) {
        (None, true) => {
            eprintln!("Error: Session ID {session} is already in use.");
            std::process::exit(1);
        }
        (Some(_), false) => {
            eprintln!("No conversation found with session ID: {session}");
            std::process::exit(1);
        }
        (None, false) => std::fs::write(&file, "").unwrap(),
        (Some(_), true) => {}
    }
    let (send, input) = channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            let Ok(frame) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            let message = match frame["type"].as_str() {
                Some("user") => Input::Message {
                    id: frame["uuid"].clone(),
                    text: frame["message"]["content"][0]["text"]
                        .as_str()
                        .unwrap_or("")
                        .into(),
                },
                Some("control_request") if frame["request"]["subtype"] == "interrupt" => {
                    emit(json!({"type": "control_response", "response": {
                        "subtype": "success", "request_id": frame["request_id"],
                    }}));
                    Input::Interrupt
                }
                _ => continue,
            };
            if send.send(message).is_err() {
                return;
            }
        }
    });
    let mut fake = Fake {
        session,
        file,
        mcp: flag(&args, "--mcp-config").map(PathBuf::from),
        host: None,
        input,
        waiting: Vec::new(),
        closed: false,
        messages: 0,
        turns: 0,
        total: 0,
        past: if resumed.is_some() { 1000 } else { 0 },
    };
    loop {
        fake.poll();
        if fake.waiting.is_empty() {
            if fake.closed {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        let (id, text) = fake.waiting.remove(0);
        fake.turn(id, text);
    }
}
