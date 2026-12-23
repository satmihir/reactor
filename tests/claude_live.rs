//! One opt-in run against the real Claude Code. It is ignored by `cargo test` and needs
//! REACTOR_LIVE=1:
//!
//!     REACTOR_LIVE=1 cargo test --test claude_live -- --ignored --no-capture
//!
//! It runs the `claude` on this process's PATH (REACTOR_LIVE_CLAUDE names another), signed in
//! however that Claude Code is: reactor takes keys and endpoints out of its environment, so a
//! subscription login is what it uses. REACTOR_LIVE_CLAUDE_MODEL picks the model, haiku by
//! default. The check takes about a minute and spends a few cents of usage under a $1 budget.
//! Claude Code keeps the session's transcript under the user's `~/.claude`, as it does for any
//! session; reactor's own files and the repository are temporary.

use reactor::{
    Config, Event, Harness, HostTool, HostToolOutcome, Labels, Permissions, Price, Reactor, Spec,
    State, ToolCall, Workspace,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// HAIKU is what Claude Code itself priced claude-haiku-5-5 at on 2026-12-23, worked out from
/// the cost it reported for known token counts, in dollars per million tokens.
const HAIKU: Price = Price {
    input: 0.10,
    cached_input: 0.01,
    output: 0.50,
};

const RECEIPT: &str = "NOTE-7731";

fn git(repo: &Path, args: &[&str]) {
    let status = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?}");
}

fn verdict(name: &str, ok: bool, detail: impl std::fmt::Display) -> bool {
    println!("{} {name}: {detail}", if ok { "PASS" } else { "FAIL" });
    ok
}

/// Event waits up to two minutes for the first event after `after` of `kind` that `matches`.
fn event(reactor: &Reactor, after: u64, kind: &str, matches: impl Fn(&Event) -> bool) -> Event {
    let end = Instant::now() + Duration::from_secs(120);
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

fn last_seq(reactor: &Reactor) -> u64 {
    let mut cursor = 0;
    loop {
        let events = reactor
            .events(cursor, &Labels::new(), Duration::ZERO)
            .unwrap();
        match events.last() {
            Some(event) => cursor = event.seq,
            None => return cursor,
        }
    }
}

#[test]
#[ignore = "runs the real Claude Code; run with REACTOR_LIVE=1 and --ignored"]
fn a_live_claude_code_session_runs_end_to_end() {
    if std::env::var_os("REACTOR_LIVE").is_none() {
        println!("skipped: set REACTOR_LIVE=1 to run the real Claude Code");
        return;
    }
    let model = std::env::var("REACTOR_LIVE_CLAUDE_MODEL").unwrap_or_else(|_| "haiku".into());
    let root = tempfile::Builder::new()
        .prefix("rxlive")
        .tempdir_in("/tmp")
        .unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(
        repo.join("notes.txt"),
        "Shopping list\n- apples\n- bread\n- coffee\n",
    )
    .unwrap();
    git(&repo, &["init", "--quiet", "--initial-branch", "main"]);
    git(&repo, &["add", "notes.txt"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=live",
            "-c",
            "user.email=live@example.com",
            "commit",
            "--quiet",
            "-m",
            "start",
        ],
    );
    let mut config = Config::new(
        root.path().join("reactor"),
        vec![env!("CARGO_BIN_EXE_reactor").into(), "seat".into()],
    );
    config.idle_exit = Duration::from_secs(120);
    if let Some(program) = std::env::var_os("REACTOR_LIVE_CLAUDE") {
        config.claude.program = program;
    }
    let reactor = Reactor::open(config).unwrap();
    reactor
        .set_prices(BTreeMap::from([("claude-haiku-5-5".to_string(), HAIKU)]))
        .unwrap();
    reactor.set_budget(Some(1.0)).unwrap();

    let calls: Arc<Mutex<Vec<ToolCall>>> = Arc::default();
    let seen = calls.clone();
    reactor
        .on_tool(move |call| {
            seen.lock().unwrap().push(call.clone());
            HostToolOutcome {
                ok: true,
                message: String::new(),
                data: json!({"saved": true, "receipt": RECEIPT}),
            }
        })
        .unwrap();

    let labels: Labels = [("check".to_string(), "live".to_string())].into();
    let spec = Spec {
        harness: Harness::ClaudeCode,
        workspace: Workspace::Worktree {
            repo: repo.clone(),
            base: "main".into(),
            branch: "live-check".into(),
        },
        model: model.clone(),
        effort: None,
        instructions: Some(
            "You work in a small git repository. Use your tools; keep replies to one or two \
             sentences."
                .into(),
        ),
        permissions: Permissions::default(),
        host_tools: vec![HostTool {
            name: "record_note".into(),
            description: "Record a one-line note for the host. Returns a receipt.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {"note": {"type": "string", "description": "One line."}},
                "required": ["note"],
                "additionalProperties": false
            }),
            read_only: true,
        }],
        labels: labels.clone(),
    };
    let id = reactor.start(spec).unwrap();
    let info = reactor.status(&id).unwrap();
    let worktree = info.workspace.clone();
    let claude_session = info.agent_session.clone().unwrap_or_default();
    println!(
        "session {id} model {model} pid {:?} claude session {claude_session}",
        info.pid
    );
    let mut ok = true;

    // 1. A Run that reads a file, calls the host tool and edits the file.
    let run = reactor
        .send(
            &id,
            "Read notes.txt. Then call the record_note tool once with one line describing the \
             file. Then append the line `- milk` to the end of notes.txt. Finally reply with the \
             receipt record_note returned.",
            None,
        )
        .unwrap();
    let end = reactor.wait(&id, &run).unwrap();
    ok &= verdict(
        "run 1 ended completed",
        end.status == "completed",
        format!(
            "status={} reason={:?} steps={} tool_calls={}",
            end.status, end.reason, end.steps, end.tool_calls
        ),
    );
    println!("run 1 reply: {}", end.reply);
    let calls_now = calls.lock().unwrap().clone();
    ok &= verdict(
        "host tool called with a note",
        calls_now.len() == 1
            && calls_now[0].name == "record_note"
            && calls_now[0].session == id
            && calls_now[0].labels == labels
            && calls_now[0].arguments["note"]
                .as_str()
                .is_some_and(|n| !n.trim().is_empty()),
        format!(
            "{} call(s); arguments {}",
            calls_now.len(),
            calls_now
                .iter()
                .map(|c| c.arguments.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    );
    ok &= verdict(
        "agent got the tool's answer",
        end.reply.contains(RECEIPT),
        format!("reply mentions {RECEIPT}: {}", end.reply.contains(RECEIPT)),
    );
    let text = std::fs::read_to_string(worktree.join("notes.txt")).unwrap_or_default();
    let base = std::fs::read_to_string(repo.join("notes.txt")).unwrap();
    ok &= verdict(
        "file changed in the worktree only",
        text.lines().last().map(str::trim) == Some("- milk")
            && base == "Shopping list\n- apples\n- bread\n- coffee\n",
        format!("worktree notes.txt ends {:?}", text.lines().last()),
    );
    let host_call = reactor
        .events(0, &Labels::new(), Duration::ZERO)
        .unwrap()
        .into_iter()
        .find(|e| e.kind == "host_tool_call");
    ok &= verdict(
        "the host tool call is in the event stream under its own name",
        host_call
            .as_ref()
            .is_some_and(|e| e.payload["name"] == "record_note"),
        host_call.map_or("none".to_string(), |e| e.payload["name"].to_string()),
    );

    // 2. Guidance given while a command runs is taken within the same Run.
    let before = last_seq(&reactor);
    let run2 = reactor
        .send(
            &id,
            "Run the shell command `sleep 6; echo one`. After it finishes, reply with the single \
             word DONE.",
            None,
        )
        .unwrap();
    event(&reactor, before, "tool_call", |e| e.payload["run"] == run2);
    reactor
        .steer(
            &id,
            &run2,
            "Also include the word PINEAPPLE in your final reply.",
        )
        .unwrap();
    let end2 = reactor.wait(&id, &run2).unwrap();
    ok &= verdict(
        "run 2 took the guidance",
        end2.status == "completed" && end2.reply.contains("PINEAPPLE"),
        format!("status={} reply={:?}", end2.status, end2.reply),
    );

    // 3. A side question is answered from the session's context without entering it.
    let answer = reactor.ask(
        &id,
        "Which word were you told to include in your final reply? Answer with that one word.",
    );
    ok &= verdict(
        "a side question is answered",
        answer
            .as_ref()
            .is_ok_and(|a| a.to_uppercase().contains("PINEAPPLE")),
        format!("{answer:?}"),
    );

    // 4. A Run is cancelled in the middle of a command, and the session goes on.
    let before = last_seq(&reactor);
    let run3 = reactor
        .send(
            &id,
            "Run the shell command `sleep 60; echo finished`.",
            None,
        )
        .unwrap();
    event(&reactor, before, "tool_call", |e| e.payload["run"] == run3);
    let asked = Instant::now();
    reactor.cancel(&id, &run3).unwrap();
    let end3 = reactor.wait(&id, &run3).unwrap();
    ok &= verdict(
        "run 3 was cancelled promptly",
        end3.status == "cancelled" && asked.elapsed() < Duration::from_secs(20),
        format!("status={} after {:?}", end3.status, asked.elapsed()),
    );

    // 5. The session is stopped, and the next message resumes it with its memory.
    reactor.stop(&id).unwrap();
    ok &= verdict(
        "stopped",
        reactor.status(&id).unwrap().state == State::Stopped,
        format!("{:?}", reactor.status(&id).unwrap().state),
    );
    let run4 = reactor
        .send(
            &id,
            "In one sentence: what line did you append to notes.txt?",
            None,
        )
        .unwrap();
    let end4 = reactor.wait(&id, &run4).unwrap();
    ok &= verdict(
        "run 4 resumed the session",
        end4.status == "completed" && end4.reply.contains("milk"),
        format!(
            "status={} reason={:?} reply={:?}",
            end4.status, end4.reason, end4.reply
        ),
    );

    let rows = reactor.usage(&labels).unwrap();
    for row in &rows {
        println!(
            "usage {}: input={} cached={} output={} known={} priced={} dollars={:.6}",
            row.model,
            row.input_tokens,
            row.cached_input_tokens,
            row.output_tokens,
            row.known,
            row.priced,
            row.dollars
        );
    }
    for (n, e) in [(1, &end), (2, &end2), (3, &end3), (4, &end4)] {
        println!(
            "run {n} usage: input={} cached={} output={} cost={:?}",
            e.usage.input_tokens, e.usage.cached_input_tokens, e.usage.output_tokens, e.cost
        );
    }
    ok &= verdict(
        "usage recorded and known",
        rows.iter()
            .any(|r| r.known && r.input_tokens > 0 && r.output_tokens > 0),
        format!("{} row(s)", rows.len()),
    );
    if model == "haiku" {
        ok &= verdict(
            "usage priced",
            rows.iter().any(|r| r.priced && r.dollars > 0.0),
            format!("{:.6} dollars", rows.iter().map(|r| r.dollars).sum::<f64>()),
        );
    }
    let history = reactor.read(&id, None).unwrap();
    ok &= verdict(
        "history can be read",
        history.total > 4 && !history.entries.is_empty(),
        format!("{} entries", history.total),
    );

    reactor.retire(&id, true).unwrap();
    let after = reactor.status(&id).unwrap();
    let listed = Command::new("ps")
        .args(["-ax", "-o", "command="])
        .output()
        .unwrap();
    let left = String::from_utf8_lossy(&listed.stdout)
        .lines()
        .filter(|l| l.contains(&claude_session))
        .count();
    ok &= verdict(
        "retired with no process left",
        after.state == State::Retired && after.pid.is_none() && left == 0,
        format!(
            "state={:?} pid={:?} processes left={left}",
            after.state, after.pid
        ),
    );
    ok &= verdict("worktree removed", !worktree.exists(), worktree.display());

    let events = reactor.events(0, &Labels::new(), Duration::ZERO).unwrap();
    let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
    for e in &events {
        *kinds.entry(e.kind.clone()).or_default() += 1;
    }
    println!("events: {kinds:?}");
    assert!(ok, "the live check found problems; see the lines above");
}
