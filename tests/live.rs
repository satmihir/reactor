//! One opt-in run against a real model. It is ignored by `cargo test` and needs REACTOR_LIVE=1:
//!
//!     REACTOR_LIVE=1 cargo test --test live -- --ignored --no-capture
//!
//! Seats run with this process's environment, so re:agent uses whatever credentials it finds
//! (an API key in the environment, or `reagent login`'s ChatGPT connection). REACTOR_LIVE_MODEL
//! picks the model, gpt-6-luna by default. The check spends a few cents at most under a $1
//! budget. re:agent keeps the Session's checkpoint in the user's cache, as it does for any
//! Session; reactor's own files and the repository are temporary.

use reactor::{
    Config, HostTool, HostToolOutcome, Labels, Permissions, Price, Reactor, Spec, State, ToolCall,
    Workspace,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// PRICES are OpenAI's published standard rates in dollars per million tokens, from
/// https://developers.openai.com/docs/models/gpt-6-luna (read 2026-12-06). Cache writes
/// ($0.125) are not separately reported by re:agent, so they are not priced here.
const LUNA: Price = Price {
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

#[test]
#[ignore = "talks to a real model; run with REACTOR_LIVE=1 and --ignored"]
fn a_live_session_runs_end_to_end() {
    if std::env::var_os("REACTOR_LIVE").is_none() {
        println!("skipped: set REACTOR_LIVE=1 to run against a real model");
        return;
    }
    let model = std::env::var("REACTOR_LIVE_MODEL").unwrap_or_else(|_| "gpt-6-luna".into());
    let root = tempfile::Builder::new()
        .prefix("rxlive")
        .tempdir_in("/tmp")
        .unwrap();

    // 1. A throwaway repository with one small text file, and a reactor in a temporary folder.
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
    let reactor = Reactor::open(config).unwrap();

    // 2. Prices for the model and a $1 budget.
    let mut prices = BTreeMap::new();
    if model == "gpt-6-luna" {
        prices.insert(model.clone(), LUNA);
    }
    reactor.set_prices(prices).unwrap();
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

    // 3. One session with commands on and one host tool.
    let labels: Labels = [("check".to_string(), "live".to_string())].into();
    let spec = Spec {
        workspace: Workspace::Worktree {
            repo: repo.clone(),
            base: "main".into(),
            branch: "live-check".into(),
        },
        model: model.clone(),
        effort: Some("low".into()),
        instructions: Some(
            "You work in a small git repository. Use your tools; keep replies to one or two \
             sentences."
                .into(),
        ),
        permissions: Permissions {
            read_only: false,
            commands: true,
            web_search: false,
        },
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
    let pid = info.pid;
    println!("session {id} model {model} pid {pid:?}");

    // 4. One Run that reads the file, calls the host tool and appends a line.
    let run = reactor
        .send(
            &id,
            "Read notes.txt. Then call record_note once with one line describing the file. \
             Then append the line `- milk` to the end of notes.txt. Finally reply with the \
             receipt record_note returned.",
            None,
        )
        .unwrap();
    let end = reactor.wait(&id, &run).unwrap();
    let mut ok = true;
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
    let note = calls_now
        .first()
        .and_then(|c| c.arguments["note"].as_str())
        .unwrap_or("");
    ok &= verdict(
        "host tool called with a note",
        calls_now.len() == 1
            && calls_now[0].name == "record_note"
            && calls_now[0].session == id
            && calls_now[0].labels == labels
            && !note.trim().is_empty(),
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

    // 5. A second Run on the same live Session.
    let run2 = reactor
        .send(&id, "In one sentence: what line did you append?", None)
        .unwrap();
    let end2 = reactor.wait(&id, &run2).unwrap();
    ok &= verdict(
        "run 2 ended completed",
        end2.status == "completed" && end2.reply.contains("milk"),
        format!("status={} reply={:?}", end2.status, end2.reply),
    );

    let rows = reactor.usage(&labels).unwrap();
    for row in &rows {
        println!(
            "usage {}: input={} cached={} output={} reasoning={} unreported={} known={} \
             priced={} dollars={:.6}",
            row.model,
            row.input_tokens,
            row.cached_input_tokens,
            row.output_tokens,
            row.reasoning_tokens,
            row.unreported_attempts,
            row.known,
            row.priced,
            row.dollars
        );
    }
    for (n, e) in [(1, &end), (2, &end2)] {
        println!(
            "run {n} usage: input={} cached={} output={} reasoning={} known={} cost={:?}",
            e.usage.input_tokens,
            e.usage.cached_input_tokens,
            e.usage.output_tokens,
            e.usage.reasoning_tokens,
            e.usage.known,
            e.cost
        );
    }
    let row = rows.first();
    ok &= verdict(
        "usage recorded, known and priced",
        row.is_some_and(|r| r.known && r.priced && r.input_tokens > 0 && r.dollars > 0.0),
        format!("{} row(s)", rows.len()),
    );

    reactor.stop(&id).unwrap();
    reactor.retire(&id, true).unwrap();
    let after = reactor.status(&id).unwrap();
    let seat_running = pid.is_some_and(|pid| {
        let out = Command::new("ps")
            .args(["-p", &pid.to_string(), "-o", "command="])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).contains("seat")
    });
    ok &= verdict(
        "stopped and retired",
        after.state == State::Retired && after.pid.is_none() && !seat_running,
        format!(
            "state={:?} pid={:?} seat process running={seat_running}",
            after.state, after.pid
        ),
    );
    ok &= verdict("worktree removed", !worktree.exists(), worktree.display());

    let events = reactor.events(0, &Labels::new(), Duration::ZERO).unwrap();
    println!("events:");
    for e in &events {
        let mut extra = String::new();
        if let Some(run) = e.payload.get("run").and_then(|r| r.as_str()) {
            extra.push_str(&format!(
                " run={}",
                if run == run2 {
                    "2"
                } else if run == end.run {
                    "1"
                } else {
                    run
                }
            ));
        }
        if let Some(name) = e.payload.get("name").and_then(|r| r.as_str()) {
            extra.push_str(&format!(" name={name}"));
        }
        if let Some(status) = e.payload.get("status").and_then(|r| r.as_str()) {
            extra.push_str(&format!(" status={status}"));
        }
        println!("  {:>3} {}{}", e.seq, e.kind, extra);
    }
    let gaps = events.iter().filter(|e| e.kind == "usage_gap").count();
    println!("usage_gap events: {gaps}");
    assert!(ok, "the live check found problems; see the lines above");
}
