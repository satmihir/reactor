//! Sessions of the Claude Code harness, run offline against `tests/fake/claude.rs`, a stand-in
//! for the Claude Code program that does what a message's words say.

mod common;

use common::*;
use reactor::{Config, Harness, HostToolOutcome, Labels, Price, Reactor, Spec, State, Workspace};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const FAKE_MODEL: &str = "fake-model-1";

/// Claude points a fixture's Claude Code seats at the stand-in, which keeps its sessions and
/// its log of starts under the fixture's root.
fn claude(config: &mut Config) {
    let built = Path::new(env!("CARGO_BIN_EXE_reactor")).parent().unwrap();
    let fake = built.join("examples/fake_claude");
    // `cargo test` builds examples; `cargo test --test claude` alone does not.
    static BUILT: std::sync::Once = std::sync::Once::new();
    BUILT.call_once(|| {
        if !fake.exists() {
            let status = std::process::Command::new(env!("CARGO"))
                .args(["build", "--quiet", "--example", "fake_claude"])
                .current_dir(env!("CARGO_MANIFEST_DIR"))
                .status()
                .unwrap();
            assert!(status.success(), "build the stand-in for Claude Code");
        }
    });
    config.claude.program = fake.into();
    let home = config.dir.parent().unwrap().join("fake");
    config.claude.env = vec![("FAKE_CLAUDE_HOME".into(), home.into())];
}

fn home(f: &Fixture) -> PathBuf {
    f.root.path().join("fake")
}

fn claude_spec(repo: &Path, branch: &str) -> Spec {
    let mut spec = spec(repo, branch, &[("seat", "claude")]);
    spec.harness = Harness::ClaudeCode;
    spec.model = "haiku".into();
    spec
}

/// Starts reads what each start of the stand-in logged: its arguments, the names of the
/// ANTHROPIC and CLAUDE variables it was given, and its process ID.
fn starts(f: &Fixture) -> Vec<Value> {
    let log = std::fs::read_to_string(home(f).join("starts.log")).unwrap_or_default();
    log.lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn args(start: &Value) -> Vec<&str> {
    let args = start["args"].as_array().unwrap();
    args.iter().map(|a| a.as_str().unwrap()).collect()
}

fn after<'a>(args: &[&'a str], flag: &str) -> Option<&'a str> {
    let at = args.iter().position(|a| *a == flag)?;
    args.get(at + 1).copied()
}

fn alive(pid: u64) -> bool {
    unsafe { libc::kill(pid as i32, 0) == 0 }
}

/// Working sends `text` and returns its Run once the stand-in has started a command in it.
fn working(f: &Fixture, id: &str, text: &str) -> String {
    let run = f.reactor.send(id, text, None).unwrap();
    f.event(0, "tool_call", |e| e.payload["run"] == run.as_str());
    run
}

#[test]
fn a_claude_code_session_answers_a_message_and_is_metered_by_model() {
    let f = Fixture::with(|config| {
        claude(config);
        // What a consumer run from inside Claude Code, or holding a key, would pass on.
        config
            .seat_env
            .push(("ANTHROPIC_API_KEY".into(), "not-for-the-seat".into()));
        config.seat_env.push(("CLAUDECODE".into(), "1".into()));
        config
            .seat_env
            .push(("CLAUDE_CODE_OAUTH_TOKEN".into(), "kept".into()));
    });
    let price = Price {
        input: 1.0,
        cached_input: 0.1,
        output: 5.0,
    };
    let prices = BTreeMap::from([(FAKE_MODEL.to_string(), price)]);
    f.reactor.set_prices(prices).unwrap();
    let id = f.reactor.start(claude_spec(&f.repo, "hello")).unwrap();
    let status = f.reactor.status(&id).unwrap();
    assert_eq!(status.state, State::Idle);
    let session = status.agent_session.unwrap();
    assert_eq!(
        session.len(),
        36,
        "Claude Code's session ID is a UUID: {session}"
    );

    let run = f.reactor.send(&id, "Say hello.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert_eq!(end.reply, "Done.");
    assert_eq!((end.steps, end.tool_calls), (1, 0));
    // 5 fresh, 4 read from the cache and 2 written to it are 11 of input.
    assert_eq!(
        (end.usage.input_tokens, end.usage.cached_input_tokens),
        (11, 4)
    );
    assert_eq!(end.usage.output_tokens, 3);

    // The row is the model Claude Code said it ran, not the family name it was given, and the
    // hour-long cache write is priced at twice the input price.
    let rows = f.reactor.usage(&Labels::new()).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].model, FAKE_MODEL);
    assert_eq!((rows[0].input_tokens, rows[0].output_tokens), (11, 3));
    let dollars = (5.0 * 1.0 + 4.0 * 0.1 + 2.0 * 2.0 + 3.0 * 5.0) / 1e6;
    assert!(
        (rows[0].dollars - dollars).abs() < 1e-12,
        "{}",
        rows[0].dollars
    );
    assert!(
        end.cost.is_some(),
        "the Run is priced at the model that ran"
    );

    let starts = starts(&f);
    assert_eq!(starts.len(), 1);
    let args = args(&starts[0]);
    assert_eq!(after(&args, "--session-id"), Some(session.as_str()));
    assert_eq!(after(&args, "--model"), Some("haiku"));
    assert_eq!(after(&args, "--setting-sources"), Some("project"));
    assert_eq!(after(&args, "--permission-mode"), Some("bypassPermissions"));
    assert_eq!(
        after(&args, "--append-system-prompt"),
        Some("You are a fixture. Answer briefly.")
    );
    assert!(args.contains(&"--strict-mcp-config"));
    assert!(!args.contains(&"--mcp-config"), "it has no host tools");
    let withheld: Vec<&str> = after(&args, "--disallowedTools")
        .unwrap()
        .split(',')
        .collect();
    for tool in ["WebSearch", "Task", "CronCreate"] {
        assert!(withheld.contains(&tool), "{tool} is withheld: {withheld:?}");
    }
    assert!(!withheld.contains(&"Bash") && !withheld.contains(&"Edit"));
    // Only the subscription's token survives of what would change how Claude Code signs in;
    // the other variable is the seat's own, for how long a host tool may take.
    let mut env: Vec<&str> = starts[0]["env"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    env.sort();
    assert_eq!(
        env,
        [
            "CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT",
            "CLAUDE_CODE_OAUTH_TOKEN"
        ]
    );
}

#[test]
fn permissions_decide_which_tools_claude_code_is_denied() {
    let f = Fixture::with(claude);
    let mut spec = claude_spec(&f.repo, "reader");
    spec.permissions.read_only = true;
    spec.permissions.web_search = true;
    spec.permissions.agents = true;
    spec.effort = Some("high".into());
    let id = f.reactor.start(spec).unwrap();
    let run = f.reactor.send(&id, "Say hello.", None).unwrap();
    f.reactor.wait(&id, &run).unwrap();
    let starts = starts(&f);
    let args = args(&starts[0]);
    assert_eq!(after(&args, "--effort"), Some("high"));
    let withheld: Vec<&str> = after(&args, "--disallowedTools")
        .unwrap()
        .split(',')
        .collect();
    for tool in ["Edit", "Write", "Bash"] {
        assert!(withheld.contains(&tool), "{tool} is withheld: {withheld:?}");
    }
    for tool in ["WebSearch", "Task"] {
        assert!(!withheld.contains(&tool), "{tool} is allowed: {withheld:?}");
    }
}

#[test]
fn a_model_or_effort_claude_code_does_not_have_is_refused() {
    let f = Fixture::with(claude);
    for (model, effort, named) in [
        (MODEL, None, MODEL),
        ("", None, "no model"),
        ("claude-", None, "claude-"),
        ("opus", Some("extreme"), "extreme"),
    ] {
        let mut spec = claude_spec(&f.repo, "refused");
        spec.model = model.into();
        spec.effort = effort.map(Into::into);
        let refused = f.reactor.start(spec).unwrap_err();
        assert_eq!(refused.code, "invalid_argument");
        assert!(refused.message.contains(named), "{}", refused.message);
    }
    assert!(f.reactor.list(&Labels::new()).unwrap().is_empty());
    let mut spec = claude_spec(&f.repo, "refused");
    spec.model = "claude-fable-5-2".into();
    spec.effort = Some("xhigh".into());
    f.reactor.start(spec).unwrap();
}

#[test]
fn a_host_tool_call_from_claude_code_reaches_the_handler() {
    let f = Fixture::with(claude);
    f.reactor
        .on_tool(|call| HostToolOutcome {
            ok: true,
            message: String::new(),
            data: json!({"answer": 42, "asked": call.arguments["q"], "by": call.labels["seat"]}),
        })
        .unwrap();
    let mut spec = claude_spec(&f.repo, "lookup");
    spec.host_tools = vec![lookup_tool()];
    let id = f.reactor.start(spec).unwrap();
    let run = f.reactor.send(&id, "CALL lookup please", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert_eq!(
        end.reply,
        r#"Tool said: {"answer":42,"asked":"the answer","by":"claude"}"#
    );
    assert_eq!((end.steps, end.tool_calls), (2, 1));

    // The call is in the stream under the tool's own name, not Claude Code's name for it.
    let call = f.event(0, "host_tool_call", |e| e.session.as_deref() == Some(&id));
    assert_eq!(call.payload["name"], "lookup");
    assert_eq!(call.payload["arguments"], r#"{"q":"the answer"}"#);
    let result = f.event(call.seq, "tool_result", |_| true);
    assert_eq!(result.payload["ok"], true);
    assert_eq!(result.payload["name"], "lookup");
    let reply = f.event(result.seq, "reply", |_| true);
    assert!(reply.payload["text"]
        .as_str()
        .unwrap()
        .starts_with("Tool said"));

    // The history reads back as the message, the call, its result and the reply.
    let page = f.reactor.read(&id, None).unwrap();
    assert_eq!((page.start, page.total), (0, 4));
    let kinds: Vec<Value> = page
        .entries
        .iter()
        .map(|e| serde_json::to_value(&e.content).unwrap()["kind"].clone())
        .collect();
    assert_eq!(
        kinds,
        [
            json!("user"),
            json!("assistant"),
            json!("tool"),
            json!("assistant")
        ]
    );
    let earlier = f.reactor.read(&id, Some(2)).unwrap();
    assert_eq!((earlier.start, earlier.entries.len()), (0, 2));
}

#[test]
fn guidance_sent_during_a_run_is_taken_within_it() {
    let f = Fixture::with(claude);
    let id = f.reactor.start(claude_spec(&f.repo, "steer")).unwrap();
    let run = working(&f, &id, "SLEEP 700 and then stop");
    f.reactor.steer(&id, &run, "go left").unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert_eq!(end.reply, "Done. Steered: go left");

    // Guidance for a Run that has ended is refused, and makes no Run of its own.
    let refused = f.reactor.steer(&id, &run, "too late").unwrap_err();
    assert_eq!(refused.code, "conflict");
    let next = f.reactor.send(&id, "Say hello.", None).unwrap();
    assert_eq!(f.reactor.wait(&id, &next).unwrap().reply, "Done.");
    let ends = f.reactor.events(0, &Labels::new(), Duration::ZERO).unwrap();
    assert_eq!(ends.iter().filter(|e| e.kind == "run_ended").count(), 2);
}

#[test]
fn a_run_is_cancelled_in_progress_or_before_it_starts_and_the_session_goes_on() {
    let f = Fixture::with(claude);
    let id = f.reactor.start(claude_spec(&f.repo, "cancel")).unwrap();
    let held = working(&f, &id, "HOLD on to this.");
    let queued = f.reactor.send(&id, "Say hello.", None).unwrap();

    f.reactor.cancel(&id, &queued).unwrap();
    let never = f.reactor.wait(&id, &queued).unwrap();
    assert_eq!(never.status, "cancelled");
    assert_eq!(never.steps, 0);

    let asked = Instant::now();
    f.reactor.cancel(&id, &held).unwrap();
    let end = f.reactor.wait(&id, &held).unwrap();
    assert_eq!(end.status, "cancelled", "{}", end.reason);
    assert!(
        asked.elapsed() < Duration::from_secs(5),
        "{:?}",
        asked.elapsed()
    );
    assert_eq!(f.reactor.status(&id).unwrap().state, State::Idle);

    // The same Claude Code process takes the next message.
    let next = f.reactor.send(&id, "Say hello.", None).unwrap();
    assert_eq!(f.reactor.wait(&id, &next).unwrap().reply, "Done.");
    assert_eq!(starts(&f).len(), 1);
}

#[test]
fn a_stopped_session_resumes_with_its_memory_and_is_not_charged_twice() {
    let f = Fixture::with(claude);
    let id = f.reactor.start(claude_spec(&f.repo, "resume")).unwrap();
    let session = f.reactor.status(&id).unwrap().agent_session.unwrap();
    let run = f.reactor.send(&id, "Remember APPLE.", None).unwrap();
    f.reactor.wait(&id, &run).unwrap();
    f.reactor.stop(&id).unwrap();
    assert_eq!(f.reactor.status(&id).unwrap().state, State::Stopped);
    assert!(
        !alive(starts(&f)[0]["pid"].as_u64().unwrap()),
        "Claude Code ended with its seat"
    );

    let run = f.reactor.send(&id, "REPEAT it.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert_eq!(end.reply, "Remembered: Remember APPLE.");
    let starts = starts(&f);
    assert_eq!(starts.len(), 2);
    assert_eq!(after(&args(&starts[1]), "--resume"), Some(session.as_str()));
    assert_eq!(
        f.reactor.status(&id).unwrap().agent_session.unwrap(),
        session
    );

    // The resumed process reports totals that start from a past of its own making; only what
    // each turn used is charged.
    let rows = f.reactor.usage(&Labels::new()).unwrap();
    assert_eq!(
        (rows.len(), rows[0].input_tokens, rows[0].output_tokens),
        (1, 22, 6)
    );
    assert_eq!(f.reactor.read(&id, None).unwrap().total, 4);
}

/// The seat is killed during a Run, which is lost. Claude Code, which was the seat's child,
/// is still running; the seat that next opens the session ends it before starting its own.
#[test]
fn a_seat_killed_during_a_run_loses_it_and_leaves_no_claude_code_behind() {
    let f = Fixture::with(claude);
    let id = f.reactor.start(claude_spec(&f.repo, "killed")).unwrap();
    let run = working(&f, &id, "HOLD on to this.");
    let seat = f.reactor.status(&id).unwrap().pid.unwrap();
    let orphan = starts(&f)[0]["pid"].as_u64().unwrap();
    unsafe { libc::kill(seat as i32, libc::SIGKILL) };
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "lost");
    assert_eq!(f.reactor.status(&id).unwrap().state, State::Lost);
    assert!(alive(orphan), "Claude Code outlived its seat");

    let run = f.reactor.send(&id, "REPEAT it.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert_eq!(end.reply, "Remembered: HOLD on to this.");
    let gone = Instant::now() + LIMIT;
    while alive(orphan) {
        assert!(Instant::now() < gone, "the old Claude Code still runs");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_turn_claude_code_fails_ends_the_run_failed_and_the_session_goes_on() {
    let f = Fixture::with(claude);
    let id = f.reactor.start(claude_spec(&f.repo, "fail")).unwrap();
    let run = f.reactor.send(&id, "FAIL now.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(
        (end.status.as_str(), end.reason.as_str()),
        ("failed", "It failed.")
    );

    // Claude Code exiting in the middle of a turn fails the Run with what it last said.
    let run = f.reactor.send(&id, "DIE now.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "failed");
    assert!(end.reason.contains("exited"), "{}", end.reason);
    assert!(end.reason.contains("told to die"), "{}", end.reason);
    assert_eq!(end.reply, "Dying.");

    // The next message starts Claude Code again, on the same session.
    let run = f.reactor.send(&id, "REPEAT it.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.reply, "Remembered: FAIL now.");
    assert_eq!(starts(&f).len(), 2);
}

#[test]
fn the_plans_rate_limit_ends_the_run_and_is_an_event() {
    let f = Fixture::with(claude);
    let id = f.reactor.start(claude_spec(&f.repo, "limit")).unwrap();
    let run = f.reactor.send(&id, "LIMIT reached.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "rate_limited");
    assert_eq!(end.reason, "You've hit your limit.");
    let limit = f.event(0, "plan_limit", |e| e.session.as_deref() == Some(&id));
    assert_eq!(
        limit.payload,
        json!({"status": "rejected", "window": "five_hour", "resets_at": 1798552800u64})
    );
    assert_eq!(limit.labels, labels(&[("seat", "claude")]));
}

#[test]
fn a_side_question_is_answered_by_a_copy_and_charged() {
    let f = Fixture::with(claude);
    let id = f.reactor.start(claude_spec(&f.repo, "ask")).unwrap();
    // Before any message there is no session to copy.
    let answer = f.reactor.ask(&id, "Anything yet?").unwrap();
    assert_eq!(
        answer,
        "Asked: Anything yet? (after 0 messages, forked: false)"
    );

    let run = f.reactor.send(&id, "Say hello.", None).unwrap();
    f.reactor.wait(&id, &run).unwrap();
    let answer = f.reactor.ask(&id, "What now?").unwrap();
    assert_eq!(answer, "Asked: What now? (after 1 messages, forked: true)");

    // The question never entered the session, and each one was charged beside the Run.
    assert_eq!(f.reactor.read(&id, None).unwrap().total, 2);
    let rows = f.reactor.usage(&Labels::new()).unwrap();
    assert_eq!((rows.len(), rows[0].model.as_str()), (1, FAKE_MODEL));
    assert_eq!(rows[0].input_tokens, 33);
    let side = starts(&f);
    let side = args(side.last().unwrap());
    assert_eq!(after(&side, "--tools"), Some(""));
    assert!(side.contains(&"--no-session-persistence"));
}

/// A seat can die between Claude Code saving a new session and the seat learning of it. The
/// next start then asks to make a session that exists, which Claude Code refuses; the seat
/// resumes it instead.
#[test]
fn a_session_claude_code_already_saved_is_resumed_instead_of_made() {
    let f = Fixture::with(claude);
    std::fs::create_dir_all(home(&f)).unwrap();
    std::fs::write(home(&f).join("refuse-first"), "").unwrap();
    let id = f.reactor.start(claude_spec(&f.repo, "saved")).unwrap();
    let run = f.reactor.send(&id, "Say hello.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    let starts = starts(&f);
    assert_eq!(starts.len(), 2);
    assert!(args(&starts[0]).contains(&"--session-id"));
    assert!(args(&starts[1]).contains(&"--resume"));
}

#[test]
fn an_adopted_claude_code_session_goes_on_with_its_memory() {
    let f = Fixture::with(claude);
    let first = f.reactor.start(claude_spec(&f.repo, "elsewhere")).unwrap();
    let run = f.reactor.send(&first, "Remember this.", None).unwrap();
    f.reactor.wait(&first, &run).unwrap();
    f.reactor.stop(&first).unwrap();
    let info = f.reactor.status(&first).unwrap();
    let agent = info.agent_session.unwrap();

    let mut config = config(f.root.path(), &f.provider.url);
    claude(&mut config);
    config.dir = f.root.path().join("second");
    let second = Reactor::open(config).unwrap();
    let mut spec = claude_spec(&f.repo, "unused");
    spec.workspace = Workspace::Existing(info.workspace);
    let refused = second.adopt(spec.clone(), "../elsewhere").unwrap_err();
    assert_eq!(refused.code, "invalid_argument", "{refused}");
    let id = second.adopt(spec, &agent).unwrap();
    assert_eq!(second.status(&id).unwrap().state, State::Idle);
    let run = second.send(&id, "REPEAT", None).unwrap();
    let end = second.wait(&id, &run).unwrap();
    assert_eq!(end.reply, "Remembered: Remember this.", "{}", end.reason);
    let saved = second.saved(&id).unwrap().unwrap();
    assert_eq!(
        (saved.session_id, saved.last_status),
        (agent, "completed".into())
    );
    second.stop(&id).unwrap();
}

#[test]
fn a_session_whose_claude_code_is_not_installed_does_not_start() {
    let f = Fixture::with(|config| {
        claude(config);
        config.claude.program = "/nonexistent/claude".into();
    });
    let error = f
        .reactor
        .start(claude_spec(&f.repo, "missing"))
        .unwrap_err();
    assert_eq!(error.code, "unavailable");
    assert!(error.message.contains("not installed"), "{error}");
    assert_eq!(
        f.reactor.list(&Labels::new()).unwrap()[0].state,
        State::Retired
    );
}
