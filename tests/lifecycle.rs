mod common;

use common::*;
use reactor::{EntryView, HostToolOutcome, Labels, State};
use reagent::session_api::EntryContent;
use serde_json::json;
use std::process::Command;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

fn said_by_user(entries: &[EntryView]) -> Vec<String> {
    entries
        .iter()
        .filter_map(|e| match &e.content {
            EntryContent::User { text, .. } => Some(String::from_utf8_lossy(&text.bytes).into()),
            _ => None,
        })
        .collect()
}

fn branches(repo: &std::path::Path) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["branch", "--list"])
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn stop_cancels_the_live_run_and_the_next_send_resumes_the_session() {
    let f = Fixture::new();
    let id = f.reactor.start(spec(&f.repo, "stoppable", &[])).unwrap();
    let first = f.reactor.status(&id).unwrap().pid.unwrap();
    let held = f.reactor.send(&id, "HOLD on to this.", None).unwrap();
    f.provider.wait_held(1);
    assert_eq!(f.reactor.status(&id).unwrap().state, State::Working);

    f.reactor.stop(&id).unwrap();
    assert_eq!(f.reactor.wait(&id, &held).unwrap().status, "cancelled");
    let stopped = f.reactor.status(&id).unwrap();
    assert_eq!((stopped.state, stopped.pid), (State::Stopped, None));

    let next = f.reactor.send(&id, "Carry on.", None).unwrap();
    assert_eq!(f.reactor.wait(&id, &next).unwrap().reply, "Done.");
    let resumed = f.reactor.status(&id).unwrap();
    assert_eq!(resumed.state, State::Idle);
    assert_ne!(
        resumed.pid.unwrap(),
        first,
        "a new process resumed the same Session"
    );
    let history = f.reactor.read(&id, None).unwrap();
    let said = said_by_user(&history.entries);
    assert!(said.iter().any(|t| t.starts_with("HOLD")), "{said:?}");
    assert!(said.iter().any(|t| t.starts_with("Carry on")), "{said:?}");
}

#[test]
fn cancel_ends_one_run_and_leaves_the_session_working() {
    let f = Fixture::new();
    let id = f.reactor.start(spec(&f.repo, "cancellable", &[])).unwrap();
    let held = f.reactor.send(&id, "HOLD on to this.", None).unwrap();
    f.provider.wait_held(1);
    f.reactor.cancel(&id, &held).unwrap();
    assert_eq!(f.reactor.wait(&id, &held).unwrap().status, "cancelled");
    assert_eq!(f.reactor.status(&id).unwrap().state, State::Idle);
    let next = f.reactor.send(&id, "Carry on.", None).unwrap();
    assert_eq!(f.reactor.wait(&id, &next).unwrap().status, "completed");
}

#[test]
fn retire_ends_a_session_for_good_and_removes_its_worktree_only_when_asked() {
    let f = Fixture::new();
    let kept = f.reactor.start(spec(&f.repo, "kept", &[])).unwrap();
    let removed = f.reactor.start(spec(&f.repo, "removed", &[])).unwrap();
    let run = f.reactor.send(&removed, "Say hello.", None).unwrap();
    f.reactor.wait(&removed, &run).unwrap();
    let kept_path = f.reactor.status(&kept).unwrap().workspace;
    let removed_path = f.reactor.status(&removed).unwrap().workspace;

    f.reactor.retire(&kept, false).unwrap();
    f.reactor.retire(&removed, true).unwrap();
    assert!(kept_path.exists());
    assert!(!removed_path.exists());
    assert!(branches(&f.repo).contains("removed"), "the branch is kept");
    for id in [&kept, &removed] {
        let status = f.reactor.status(id).unwrap();
        assert_eq!((status.state, status.pid), (State::Retired, None));
        assert_eq!(
            f.reactor.send(id, "Hello?", None).unwrap_err().code,
            "retired"
        );
    }
    f.event(0, "session_retired", |e| {
        e.session.as_deref() == Some(removed.as_str()) && e.payload["worktree_removed"] == true
    });
}

#[test]
fn an_idle_seat_exits_and_starts_again_on_the_next_call() {
    let f = Fixture::with(|config| config.idle_exit = Duration::from_secs(1));
    let id = f.reactor.start(spec(&f.repo, "sleepy", &[])).unwrap();
    let run = f.reactor.send(&id, "Say hello.", None).unwrap();
    f.reactor.wait(&id, &run).unwrap();
    let exited = f.event(0, "process_exited", |_| true);
    assert_eq!(exited.payload["reason"], "idle");
    let idle = f.reactor.status(&id).unwrap();
    assert_eq!((idle.state, idle.pid), (State::Idle, None));

    let next = f.reactor.send(&id, "Say it again.", None).unwrap();
    assert_eq!(f.reactor.wait(&id, &next).unwrap().status, "completed");
    f.event(exited.seq, "process_started", |_| true);
}

#[test]
fn a_seat_that_dies_during_a_run_leaves_the_session_lost_and_nothing_retried() {
    let f = Fixture::new();
    let id = f.reactor.start(spec(&f.repo, "fragile", &[])).unwrap();
    let held = f.reactor.send(&id, "HOLD on to this.", None).unwrap();
    f.provider.wait_held(1);
    let pid = f.reactor.status(&id).unwrap().pid.unwrap();
    unsafe { libc::kill(pid as i32, libc::SIGKILL) };

    let end = f.reactor.wait(&id, &held).unwrap();
    assert_eq!(end.status, "lost");
    assert!(end.reason.contains("unknown"), "{}", end.reason);
    f.event(0, "session_lost", |e| e.payload["run"] == held.as_str());
    let lost = f.reactor.status(&id).unwrap();
    assert_eq!((lost.state, lost.pid), (State::Lost, None));
    assert_eq!(f.provider.requests(), 1);

    let next = f.reactor.send(&id, "Carry on.", None).unwrap();
    assert_eq!(f.reactor.wait(&id, &next).unwrap().status, "completed");
    assert_eq!(f.reactor.status(&id).unwrap().state, State::Idle);
}

/// The host tool holds the Run at a known point while the test steers it; the guidance is
/// applied before the Run's next model request and kept in its history.
#[test]
fn steering_reaches_the_run_in_progress() {
    let f = Fixture::new();
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let gate = release.clone();
    f.reactor
        .on_tool(move |_| {
            let (released, changed) = &*gate;
            let _held = changed
                .wait_while(released.lock().unwrap(), |r| !*r)
                .unwrap();
            HostToolOutcome {
                ok: true,
                message: String::new(),
                data: json!("looked up"),
            }
        })
        .unwrap();
    let mut spec = spec(&f.repo, "steered", &[]);
    spec.host_tools = vec![lookup_tool()];
    let id = f.reactor.start(spec).unwrap();
    let run = f.reactor.send(&id, "CALL lookup please", None).unwrap();
    f.event(0, "host_tool_call", |_| true);
    f.reactor.steer(&id, &run, "Also check the docs.").unwrap();
    *release.0.lock().unwrap() = true;
    release.1.notify_all();

    assert_eq!(f.reactor.wait(&id, &run).unwrap().status, "completed");
    let said = said_by_user(&f.reactor.read(&id, None).unwrap().entries);
    assert!(said.iter().any(|t| t == "Also check the docs."), "{said:?}");
}

/// re:agent keeps at most 256 command receipts per opening. Past 224 reactor reopens the
/// session at an idle moment, so a long-lived session never runs into the limit.
#[test]
fn a_session_reopens_before_the_command_limit_without_the_consumer_noticing() {
    let f = Fixture::new();
    let id = f.reactor.start(spec(&f.repo, "chatty", &[])).unwrap();
    let first = f.reactor.status(&id).unwrap().pid.unwrap();
    for n in 0..260 {
        let answer = f.reactor.ask(&id, &format!("Question {n}?"));
        assert_eq!(answer.as_deref(), Ok("Done."), "question {n}");
    }
    let events = f.reactor.events(0, &Labels::new(), Duration::ZERO).unwrap();
    let exits: Vec<_> = events
        .iter()
        .filter(|e| e.kind == "process_exited")
        .collect();
    assert_eq!(exits.len(), 1);
    assert_eq!(exits[0].payload["reason"], "reopen");
    let now = f.reactor.status(&id).unwrap();
    assert_eq!(now.state, State::Idle);
    assert_ne!(now.pid.unwrap(), first);
}
