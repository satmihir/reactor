mod common;

use common::*;
use reactor::Labels;
use std::process::Command;

#[test]
fn a_started_session_answers_one_message_in_its_own_worktree() {
    let f = Fixture::new();
    let id = f
        .reactor
        .start(spec(&f.repo, "fix-auth", &[("team", "a")]))
        .unwrap();
    let status = f.reactor.status(&id).unwrap();
    assert_eq!(status.state, reactor::State::Idle);
    assert!(status.pid.is_some());
    let branch = Command::new("git")
        .arg("-C")
        .arg(&status.workspace)
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&branch.stdout).trim(), "fix-auth");

    let run = f.reactor.send(&id, "Say hello.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert_eq!(end.reply, "Done.");
    assert_eq!((end.steps, end.tool_calls), (1, 0));
    assert_eq!((end.usage.input_tokens, end.usage.output_tokens), (11, 3));
    assert_eq!(end.cost, None, "no price was set");
}

#[test]
fn a_start_that_fails_leaves_no_worktree_behind() {
    let f = Fixture::new();
    let mut bad = spec(&f.repo, "doomed", &[]);
    // re:agent refuses instructions over 32 KiB when the seat opens the Session.
    bad.instructions = Some("x".repeat(40 << 10));
    let error = f.reactor.start(bad).unwrap_err();
    assert_eq!(error.code, "unavailable", "{error}");
    let worktrees = Command::new("git")
        .arg("-C")
        .arg(&f.repo)
        .args(["worktree", "list"])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&worktrees.stdout).lines().count(),
        1
    );
    let sessions = f.reactor.list(&reactor::Labels::new()).unwrap();
    assert_eq!(sessions[0].state, reactor::State::Retired);
}

/// re:agent's catalog decides which models and efforts exist; anything else is refused before
/// a worktree or a session is made.
#[test]
fn a_start_with_an_unknown_model_or_effort_is_refused() {
    let f = Fixture::new();
    for (model, effort, named) in [
        ("gpt-6.1-soul", None, "gpt-6.1-soul"),
        ("", None, "no model"),
        (MODEL, Some("extreme"), "extreme"),
        // `none` is an effort of some models, though not of this one.
        (MODEL, Some("none"), "none"),
    ] {
        let mut spec = spec(&f.repo, "refused", &[]);
        spec.model = model.into();
        spec.effort = effort.map(Into::into);
        let refused = f.reactor.start(spec).unwrap_err();
        assert_eq!(refused.code, "invalid_argument");
        assert!(refused.message.contains(named), "{}", refused.message);
    }
    assert!(f.reactor.list(&Labels::new()).unwrap().is_empty());

    // The branch was never made, so it is free for a spec that is right.
    let mut spec = spec(&f.repo, "refused", &[]);
    spec.effort = Some("low".into());
    f.reactor.start(spec).unwrap();
}
