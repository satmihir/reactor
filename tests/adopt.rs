//! Taking over sessions another program started.

mod common;

use common::*;
use reactor::{Labels, Permissions, Reactor, Spec, State, Workspace};

/// A session of one reactor, stopped, is what a session of any other program looks like to a
/// second one: a Session in re:agent's store that this reactor has never heard of.
#[test]
fn an_adopted_reagent_session_goes_on_with_its_history_and_is_charged_only_for_what_is_new() {
    let f = Fixture::new();
    let first = f.reactor.start(spec(&f.repo, "elsewhere", &[])).unwrap();
    let run = f.reactor.send(&first, "Say hello.", None).unwrap();
    f.reactor.wait(&first, &run).unwrap();
    let info = f.reactor.status(&first).unwrap();
    let agent = info.agent_session.unwrap();

    let mut config = config(f.root.path(), &f.provider.url);
    config.dir = f.root.path().join("second");
    let second = Reactor::open(config).unwrap();
    let mut adopted: Spec = spec(&f.repo, "unused", &[("from", "elsewhere")]);
    let refused = second.adopt(adopted.clone(), &agent).unwrap_err();
    assert_eq!(refused.code, "invalid_argument", "{refused}");
    adopted.workspace = Workspace::Existing(info.workspace.clone());
    adopted.permissions = Permissions::default();
    let refused = second.adopt(adopted.clone(), &agent).unwrap_err();
    assert_eq!(refused.code, "busy", "{refused}");
    let refused = second.adopt(adopted.clone(), "0123456789abcdef");
    assert_eq!(refused.unwrap_err().code, "not_found");

    f.reactor.stop(&first).unwrap();
    let id = second.adopt(adopted.clone(), &agent).unwrap();
    let status = second.status(&id).unwrap();
    assert_eq!((status.state, status.pid), (State::Idle, None));
    assert_eq!(status.agent_session.as_deref(), Some(agent.as_str()));
    let refused = second.adopt(adopted, &agent).unwrap_err();
    assert_eq!(refused.code, "conflict", "{refused}");

    let run = second.send(&id, "And again.", None).unwrap();
    assert_eq!(second.wait(&id, &run).unwrap().status, "completed");
    let replies = second.events(0, &Labels::new(), LIMIT).unwrap();
    let replies = replies.iter().filter(|e| e.kind == "reply").count();
    assert_eq!(replies, 1, "the past is not news");
    let usage = second.usage(&Labels::new()).unwrap();
    assert_eq!((usage[0].input_tokens, usage[0].output_tokens), (11, 3));
    let saved = second.saved(&id).unwrap().unwrap();
    assert_eq!(saved.session_id, agent);
    assert_eq!(
        (saved.usage.input_tokens, saved.usage.output_tokens),
        (22, 6)
    );
    assert!(saved.first_message.contains("Say hello."));
    second.stop(&id).unwrap();
}

#[test]
fn a_repeated_request_is_one_message() {
    let f = Fixture::new();
    let id = f.reactor.start(spec(&f.repo, "once", &[])).unwrap();
    let run = f.reactor.send_once(&id, "r1", "Say hello.", None).unwrap();
    let again = f.reactor.send_once(&id, "r1", "Say hello.", None).unwrap();
    assert_eq!(run, again);
    f.reactor.wait(&id, &run).unwrap();
    assert_eq!(f.provider.requests(), 1);
}
