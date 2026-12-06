mod common;

use common::*;
use reactor::{HostToolOutcome, Reactor};
use serde_json::json;
use std::io::{BufRead, BufReader};
use std::sync::{Arc, Mutex};

fn answer(data: serde_json::Value) -> HostToolOutcome {
    HostToolOutcome {
        ok: true,
        message: String::new(),
        data,
    }
}

#[test]
fn a_host_tool_call_reaches_the_handler_with_the_sessions_labels() {
    let f = Fixture::new();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    f.reactor
        .on_tool(move |call| {
            seen.lock().unwrap().push(call.clone());
            answer(json!({"answer": 42}))
        })
        .unwrap();
    let mut spec = spec(&f.repo, "lookup", &[("seat", "librarian")]);
    spec.host_tools = vec![lookup_tool()];
    let id = f.reactor.start(spec).unwrap();
    let run = f.reactor.send(&id, "CALL lookup please", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert!(end.reply.contains(r#""answer":42"#), "{}", end.reply);
    assert_eq!(end.tool_calls, 1);

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].session, id);
    assert_eq!(calls[0].name, "lookup");
    assert_eq!(calls[0].arguments, json!({"q": "the answer"}));
    assert_eq!(calls[0].labels, labels(&[("seat", "librarian")]));
    assert!(!calls[0].retry);
    let call = f.event(0, "host_tool_call", |e| e.session.as_deref() == Some(&id));
    assert_eq!(call.payload["name"], "lookup");
    assert_eq!(call.labels, labels(&[("seat", "librarian")]));
    let result = f.event(call.seq, "tool_result", |_| true);
    assert_eq!(result.payload["ok"], true);
}

/// The consumer is killed while its handler holds a call. The seat keeps the call and hands it
/// to the next reactor to open the folder, which answers it and lets the Run finish.
#[test]
fn a_host_tool_call_survives_a_consumer_restart() {
    const NAME: &str = "a_host_tool_call_survives_a_consumer_restart";
    if let Some((root, url)) = as_consumer() {
        let reactor = Reactor::open(config(&root, &url)).unwrap();
        reactor
            .on_tool(|call| {
                tell(&format!("CALLED {}", call.call_id));
                loop {
                    std::thread::park();
                }
            })
            .unwrap();
        let mut spec = spec(&root.join("repo"), "survivor", &[]);
        spec.host_tools = vec![lookup_tool()];
        let id = reactor.start(spec).unwrap();
        let run = reactor.send(&id, "CALL lookup please", None).unwrap();
        tell(&format!("RUN {id} {run}"));
        loop {
            std::thread::park();
        }
    }
    let root = root();
    let provider = Provider::start();
    repo(root.path());
    let mut child = consumer(NAME, root.path(), &provider.url);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let said = said(&mut lines, &["RUN ", "CALLED "]);
    let (started, first_call) = (&said[0], &said[1]);
    kill(&mut child);

    let reactor = Reactor::open(config(root.path(), &provider.url)).unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    reactor
        .on_tool(move |call| {
            seen.lock()
                .unwrap()
                .push((call.call_id.clone(), call.retry));
            answer(json!({"answer": "after the restart"}))
        })
        .unwrap();
    let end = reactor.wait(&started[0], &started[1]).unwrap();
    kill_seats(&reactor);
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert!(end.reply.contains("after the restart"), "{}", end.reply);
    assert_eq!(*calls.lock().unwrap(), [(first_call[0].clone(), true)]);
}

/// re:agent saves host-tool declarations and restores them on resume, but not the handler; the
/// seat sets it again on every opening.
#[test]
fn a_resumed_session_keeps_its_host_tools() {
    let f = Fixture::new();
    f.reactor
        .on_tool(|_| answer(json!({"answer": "from a new opening"})))
        .unwrap();
    let mut spec = spec(&f.repo, "resumed", &[]);
    spec.host_tools = vec![lookup_tool()];
    let id = f.reactor.start(spec).unwrap();
    let first = f.reactor.status(&id).unwrap().pid;
    f.reactor.stop(&id).unwrap();

    let run = f.reactor.send(&id, "CALL lookup please", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_ne!(f.reactor.status(&id).unwrap().pid, first);
    assert_eq!(end.status, "completed", "{}", end.reason);
    assert!(end.reply.contains("from a new opening"), "{}", end.reply);
}
