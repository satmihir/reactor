mod common;

use common::*;
use reactor::{Labels, Reactor, State, Viewer};
use std::io::{BufRead, BufReader};
use std::time::Duration;

/// One process holds the reactor open with a Run going, and another reads its sessions, usage,
/// events and history. The viewer keeps working when that reactor dies and another opens.
#[test]
fn a_viewer_reads_beside_the_process_that_has_the_reactor_open() {
    const NAME: &str = "a_viewer_reads_beside_the_process_that_has_the_reactor_open";
    if let Some((root, url)) = as_consumer() {
        let reactor = Reactor::open(config(&root, &url)).unwrap();
        let id = reactor
            .start(spec(&root.join("repo"), "viewed", &[("team", "a")]))
            .unwrap();
        let first = reactor.send(&id, "Say hello.", None).unwrap();
        reactor.wait(&id, &first).unwrap();
        let held = reactor.send(&id, "HOLD on to this.", None).unwrap();
        tell(&format!("SENT {id} {first} {held}"));
        loop {
            std::thread::park();
        }
    }
    let root = root();
    let provider = Provider::start();
    repo(root.path());
    let config = config(root.path(), &provider.url);
    let early = Viewer::open(config.clone()).err().unwrap();
    assert_eq!(early.code, "not_found");
    assert!(!config.dir.exists(), "a viewer makes nothing");

    let mut child = consumer(NAME, root.path(), &provider.url);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let sent = said(&mut lines, &["SENT "]).remove(0);
    provider.wait_held(1);
    let (id, first, held) = (&sent[0], &sent[1], &sent[2]);
    assert_eq!(Reactor::open(config.clone()).err().unwrap().code, "busy");

    let viewer = Viewer::open(config.clone()).unwrap();
    let team = labels(&[("team", "a")]);
    let listed = viewer.list(&team).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!((&listed[0].id, listed[0].state), (id, State::Working));
    assert!(viewer.list(&labels(&[("team", "b")])).unwrap().is_empty());
    assert_eq!(viewer.status(id).unwrap().labels, team);
    assert_eq!(viewer.status("nobody").unwrap_err().code, "not_found");
    let usage = viewer.usage(&team).unwrap();
    assert_eq!((usage[0].input_tokens, usage[0].output_tokens), (11, 3));
    assert!(!viewer.read(id, None).unwrap().entries.is_empty());
    let events = viewer.events(0, &team, Duration::ZERO).unwrap();
    let ended = events.iter().find(|e| e.kind == "run_ended").unwrap();
    assert_eq!(ended.payload["run"], first.as_str());

    kill(&mut child);
    assert_eq!(viewer.status(id).unwrap().state, State::Working);
    let mut cursor = events.last().unwrap().seq;
    let reactor = Reactor::open(config).unwrap();
    reactor.cancel(id, held).unwrap();
    // The viewer waits for what the new reactor records.
    'ended: loop {
        let events = viewer.events(cursor, &team, LIMIT).unwrap();
        assert!(!events.is_empty(), "the viewer never saw the Run end");
        for event in events {
            cursor = event.seq;
            if event.kind == "run_ended" && event.payload["run"] == held.as_str() {
                break 'ended;
            }
        }
    }
    assert_eq!(viewer.status(id).unwrap().state, State::Idle);
    kill_seats(&reactor);
}

/// With no reactor open a viewer still reads what the last one recorded, and opening it does
/// not keep the next reactor out.
#[test]
fn a_viewer_opens_when_no_reactor_is() {
    let root = root();
    let config = config(root.path(), "http://127.0.0.1:9/v1");
    let reactor = Reactor::open(config.clone()).unwrap();
    reactor.set_budget(Some(1.0)).unwrap();
    reactor.set_budget(Some(0.0)).unwrap();
    let recorded = reactor.events(0, &Labels::new(), Duration::ZERO).unwrap();
    drop(reactor);
    let viewer = Viewer::open(config.clone()).unwrap();
    let viewed = viewer.events(0, &Labels::new(), Duration::ZERO).unwrap();
    assert!(!viewed.is_empty());
    assert_eq!(viewed.len(), recorded.len());
    assert!(viewer.list(&Labels::new()).unwrap().is_empty());
    Reactor::open(config).unwrap();
}
