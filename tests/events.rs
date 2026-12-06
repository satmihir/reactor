mod common;

use common::*;
use reactor::{Event, Labels, Reactor, State};
use std::io::{BufRead, BufReader};
use std::process::Command;
use std::time::{Duration, Instant};

fn all(reactor: &Reactor, labels: &Labels) -> Vec<Event> {
    reactor.events(0, labels, Duration::ZERO).unwrap()
}

fn kinds(events: &[Event]) -> Vec<&str> {
    events.iter().map(|e| e.kind.as_str()).collect()
}

#[test]
fn one_sessions_life_reads_in_order_with_its_labels() {
    let f = Fixture::new();
    let id = f
        .reactor
        .start(spec(&f.repo, "ordered", &[("team", "a")]))
        .unwrap();
    let run = f.reactor.send(&id, "Say hello.", None).unwrap();
    f.reactor.wait(&id, &run).unwrap();
    let events = all(&f.reactor, &Labels::new());
    assert!(events.windows(2).all(|w| w[0].seq < w[1].seq));
    assert!(events
        .iter()
        .all(|e| e.session.as_deref() == Some(id.as_str())));
    assert!(events.iter().all(|e| e.labels == labels(&[("team", "a")])));
    let kinds = kinds(&events);
    let at = |kind: &str| kinds.iter().position(|k| *k == kind).unwrap();
    assert_eq!(&kinds[..2], ["session_started", "process_started"]);
    assert!(at("run_changed") < at("reply"));
    assert!(at("reply") < at("run_ended"));
    let ended = &events[at("run_ended")];
    assert_eq!(ended.payload["run"], run.as_str());
    assert_eq!(ended.payload["status"], "completed");
    assert_eq!(ended.payload["steps"], 1);
    assert_eq!(ended.payload["usage"]["input_tokens"], 11);
    assert_eq!(events[at("reply")].payload["text"], "Done.");
}

#[test]
fn events_and_lists_filter_by_labels_across_sessions() {
    let f = Fixture::new();
    let a = f
        .reactor
        .start(spec(&f.repo, "team-a", &[("team", "a"), ("unit", "x")]))
        .unwrap();
    let b = f
        .reactor
        .start(spec(&f.repo, "team-b", &[("team", "b"), ("unit", "x")]))
        .unwrap();
    for id in [&a, &b] {
        let run = f.reactor.send(id, "Say hello.", None).unwrap();
        f.reactor.wait(id, &run).unwrap();
    }
    let team_a = all(&f.reactor, &labels(&[("team", "a")]));
    assert!(team_a
        .iter()
        .all(|e| e.session.as_deref() == Some(a.as_str())));
    assert!(kinds(&team_a).contains(&"run_ended"));
    let both = all(&f.reactor, &labels(&[("unit", "x")]));
    assert!(both
        .iter()
        .any(|e| e.session.as_deref() == Some(b.as_str())));
    assert!(all(&f.reactor, &labels(&[("team", "a"), ("unit", "y")])).is_empty());

    let listed: Vec<String> = f
        .reactor
        .list(&labels(&[("team", "b")]))
        .unwrap()
        .into_iter()
        .map(|s| s.id)
        .collect();
    assert_eq!(listed, [b.clone()]);
    assert_eq!(f.reactor.list(&labels(&[("unit", "x")])).unwrap().len(), 2);
}

/// A consumer starts a session, finishes one Run, sends another and is killed. The next
/// consumer finds the session by its labels, still served by the same process, learns how the
/// second Run ended, and the stream carries on with no event repeated.
#[test]
fn a_restarted_consumer_finds_its_sessions_and_keeps_following_them() {
    const NAME: &str = "a_restarted_consumer_finds_its_sessions_and_keeps_following_them";
    if let Some((root, url)) = as_consumer() {
        let reactor = Reactor::open(config(&root, &url)).unwrap();
        let id = reactor
            .start(spec(&root.join("repo"), "kept", &[("team", "a")]))
            .unwrap();
        let first = reactor.send(&id, "Say hello.", None).unwrap();
        reactor.wait(&id, &first).unwrap();
        let second = reactor.send(&id, "Say it again.", None).unwrap();
        let pid = reactor.status(&id).unwrap().pid.unwrap();
        tell(&format!("SENT {id} {second} {pid}"));
        loop {
            std::thread::park();
        }
    }
    let root = root();
    let provider = Provider::start();
    repo(root.path());
    let mut child = consumer(NAME, root.path(), &provider.url);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let sent = said(&mut lines, &["SENT "]).remove(0);
    kill(&mut child);

    let reactor = Reactor::open(config(root.path(), &provider.url)).unwrap();
    let (id, second) = (&sent[0], &sent[1]);
    let found = reactor.list(&labels(&[("team", "a")])).unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(&found[0].id, id);
    assert_eq!(
        found[0].pid.unwrap().to_string(),
        sent[2],
        "reattached, not restarted"
    );
    let end = reactor.wait(id, second).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);

    let third = reactor.send(id, "Once more.", None).unwrap();
    assert_eq!(reactor.wait(id, &third).unwrap().reply, "Done.");
    let events = all(&reactor, &Labels::new());
    kill_seats(&reactor);
    assert!(events.windows(2).all(|w| w[0].seq < w[1].seq));
    let ended: Vec<&str> = events
        .iter()
        .filter(|e| e.kind == "run_ended")
        .map(|e| e.payload["run"].as_str().unwrap())
        .collect();
    assert_eq!(ended.len(), 3, "each Run ends once: {ended:?}");
    assert_eq!(&ended[1..], [second.as_str(), third.as_str()]);
    let replies = events.iter().filter(|e| e.kind == "reply").count();
    assert_eq!(replies, 3, "no history Entry is reported twice");
    assert_eq!(
        kinds(&events)
            .iter()
            .filter(|k| **k == "process_started")
            .count(),
        1
    );
}

/// Unwatched_death runs test `name` as a consumer that starts a session, sends a Run the model
/// holds open, and is killed; then it kills the seat too, so the seat dies with no reactor
/// watching. It returns the root, the provider, and the session, Run and seat pid the consumer
/// reported. Run as the consumer, it never returns.
fn unwatched_death(name: &str) -> (tempfile::TempDir, Provider, Vec<String>) {
    if let Some((root, url)) = as_consumer() {
        let reactor = Reactor::open(config(&root, &url)).unwrap();
        let id = reactor
            .start(spec(&root.join("repo"), "doomed", &[]))
            .unwrap();
        let run = reactor.send(&id, "HOLD on to this.", None).unwrap();
        let pid = reactor.status(&id).unwrap().pid.unwrap();
        tell(&format!("SENT {id} {run} {pid}"));
        loop {
            std::thread::park();
        }
    }
    let root = root();
    let provider = Provider::start();
    repo(root.path());
    let mut child = consumer(name, root.path(), &provider.url);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let sent = said(&mut lines, &["SENT "]).remove(0);
    provider.wait_held(1);
    kill(&mut child);
    let seat: i32 = sent[2].parse().unwrap();
    unsafe { libc::kill(seat, libc::SIGKILL) };
    (root, provider, sent)
}

/// A consumer is killed during a Run and the seat dies too before any consumer returns. The
/// next consumer finds the session Lost, with the Run ended as lost and nothing retried.
#[test]
fn a_session_whose_process_died_unwatched_is_found_lost() {
    let (root, provider, sent) =
        unwatched_death("a_session_whose_process_died_unwatched_is_found_lost");
    let reactor = Reactor::open(config(root.path(), &provider.url)).unwrap();
    let (id, run) = (&sent[0], &sent[1]);
    event(&reactor, 0, "session_lost", |e| {
        e.payload["run"] == run.as_str()
    });
    assert_eq!(reactor.status(id).unwrap().state, State::Lost);
    let end = reactor.wait(id, run).unwrap();
    assert_eq!(end.status, "lost");
    assert_eq!(provider.requests(), 1, "the lost Run was not retried");

    let next = reactor.send(id, "Carry on.", None).unwrap();
    assert_eq!(reactor.wait(id, &next).unwrap().status, "completed");
    kill_seats(&reactor);
}

/// The dead seat's pid now belongs to an unrelated process. reactor must not take that process
/// for the seat: it settles the session as Lost while opening, without waiting on the process
/// or signalling it.
#[test]
fn a_dead_seats_pid_taken_by_another_process_is_left_alone() {
    let (root, provider, sent) =
        unwatched_death("a_dead_seats_pid_taken_by_another_process_is_left_alone");
    let seat: i32 = sent[2].parse().unwrap();
    let end = Instant::now() + LIMIT;
    while unsafe { libc::kill(seat, 0) } == 0 {
        assert!(Instant::now() < end, "the seat never went away");
        std::thread::yield_now();
    }
    let mut stranger = Command::new("sleep").arg("300").spawn().unwrap();
    let db = rusqlite::Connection::open(root.path().join("reactor/reactor.db")).unwrap();
    db.execute(
        "UPDATE sessions SET pid = ? WHERE id = ?",
        rusqlite::params![stranger.id(), sent[0]],
    )
    .unwrap();
    drop(db);

    let opened = Instant::now();
    let reactor = Reactor::open(config(root.path(), &provider.url)).unwrap();
    let took = opened.elapsed();
    let status = reactor.status(&sent[0]).unwrap();
    reactor.stop(&sent[0]).unwrap();
    let untouched = stranger.try_wait().unwrap().is_none();
    stranger.kill().unwrap();
    stranger.wait().unwrap();
    assert!(took < Duration::from_secs(10), "opening took {took:?}");
    assert_eq!((status.state, status.pid), (State::Lost, None));
    assert_eq!(reactor.wait(&sent[0], &sent[1]).unwrap().status, "lost");
    assert!(
        untouched,
        "reactor signalled a process that is not its seat"
    );
}
