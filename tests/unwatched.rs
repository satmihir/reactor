mod common;

use common::*;
use reactor::{Config, Labels, Reactor, State, Viewer};
use std::io::{BufRead, BufReader};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::{Duration, Instant};

fn short(root: &Path, url: &str, idle_exit: Duration) -> Config {
    let mut config = config(root, url);
    config.unwatched_limit = Duration::from_millis(500);
    config.idle_exit = idle_exit;
    config
}

/// Abandoned runs test `name` as a consumer that starts a session, sends a Run the model holds
/// open and another behind it, and is killed. It returns once the seat has cancelled both, with
/// the session, the two Runs and the seat's pid. Run as the consumer, it never returns.
fn abandoned(name: &str, idle_exit: Duration) -> (tempfile::TempDir, Provider, Vec<String>) {
    if let Some((root, url)) = as_consumer() {
        let reactor = Reactor::open(short(&root, &url, idle_exit)).unwrap();
        let id = reactor
            .start(spec(&root.join("repo"), "abandoned", &[]))
            .unwrap();
        let held = reactor.send(&id, "HOLD on to this.", None).unwrap();
        let queued = reactor.send(&id, "Say hello.", None).unwrap();
        let pid = reactor.status(&id).unwrap().pid.unwrap();
        tell(&format!("SENT {id} {held} {queued} {pid}"));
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

    // No reactor is open, so only a viewer can see the seat act.
    let viewer = Viewer::open(config(root.path(), &provider.url)).unwrap();
    let end = Instant::now() + LIMIT;
    let mut cursor = 0;
    let cancelled = 'found: loop {
        let left = end.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "the seat never cancelled its Runs");
        for event in viewer.events(cursor, &Labels::new(), left).unwrap() {
            cursor = event.seq;
            if event.kind == "session_unwatched" {
                break 'found event;
            }
        }
    };
    assert_eq!(cancelled.session.as_ref(), Some(&sent[0]));
    assert_eq!(
        cancelled.payload["runs"],
        serde_json::json!([sent[1], sent[2]])
    );
    (root, provider, sent)
}

/// The consumer is killed during a Run and does not come back in time. The seat cancels its
/// Runs, so it spends nothing more, and stays up: the next consumer finds the same process
/// idle and carries on with it.
#[test]
fn runs_with_no_reactor_open_are_cancelled_and_the_session_carries_on() {
    let (root, provider, sent) = abandoned(
        "runs_with_no_reactor_open_are_cancelled_and_the_session_carries_on",
        Duration::from_secs(600),
    );
    let reactor = Reactor::open(config(root.path(), &provider.url)).unwrap();
    let id = &sent[0];
    for run in &sent[1..3] {
        assert_eq!(reactor.wait(id, run).unwrap().status, "cancelled");
    }
    assert_eq!(provider.requests(), 1, "the queued Run never started");
    let status = reactor.status(id).unwrap();
    assert_eq!(status.state, State::Idle);
    assert_eq!(status.pid.unwrap().to_string(), sent[3]);

    let next = reactor.send(id, "Carry on.", None).unwrap();
    assert_eq!(reactor.wait(id, &next).unwrap().status, "completed");
    let after = reactor.status(id).unwrap().pid.unwrap();
    assert_eq!(after.to_string(), sent[3], "the same process carried on");
    kill_seats(&reactor);
}

/// As above, but the consumer stays away until the idle seat has exited too. Both Runs are
/// still found cancelled, not lost, and the session resumes.
#[test]
fn runs_cancelled_with_no_reactor_open_are_known_after_the_seat_exits() {
    let (root, provider, sent) = abandoned(
        "runs_cancelled_with_no_reactor_open_are_known_after_the_seat_exits",
        Duration::from_secs(2),
    );
    let seat: i32 = sent[3].parse().unwrap();
    let end = Instant::now() + LIMIT;
    while unsafe { libc::kill(seat, 0) } == 0 {
        assert!(Instant::now() < end, "the idle seat never exited");
        std::thread::sleep(Duration::from_millis(10));
    }
    let reactor = Reactor::open(config(root.path(), &provider.url)).unwrap();
    let id = &sent[0];
    for run in &sent[1..3] {
        assert_eq!(reactor.wait(id, run).unwrap().status, "cancelled");
    }
    assert_eq!(reactor.status(id).unwrap().state, State::Idle);
    let next = reactor.send(id, "Carry on.", None).unwrap();
    assert_eq!(reactor.wait(id, &next).unwrap().status, "completed");
    kill_seats(&reactor);
}

#[test]
fn a_run_longer_than_the_limit_goes_on_while_a_reactor_is_open() {
    let f = Fixture::with(|c| c.unwatched_limit = Duration::from_millis(100));
    let id = f.reactor.start(spec(&f.repo, "watched", &[])).unwrap();
    let held = f.reactor.send(&id, "HOLD on to this.", None).unwrap();
    f.provider.wait_held(1);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(f.reactor.status(&id).unwrap().state, State::Working);
    f.reactor.cancel(&id, &held).unwrap();
    f.reactor.wait(&id, &held).unwrap();
    let events = f.reactor.events(0, &Labels::new(), Duration::ZERO).unwrap();
    assert!(events.iter().all(|e| e.kind != "session_unwatched"));
}

/// A seat shares reactor's lock while it looks for a reactor and while it cancels its Runs. A
/// reactor that opens then waits for it; one that finds another reactor is refused.
#[test]
fn opening_waits_for_a_seat_at_the_lock_but_not_for_another_reactor() {
    let root = root();
    let config = config(root.path(), "http://127.0.0.1:9/v1");
    std::fs::create_dir_all(&config.dir).unwrap();
    let lock = std::fs::File::create(config.dir.join("lock")).unwrap();
    assert_eq!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) },
        0
    );
    let (tx, rx) = std::sync::mpsc::channel();
    let opening = config.clone();
    std::thread::spawn(move || tx.send(Reactor::open(opening)).unwrap());
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "it opened over a seat's lock"
    );
    drop(lock);
    let _reactor = rx.recv_timeout(LIMIT).unwrap().unwrap();
    let refused = Reactor::open(config).err().unwrap();
    assert_eq!(refused.code, "busy");
}
