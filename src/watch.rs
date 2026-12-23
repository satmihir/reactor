use crate::registry::Registry;
use crate::{error, follow, Error};
use reagent::session_api::{RunInfo, RunKind, RunRef, RunState, SessionApi};
use serde_json::json;
use std::fs::File;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// CLAIM bounds how long opening waits for seats that are looking at the lock.
const CLAIM: Duration = Duration::from_secs(10);

/// Lock is a hold on the lock file. Dropping it unlocks rather than only closing the file: a
/// process another thread is starting shares the open file until it execs, and would keep the
/// lock until then.
pub(crate) struct Lock(File);

impl Drop for Lock {
    fn drop(&mut self) {
        flock(&self.0, libc::LOCK_UN);
    }
}

fn flock(lock: &File, how: libc::c_int) -> bool {
    unsafe { libc::flock(lock.as_raw_fd(), how | libc::LOCK_NB) == 0 }
}

/// Claim takes the lock that admits one reactor to `dir`, until it is dropped. A
/// seat looking for a reactor shares the lock for a moment, which is waited out; another
/// reactor does not share it.
pub(crate) fn claim(dir: &Path) -> Result<Lock, Error> {
    let lock = File::create(dir.join("lock"))
        .map_err(|e| error("unavailable", format!("open the lock file: {e}")))?;
    let end = Instant::now() + CLAIM;
    while !flock(&lock, libc::LOCK_EX) {
        if !flock(&lock, libc::LOCK_SH) || Instant::now() >= end {
            return Err(error(
                "busy",
                format!("another reactor has {} open", dir.display()),
            ));
        }
        flock(&lock, libc::LOCK_UN);
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(Lock(lock))
}

/// Unwatched returns the shared lock when no reactor has `dir` open; none opens while it is
/// held. A folder that is gone has no reactor either.
fn unwatched(dir: &Path) -> Option<Option<Lock>> {
    match File::open(dir.join("lock")) {
        Ok(lock) => flock(&lock, libc::LOCK_SH).then(|| Some(Lock(lock))),
        Err(_) => Some(None),
    }
}

/// Runs is what the watch needs of a seat's session, whatever harness runs it: its live Runs,
/// and a way to cancel one that says how the Run stands afterwards.
pub(crate) trait Runs: Send + 'static {
    fn live(&self) -> Result<Vec<RunInfo>, String>;
    fn cancel(&self, run: &RunRef) -> Result<RunInfo, String>;
}

impl Runs for SessionApi {
    fn live(&self) -> Result<Vec<RunInfo>, String> {
        Ok(self.get_snapshot().map_err(|e| e.message)?.live_runs)
    }

    fn cancel(&self, run: &RunRef) -> Result<RunInfo, String> {
        self.cancel_run(run).map_err(|e| e.message)
    }
}

/// Start watches, from inside a seat, for a reactor to have `dir` open. Only an open reactor
/// meters and enforces the budget, so once there has been none for `limit` the seat cancels
/// its live Runs. The Session stays open and idle, for the next reactor to find.
pub(crate) fn start(api: impl Runs, dir: PathBuf, session: String, limit: Duration) {
    let pause = (limit / 4).clamp(Duration::from_millis(20), Duration::from_secs(1));
    std::thread::spawn(move || {
        let mut watched = Instant::now();
        loop {
            std::thread::sleep(pause);
            match unwatched(&dir) {
                None => watched = Instant::now(),
                // The lock is held until the Runs are cancelled and that is recorded, so a
                // reactor that comes back now finds both.
                Some(_held) if watched.elapsed() >= limit => {
                    if let Err(e) = cancel(&api, &dir, &session) {
                        eprintln!("reactor seat: cancel unwatched Runs: {e}");
                    }
                }
                Some(_) => {}
            }
        }
    });
}

/// Cancel cancels every live Run and records it as `session_unwatched`; with none left to
/// cancel it does nothing.
fn cancel(api: &impl Runs, dir: &Path, session: &str) -> Result<(), String> {
    let live = api.live()?;
    let mut cancelled = Vec::new();
    let mut never_started = Vec::new();
    // The newest go first, so that no queued Run starts when the one before it ends.
    for run in live.iter().rev() {
        if run.cancel_requested {
            continue;
        }
        let Ok(now) = api.cancel(&run.run) else {
            continue;
        };
        cancelled.push(run.run.run_id.clone());
        // A Run still queued ends as it is cancelled, and nothing but this process knows it
        // never started, so its end is recorded here.
        if run.kind == RunKind::Conversation
            && run.state == RunState::Queued
            && now.state == RunState::Terminal
            && now.steps == 0
        {
            never_started.push(run.run.clone());
        }
    }
    if cancelled.is_empty() {
        return Ok(());
    }
    cancelled.reverse();
    let db = Registry::open(&dir.join("reactor.db"))?;
    db.event(
        Some(session),
        "session_unwatched",
        json!({"runs": cancelled}),
    )?;
    for run in never_started.iter().rev() {
        let end = follow::ended(
            run,
            "cancelled",
            "no reactor was open, so this queued Run was cancelled before it started",
        );
        db.end_run(session, run, &end)?;
    }
    Ok(())
}
