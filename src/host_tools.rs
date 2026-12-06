use crate::registry::HostCall;
use crate::{error, Error, Inner, ToolCall};
use reagent::session_api::{HostToolCall, HostToolOutcome};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// REACH is how long a seat keeps trying to hand a call to reactor before failing it.
const REACH: Duration = Duration::from_secs(60);

/// Call is the line a seat sends reactor for one host-tool call. `call_id` stays the same when
/// the seat sends it again after losing reactor, so an answer is never asked for twice.
#[derive(Serialize, Deserialize)]
struct Call {
    session: String,
    call_id: String,
    name: String,
    arguments: Value,
}

/// Forward hands one host-tool call to reactor and blocks until it answers, on the Session's
/// worker thread while its Run waits. If reactor is not there, or goes away, it tries again
/// until reactor has been unreachable for a minute; a cancelled Run stops waiting at once.
pub(crate) fn forward(socket: &Path, session: &str, call: &HostToolCall) -> HostToolOutcome {
    let mut line = serde_json::to_string(&Call {
        session: session.into(),
        call_id: reagent::types::new_id(),
        name: call.name.clone(),
        arguments: call.arguments.clone(),
    })
    .unwrap();
    line.push('\n');
    let fail = |message: &str| HostToolOutcome {
        ok: false,
        message: message.into(),
        data: Value::Null,
    };
    let mut unreachable_since: Option<Instant> = None;
    loop {
        if call.cancelled.load(Ordering::Acquire) {
            return fail("the Run was cancelled before reactor answered");
        }
        match exchange(socket, &line, call) {
            Ok(Some(answer)) => return answer,
            Ok(None) => return fail("the Run was cancelled before reactor answered"),
            Err(_) => {}
        }
        let since = *unreachable_since.get_or_insert_with(Instant::now);
        if since.elapsed() >= REACH {
            return fail("reactor was not reachable for a minute");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Exchange sends the call on a new connection and waits for the answer, or None once the Run
/// is cancelled. An error means reactor could not be reached or went away.
fn exchange(
    socket: &Path,
    line: &str,
    call: &HostToolCall,
) -> std::io::Result<Option<HostToolOutcome>> {
    let mut stream = UnixStream::connect(socket)?;
    stream.write_all(line.as_bytes())?;
    // A short read timeout lets the wait notice a cancelled Run; the host may take long.
    stream.set_read_timeout(Some(Duration::from_millis(200)))?;
    let mut reader = BufReader::new(stream);
    let mut reply = String::new();
    loop {
        match reader.read_line(&mut reply) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(_) => break,
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                if call.cancelled.load(Ordering::Acquire) {
                    return Ok(None);
                }
            }
            Err(e) => return Err(e),
        }
    }
    let answer: Value =
        serde_json::from_str(&reply).map_err(|e| std::io::Error::new(ErrorKind::InvalidData, e))?;
    Ok(Some(outcome(&answer)))
}

fn outcome(answer: &Value) -> HostToolOutcome {
    HostToolOutcome {
        ok: answer["ok"].as_bool().unwrap_or(false),
        message: answer["message"].as_str().unwrap_or("").into(),
        data: answer["data"].clone(),
    }
}

/// Listen starts answering seats' host-tool calls on reactor's socket. It starts only once a
/// handler is set, so a seat that calls early waits for one instead of getting a refusal.
pub(crate) fn listen(inner: &Arc<Inner>) -> Result<(), Error> {
    let path = inner.config.dir.join("host.sock");
    // The registry's lock is held, so a socket left here belongs to a reactor that is gone.
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path)
        .map_err(|e| error("unavailable", format!("listen on {}: {e}", path.display())))?;
    let inner = inner.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let inner = inner.clone();
            std::thread::spawn(move || answer(&inner, stream));
        }
    });
    Ok(())
}

/// Answer takes one call from a seat, asks the consumer's handler unless the call was answered
/// before, keeps the answer, and sends it back.
fn answer(inner: &Inner, stream: UnixStream) {
    let mut reader = BufReader::new(&stream);
    let mut line = String::new();
    if reader.read_line(&mut line).is_err() {
        return;
    }
    let Ok(call) = serde_json::from_str::<Call>(&line) else {
        return;
    };
    let reply = match decide(inner, &call) {
        Ok(answer) => answer,
        Err(e) => json!({"ok": false, "message": e.message, "data": null}),
    };
    let _ = (&stream).write_all(format!("{reply}\n").as_bytes());
}

fn decide(inner: &Inner, call: &Call) -> Result<Value, Error> {
    let (labels, attempt) = {
        let db = inner.db.lock().unwrap();
        if db.session(&call.session)?.is_none() {
            return Err(error("not_found", format!("no session {}", call.session)));
        }
        (
            db.labels(&call.session)?,
            db.host_call_begin(&call.session, &call.call_id)?,
        )
    };
    let attempt = match attempt {
        HostCall::Answered(answer) => return Ok(answer),
        HostCall::Attempt(n) => n,
    };
    let handler = inner.handler.lock().unwrap().clone();
    let handler = handler.ok_or_else(|| error("unavailable", "no host-tool handler is set"))?;
    let outcome = handler(&ToolCall {
        session: call.session.clone(),
        labels,
        call_id: call.call_id.clone(),
        name: call.name.clone(),
        arguments: call.arguments.clone(),
        retry: attempt > 1,
    });
    let answer = json!({"ok": outcome.ok, "message": outcome.message, "data": outcome.data});
    inner
        .db
        .lock()
        .unwrap()
        .host_call_answer(&call.session, &call.call_id, &answer)?;
    Ok(answer)
}
