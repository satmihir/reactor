use crate::{error, Error};
use reagent::session_socket::Request;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

/// Connection is one connection to a seat's socket, speaking re:agent's JSON lines. reactor
/// connects by the path the seat reported rather than through `session_socket::call`, which
/// finds the socket from this process's own HOME, not the seat's.
pub(crate) struct Connection {
    stream: BufReader<UnixStream>,
}

impl Connection {
    /// Open connects to a seat; it fails when no seat listens there.
    pub fn open(socket: &Path) -> Result<Self, Error> {
        let stream = UnixStream::connect(socket)
            .map_err(|e| error("unavailable", format!("connect to the seat: {e}")))?;
        Ok(Self {
            stream: BufReader::new(stream),
        })
    }

    /// Call sends one request and waits for its result, keeping re:agent's error codes.
    pub fn call<T: DeserializeOwned>(&mut self, request: &Request) -> Result<T, Error> {
        let mut line = serde_json::to_vec(request).unwrap();
        line.push(b'\n');
        self.stream
            .get_mut()
            .write_all(&line)
            .map_err(|e| error("unavailable", format!("write to the seat: {e}")))?;
        let mut reply = String::new();
        let read = self
            .stream
            .read_line(&mut reply)
            .map_err(|e| error("unavailable", format!("read from the seat: {e}")))?;
        if read == 0 {
            return Err(error("unavailable", "the seat closed its socket"));
        }
        let reply: Value = serde_json::from_str(&reply)
            .map_err(|e| error("unavailable", format!("the seat answered badly: {e}")))?;
        if let Some(e) = reply.get("error") {
            return Err(error(
                e["code"].as_str().unwrap_or("unavailable"),
                e["message"].as_str().unwrap_or(""),
            ));
        }
        serde_json::from_value(reply["ok"].clone()).map_err(|e| {
            error(
                "unavailable",
                format!("the seat answered in another shape: {e}"),
            )
        })
    }
}

/// PROBE bounds how long a liveness probe waits for an answer.
const PROBE: Duration = Duration::from_secs(5);

/// Answers says whether a seat answers a request on its socket. This, not the process ID,
/// is how reactor knows a seat lives: a killed seat's socket can still take a connection
/// while the process is torn down, and a dead seat's process ID can answer `kill(pid, 0)`
/// as a zombie or once the kernel gives it to another process.
pub(crate) fn answers(socket: &Path) -> bool {
    let Ok(mut conn) = Connection::open(socket) else {
        return false;
    };
    let _ = conn.stream.get_ref().set_read_timeout(Some(PROBE));
    alive(&conn.call::<Value>(&Request::GetSnapshot))
}

/// Alive says whether a call's result came from a live seat: an answer, even an error, does.
pub(crate) fn alive<T>(result: &Result<T, Error>) -> bool {
    match result {
        Ok(_) => true,
        Err(e) => e.code != "unavailable",
    }
}

/// Call sends one request on a connection of its own.
pub(crate) fn call<T: DeserializeOwned>(socket: &Path, request: &Request) -> Result<T, Error> {
    Connection::open(socket)?.call(request)
}
