use crate::client::Connection;
use crate::process::{self, Seat};
use crate::registry::clip;
use crate::{meter, Error, Inner, RunEnd};
use reagent::session_api::{
    BlockView, ContentBytes, EntryContent, EntryCursor, EntryPage, EntryView, EventCursor,
    EventKind, EventPage, ObservationEvent, RunInfo, RunRef, RunResult, RunState, SavedSession,
    SessionSnapshot, Usage,
};
use reagent::session_socket::Request;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

/// EVENT_TEXT bounds the text an event copies from history.
const EVENT_TEXT: usize = 4096;

/// Start follows a running seat on a thread of its own until its process is gone.
pub(crate) fn start(inner: Arc<Inner>, id: String, seat: Arc<Seat>) {
    std::thread::spawn(move || {
        // Following ends when the opening ends; a failure while the seat still answers is
        // retried, since starting another seat would collide with this one's lease.
        while follow(&inner, &id, &seat).is_err() && seat.answers() {
            std::thread::sleep(Duration::from_secs(1));
        }
        gone(&inner, &id, Some(&seat), seat.pid, &seat.agent);
    });
}

/// Follow turns one opening's change events, history and usage into reactor's events, using
/// re:agent's waiting read, until the opening ends.
fn follow(inner: &Inner, id: &str, seat: &Seat) -> Result<(), Error> {
    let mut conn = Connection::open(&seat.socket)?;
    let mut cursor = sync(inner, id, seat, &mut conn)?;
    // re:agent's own idle timer counts this waiting read as activity, so while reactor
    // follows a seat it decides the idle exit itself; the seat's timer covers reactor's absence.
    let wait = inner.config.idle_exit.min(Duration::from_secs(30));
    loop {
        let request = Request::ReadEvents {
            cursor: cursor.clone(),
            limit: 64,
            wait_ms: wait.as_millis() as u64,
        };
        let page: EventPage = match conn.call(&request) {
            Ok(page) => page,
            Err(e) if e.code == "cursor_expired" => {
                cursor = sync(inner, id, seat, &mut conn)?;
                continue;
            }
            Err(e) => return Err(e),
        };
        if !page.events.is_empty() {
            seat.touch();
        }
        for event in &page.events {
            handle(inner, id, seat, &mut conn, event)?;
        }
        cursor = page.next_cursor;
        if page.end_of_opening {
            return Ok(());
        }
        let snapshot: SessionSnapshot = conn.call(&Request::GetSnapshot)?;
        meter::charge_total(inner, id, &snapshot.usage);
        idle(inner, id, seat, &snapshot);
    }
}

/// Sync catches up with an opening as it is now: its history, the Runs reactor missed ending,
/// and its usage. It returns the event cursor to follow from.
fn sync(inner: &Inner, id: &str, seat: &Seat, conn: &mut Connection) -> Result<EventCursor, Error> {
    let snapshot: SessionSnapshot = conn.call(&Request::GetSnapshot)?;
    *seat.opening.lock().unwrap() = Some(snapshot.session.clone());
    entries(inner, id, seat, conn, snapshot.context.history_generation)?;
    meter::charge_total(inner, id, &snapshot.usage);
    let unended = inner.db.lock().unwrap().unended(id)?;
    for run in unended {
        if run.run.session != snapshot.session {
            continue;
        }
        let info: RunInfo = conn.call(&Request::GetRun {
            run: run.run.clone(),
        })?;
        if info.state == RunState::Terminal {
            // The Run may have ended since the snapshot above; its usage is charged before
            // its end is reported, as it is when the end arrives as an event.
            let now: SessionSnapshot = conn.call(&Request::GetSnapshot)?;
            meter::charge_total(inner, id, &now.usage);
            finish(inner, id, &run.run, info.result.as_ref());
        }
    }
    Ok(snapshot.event_cursor)
}

fn handle(
    inner: &Inner,
    id: &str,
    seat: &Seat,
    conn: &mut Connection,
    event: &ObservationEvent,
) -> Result<(), Error> {
    if let Some(summary) = &event.entries_available {
        if event.history_rewritten {
            skip_history(inner, id, summary.entry_count)?;
        }
        entries(inner, id, seat, conn, summary.history_generation)?;
    }
    match &event.change {
        EventKind::RunChanged {
            run,
            state,
            activity,
        } => {
            // A side question runs under its own SessionRef; `ask` meters and reports it.
            if Some(&run.session) != seat.opening.lock().unwrap().as_ref() {
                return Ok(());
            }
            let state_name = serde_json::to_value(state).unwrap();
            {
                let db = inner.db.lock().unwrap();
                db.note_run(id, run, state_name.as_str().unwrap_or(""))?;
                db.event(
                    Some(id),
                    "run_changed",
                    json!({"run": run.run_id, "state": state_name, "activity": activity}),
                )?;
                inner.changed.notify_all();
            }
            if *state == RunState::Terminal {
                // Charging first means usage includes a Run by the time its end is reported,
                // and the budget is checked as each Run ends.
                let snapshot: SessionSnapshot = conn.call(&Request::GetSnapshot)?;
                meter::charge_total(inner, id, &snapshot.usage);
                let info: RunInfo = conn.call(&Request::GetRun { run: run.clone() })?;
                finish(inner, id, run, info.result.as_ref());
            }
        }
        EventKind::PreTurnCompaction {
            run,
            status,
            reason,
            replaced_entries,
            ..
        } => {
            let db = inner.db.lock().unwrap();
            db.event(
                Some(id),
                "compaction",
                json!({"run": run.run_id, "status": status, "reason": reason, "replaced_entries": replaced_entries}),
            )?;
            inner.changed.notify_all();
        }
        _ => {}
    }
    Ok(())
}

/// Entries turns the history Entries reactor has not seen into events: tool calls, host-tool
/// calls, tool results and replies.
fn entries(
    inner: &Inner,
    id: &str,
    seat: &Seat,
    conn: &mut Connection,
    generation: u64,
) -> Result<(), Error> {
    let Some(opening) = seat.opening.lock().unwrap().clone() else {
        return Ok(());
    };
    let (position, host_tools) = {
        let db = inner.db.lock().unwrap();
        let row = db
            .session(id)?
            .ok_or_else(|| crate::error("not_found", id))?;
        let names: Vec<String> = row.spec.host_tools.iter().map(|t| t.name.clone()).collect();
        (row.entry_position, names)
    };
    let mut cursor = EntryCursor {
        session: opening,
        generation,
        position,
    };
    loop {
        let request = Request::ReadEntries {
            cursor: Some(cursor.clone()),
            limit: 64,
        };
        let page: EntryPage = match conn.call(&request) {
            Ok(page) => page,
            Err(e) if e.code == "unavailable" => return Err(e),
            // History was rewritten or shortened while reactor was away.
            Err(_) => {
                let snapshot: SessionSnapshot = conn.call(&Request::GetSnapshot)?;
                return skip_history(inner, id, snapshot.context.entry_count);
            }
        };
        let events: Vec<(&str, Value)> = page
            .entries
            .iter()
            .flat_map(|entry| describe(entry, &host_tools))
            .collect();
        {
            let db = inner.db.lock().unwrap();
            db.record_entries(id, &events, page.next_cursor.position)?;
            inner.changed.notify_all();
        }
        cursor = page.next_cursor;
        if !page.has_more {
            return Ok(());
        }
    }
}

/// Skip_history moves past history that was rewritten, such as by compaction, without turning
/// it into events again, and says so.
fn skip_history(inner: &Inner, id: &str, count: u64) -> Result<(), Error> {
    let db = inner.db.lock().unwrap();
    db.record_entries(
        id,
        &[("history_rewritten", json!({"entries": count}))],
        count,
    )?;
    inner.changed.notify_all();
    Ok(())
}

fn text(bytes: &ContentBytes) -> String {
    String::from_utf8_lossy(&bytes.bytes).into_owned()
}

fn describe(entry: &EntryView, host_tools: &[String]) -> Vec<(&'static str, Value)> {
    let run = entry.run.as_ref().map(|r| r.run_id.clone());
    match &entry.content {
        EntryContent::Assistant { blocks, .. } => blocks
            .iter()
            .filter_map(|block| match block {
                BlockView::Text { text: t } => Some((
                    "reply",
                    json!({"run": run, "text": clip(&text(t), EVENT_TEXT)}),
                )),
                BlockView::ToolCall {
                    call_id,
                    name,
                    arguments,
                } => {
                    let name = text(name);
                    let kind = if host_tools.contains(&name) {
                        "host_tool_call"
                    } else {
                        "tool_call"
                    };
                    Some((
                        kind,
                        json!({"run": run, "call_id": text(call_id), "name": name, "arguments": clip(&text(arguments), EVENT_TEXT)}),
                    ))
                }
                _ => None,
            })
            .collect(),
        EntryContent::Tool {
            call_id,
            name,
            outcome,
        } => vec![(
            "tool_result",
            json!({
                "run": run,
                "call_id": text(call_id),
                "name": text(name),
                "ok": outcome.ok,
                "code": text(&outcome.code),
                "message": clip(&text(&outcome.message), EVENT_TEXT),
                "effect": text(&outcome.effect),
            }),
        )],
        _ => vec![],
    }
}

/// Finish records how a Run ended, priced at its session's model.
pub(crate) fn finish(inner: &Inner, id: &str, run: &RunRef, result: Option<&RunResult>) {
    let end = match result {
        Some(r) => RunEnd {
            run: run.run_id.clone(),
            status: r.status.clone(),
            reason: r.reason.clone(),
            reply: String::from_utf8_lossy(&r.reply).into_owned(),
            steps: r.steps,
            tool_calls: r.tool_calls,
            usage: r.usage.clone(),
            cost: None,
        },
        None => ended(run, "unknown", "the Run ended without a result"),
    };
    record(inner, id, run, end);
}

fn record(inner: &Inner, id: &str, run: &RunRef, mut end: RunEnd) {
    let prices = meter::prices(inner);
    let db = inner.db.lock().unwrap();
    let Ok(Some(row)) = db.session(id) else {
        return;
    };
    let model = meter::priced_model(inner, &row);
    end.cost = meter::cost(prices.get(&model), &end.usage);
    let _ = db.end_run(id, run, &end);
    inner.changed.notify_all();
}

/// Ended is the end of a Run that left no result of its own.
pub(crate) fn ended(run: &RunRef, status: &str, reason: &str) -> RunEnd {
    RunEnd {
        run: run.run_id.clone(),
        status: status.into(),
        reason: reason.into(),
        reply: String::new(),
        steps: 0,
        tool_calls: 0,
        usage: Usage {
            known: false,
            input_tokens: 0,
            cached_input_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 0,
            unreported_attempts: 0,
        },
        cost: None,
    }
}

/// Idle ends a seat that has had nothing to do for the configured time.
fn idle(inner: &Inner, id: &str, seat: &Seat, snapshot: &SessionSnapshot) {
    if !snapshot.live_runs.is_empty() || snapshot.active_control_request_id.is_some() {
        seat.touch();
        return;
    }
    if seat.active.lock().unwrap().elapsed() < inner.config.idle_exit {
        return;
    }
    // A call holding the gate is about to use the seat; look again next time.
    let gate = inner.gate(id);
    let Ok(_held) = gate.try_lock() else {
        return;
    };
    if seat.active.lock().unwrap().elapsed() >= inner.config.idle_exit {
        seat.end(&inner.config, "idle");
    }
}

/// Gone records that a seat's process has ended and settles the Runs it left unended. The seat
/// stays registered until then, so no new process can admit a Run that settling would end.
pub(crate) fn gone(inner: &Inner, id: &str, seat: Option<&Seat>, pid: u32, agent: &str) {
    let saved = process::released(&inner.config, agent, Duration::from_secs(60));
    let why = seat
        .and_then(|s| *s.ending.lock().unwrap())
        .unwrap_or("exited");
    {
        let db = inner.db.lock().unwrap();
        let _ = db.clear_process(id);
        let _ = db.event(
            Some(id),
            "process_exited",
            json!({"pid": pid, "reason": why}),
        );
        inner.changed.notify_all();
    }
    settle(inner, id, saved);
    {
        let mut seats = inner.seats.lock().unwrap();
        if seats.get(id).is_some_and(|s| s.pid == pid) {
            seats.remove(id);
        }
    }
    let _db = inner.db.lock().unwrap();
    if let Some(seat) = seat {
        seat.ended.store(true, std::sync::atomic::Ordering::Release);
    }
    inner.changed.notify_all();
}

/// Settle ends the Runs a gone process left unended, from what re:agent saved. A Run that was
/// mid-step when the process died is Lost: its effects are unknown and it is never retried.
fn settle(inner: &Inner, id: &str, saved: Option<SavedSession>) {
    if let Some(saved) = &saved {
        meter::charge_total(inner, id, &saved.usage);
    }
    let Ok(unended) = inner.db.lock().unwrap().unended(id) else {
        return;
    };
    if unended.is_empty() {
        return;
    }
    let mid_run = saved
        .as_ref()
        .is_none_or(|s| matches!(s.phase.as_str(), "model" | "accepted" | "tool"));
    let last = unended.len() - 1;
    for (n, run) in unended.iter().enumerate() {
        let end = if mid_run && n == 0 {
            ended(
                &run.run,
                "lost",
                "the seat process ended during this Run; its effects are unknown",
            )
        } else if mid_run || run.state == "queued" {
            ended(
                &run.run,
                "cancelled",
                "the seat process ended before this Run started",
            )
        } else if n == last {
            let saved = saved.as_ref().unwrap();
            let mut end = ended(&run.run, &saved.last_status, &saved.last_reason);
            end.reason = format!(
                "{} (read from the saved Session after the process ended)",
                end.reason.trim()
            );
            end
        } else {
            ended(
                &run.run,
                "unknown",
                "this Run ended while reactor was not watching, and its result was not kept",
            )
        };
        record(inner, id, &run.run, end);
    }
    if mid_run {
        let db = inner.db.lock().unwrap();
        let _ = db.set_state(id, "lost");
        let _ = db.event(
            Some(id),
            "session_lost",
            json!({"run": unended[0].run.run_id}),
        );
        inner.changed.notify_all();
    }
}
