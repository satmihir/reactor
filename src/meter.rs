use crate::Inner;
use reagent::session_api::{SessionSnapshot, Usage};
use reagent::session_socket::Request;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// Price is what a model costs, in dollars per million tokens.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Price {
    /// input prices uncached input tokens.
    pub input: f64,
    pub cached_input: f64,
    /// output prices output tokens, reasoning included.
    pub output: f64,
}

/// UsageRow totals one session's usage of one model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UsageRow {
    pub session: String,
    pub model: String,
    pub input_tokens: i64,
    pub cached_input_tokens: i64,
    pub output_tokens: i64,
    pub reasoning_tokens: i64,
    /// unreported_attempts counts provider attempts whose tokens were never reported.
    pub unreported_attempts: i64,
    /// known is false when some usage went unreported, so the totals above are a floor.
    pub known: bool,
    /// dollars totals the usage that had a price when it was recorded.
    pub dollars: f64,
    /// priced is false when some usage was recorded while its model had no price.
    pub priced: bool,
}

/// Cost prices known token counts, or None when the model has no price. Unreported attempts
/// are never guessed at.
pub(crate) fn cost(price: Option<&Price>, usage: &Usage) -> Option<f64> {
    let price = price?;
    let uncached = (usage.input_tokens - usage.cached_input_tokens).max(0) as f64;
    let dollars = uncached * price.input
        + usage.cached_input_tokens as f64 * price.cached_input
        + usage.output_tokens as f64 * price.output;
    Some(dollars / 1_000_000.0)
}

pub(crate) fn prices(inner: &Inner) -> BTreeMap<String, Price> {
    let db = inner.db.lock().unwrap();
    db.setting("prices")
        .ok()
        .flatten()
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

/// Increase is how far `total` has grown past `seen`. A total can shrink when a process dies
/// before saving a Run's usage; what was charged then stays charged, and growth from the new
/// total is charged again.
fn increase(seen: Option<&Usage>, total: &Usage) -> Usage {
    let grown = |now: i64, before: Option<i64>| (now - before.unwrap_or(0)).max(0);
    Usage {
        known: total.known,
        input_tokens: grown(total.input_tokens, seen.map(|s| s.input_tokens)),
        cached_input_tokens: grown(
            total.cached_input_tokens,
            seen.map(|s| s.cached_input_tokens),
        ),
        output_tokens: grown(total.output_tokens, seen.map(|s| s.output_tokens)),
        reasoning_tokens: grown(total.reasoning_tokens, seen.map(|s| s.reasoning_tokens)),
        unreported_attempts: grown(
            total.unreported_attempts,
            seen.map(|s| s.unreported_attempts),
        ),
    }
}

fn nothing(usage: &Usage) -> bool {
    usage.input_tokens == 0 && usage.output_tokens == 0 && usage.unreported_attempts == 0
}

/// Charge_total charges what a session's running total, re:agent's own count of its Runs and
/// compaction, has grown since reactor last read it.
pub(crate) fn charge_total(inner: &Inner, id: &str, total: &Usage) {
    let row = {
        let db = inner.db.lock().unwrap();
        let Ok(Some(row)) = db.session(id) else {
            return;
        };
        if row.seen_usage.as_ref() == Some(total) {
            return;
        }
        let _ = db.set_seen_usage(id, total);
        row
    };
    let grown = increase(row.seen_usage.as_ref(), total);
    // re:agent's total stays unknown once any response went unreported, so the gap is news
    // only when it first appears or more attempts go unreported.
    let newly_unknown = !total.known && row.seen_usage.as_ref().is_none_or(|s| s.known);
    let gap = newly_unknown || grown.unreported_attempts > 0;
    if gap || !nothing(&grown) {
        charge(inner, id, &row.spec.model, "session", &grown, gap);
    }
}

/// Charge records usage a session spent, and a `usage_gap` event when some of it went
/// unreported, and stops all work when spending uses up the budget.
pub(crate) fn charge(inner: &Inner, id: &str, model: &str, source: &str, usage: &Usage, gap: bool) {
    let prices = prices(inner);
    let dollars = cost(prices.get(model), usage);
    let exhausted = {
        let db = inner.db.lock().unwrap();
        let _ = db.add_usage(id, model, source, usage, dollars);
        if gap {
            let _ = db.event(
                Some(id),
                "usage_gap",
                json!({"source": source, "unreported_attempts": usage.unreported_attempts}),
            );
        }
        let crossed = check(&db);
        inner.changed.notify_all();
        crossed
    };
    if exhausted {
        cancel_all(inner);
    }
}

/// Check records the budget as exhausted, once, when spending reaches it; true if it just did.
pub(crate) fn check(db: &crate::registry::Registry) -> bool {
    let budget = db.setting("budget").ok().flatten().and_then(|b| b.as_f64());
    let already = db.setting("exhausted").ok().flatten() == Some(json!(true));
    let spent = db.spent().unwrap_or(0.0);
    let Some(budget) = budget else {
        return false;
    };
    if already || spent < budget {
        return false;
    }
    let _ = db.set_setting("exhausted", &json!(true));
    let _ = db.event(
        None,
        "budget_exhausted",
        json!({"budget": budget, "spent": spent}),
    );
    true
}

/// Set_budget changes the budget; raising it past what is spent lets work start again.
pub(crate) fn set_budget(inner: &Inner, dollars: Option<f64>) -> Result<(), String> {
    let exhausted = {
        let db = inner.db.lock().unwrap();
        let before = db.setting("budget")?.and_then(|b| b.as_f64());
        db.set_setting("budget", &json!(dollars))?;
        let spent = db.spent()?;
        let raised = match (before, dollars) {
            (_, None) => true,
            (None, Some(_)) => false,
            (Some(before), Some(after)) => after > before,
        };
        if raised {
            db.event(
                None,
                "budget_raised",
                json!({"budget": dollars, "spent": spent}),
            )?;
        }
        if dollars.is_none_or(|b| spent < b) {
            db.set_setting("exhausted", &json!(false))?;
        }
        let crossed = check(&db);
        inner.changed.notify_all();
        crossed
    };
    if exhausted {
        cancel_all(inner);
    }
    Ok(())
}

/// Exhausted says whether the budget is used up.
pub(crate) fn exhausted(inner: &Inner) -> bool {
    let db = inner.db.lock().unwrap();
    db.setting("exhausted").ok().flatten() == Some(json!(true))
}

/// Cancel_all cancels every live Run of every running session, side questions included.
fn cancel_all(inner: &Inner) {
    let seats: Vec<_> = inner.seats.lock().unwrap().values().cloned().collect();
    for seat in seats {
        let Ok(snapshot) = seat.call::<SessionSnapshot>(&Request::GetSnapshot) else {
            continue;
        };
        for run in snapshot.live_runs {
            let _ = seat.call::<Value>(&Request::CancelRun { run: run.run });
        }
    }
}
