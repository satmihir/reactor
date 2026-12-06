mod common;

use common::*;
use reactor::{Labels, Price};
use std::collections::BTreeMap;

fn prices(input: f64, cached_input: f64, output: f64) -> BTreeMap<String, Price> {
    BTreeMap::from([(
        MODEL.to_owned(),
        Price {
            input,
            cached_input,
            output,
        },
    )])
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-9
}

#[test]
fn usage_is_priced_at_the_sessions_model_and_counted_once() {
    let f = Fixture::new();
    f.reactor.set_prices(prices(2.0, 0.5, 8.0)).unwrap();
    let id = f
        .reactor
        .start(spec(&f.repo, "metered", &[("team", "a")]))
        .unwrap();
    for text in ["Say hello.", "Say it again."] {
        let run = f.reactor.send(&id, text, None).unwrap();
        let end = f.reactor.wait(&id, &run).unwrap();
        assert!(close(end.cost.unwrap(), (11.0 * 2.0 + 3.0 * 8.0) / 1e6));
    }
    // A side question's usage is outside the session's running total and is charged apart.
    assert_eq!(f.reactor.ask(&id, "What is left?").unwrap(), "Done.");

    let usage = f.reactor.usage(&labels(&[("team", "a")])).unwrap();
    assert_eq!(usage.len(), 1);
    let row = &usage[0];
    assert_eq!(
        (row.session.as_str(), row.model.as_str()),
        (id.as_str(), MODEL)
    );
    assert_eq!((row.input_tokens, row.output_tokens), (33, 9));
    assert_eq!(row.unreported_attempts, 0);
    assert!(row.known && row.priced);
    assert!(
        close(row.dollars, (33.0 * 2.0 + 9.0 * 8.0) / 1e6),
        "{}",
        row.dollars
    );
    assert!(f
        .reactor
        .usage(&labels(&[("team", "b")]))
        .unwrap()
        .is_empty());
}

#[test]
fn usage_without_a_price_or_a_provider_count_is_recorded_as_a_gap() {
    let f = Fixture::new();
    let id = f.reactor.start(spec(&f.repo, "unpriced", &[])).unwrap();
    let run = f.reactor.send(&id, "UNMETERED please.", None).unwrap();
    let end = f.reactor.wait(&id, &run).unwrap();
    assert_eq!(end.status, "completed", "{}", end.reason);
    // A response without usage leaves the Run's usage unknown; no attempt failed, so none is
    // counted as unreported.
    assert!(!end.usage.known);
    assert_eq!(end.cost, None);
    let gap = f.event(0, "usage_gap", |_| true);
    assert_eq!(gap.session.as_deref(), Some(id.as_str()));
    let run = f.reactor.send(&id, "Say hello.", None).unwrap();
    f.reactor.wait(&id, &run).unwrap();

    let row = &f.reactor.usage(&Labels::new()).unwrap()[0];
    assert_eq!((row.input_tokens, row.output_tokens), (11, 3));
    assert!(!row.known);
    assert!(!row.priced);
    assert_eq!(row.dollars, 0.0);
}

/// One session holds a Run open while another spends past the budget: the held Run is
/// cancelled, new work is refused, and raising the budget lets work start again.
#[test]
fn spending_the_budget_cancels_live_runs_and_refuses_work_until_it_is_raised() {
    let f = Fixture::new();
    // Each response costs 14 tokens at ten cents a token: $1.40.
    f.reactor
        .set_prices(prices(100_000.0, 100_000.0, 100_000.0))
        .unwrap();
    f.reactor.set_budget(Some(2.0)).unwrap();
    let spender = f.reactor.start(spec(&f.repo, "spender", &[])).unwrap();
    let holder = f.reactor.start(spec(&f.repo, "holder", &[])).unwrap();
    let held = f.reactor.send(&holder, "HOLD on to this.", None).unwrap();
    f.provider.wait_held(1);

    let first = f.reactor.send(&spender, "Say hello.", None).unwrap();
    f.reactor.wait(&spender, &first).unwrap();
    let second = f.reactor.send(&spender, "Say it again.", None).unwrap();
    assert_eq!(
        f.reactor.wait(&spender, &second).unwrap().status,
        "completed"
    );
    let exhausted = f.event(0, "budget_exhausted", |_| true);
    assert_eq!(exhausted.session, None);
    assert!(close(exhausted.payload["spent"].as_f64().unwrap(), 2.8));

    assert_eq!(f.reactor.wait(&holder, &held).unwrap().status, "cancelled");
    let refused = f.reactor.send(&spender, "More.", None).unwrap_err();
    assert_eq!(refused.code, "budget_exhausted");
    assert_eq!(
        f.reactor.ask(&spender, "Why?").unwrap_err().code,
        "budget_exhausted"
    );

    f.reactor.set_budget(Some(10.0)).unwrap();
    f.event(exhausted.seq, "budget_raised", |_| true);
    let third = f.reactor.send(&spender, "Carry on.", None).unwrap();
    assert_eq!(
        f.reactor.wait(&spender, &third).unwrap().status,
        "completed"
    );
}

/// A session's model starts one of re:agent's built-in agents, on another model. The agent's
/// spending is in the session's usage, on a row of its own model and at that model's price.
#[test]
fn what_a_built_in_agent_spends_is_in_the_sessions_usage() {
    const CHEAP: &str = "gpt-6-luna";
    let f = Fixture::new();
    let mut table = prices(2.0, 0.5, 8.0);
    let cheap = Price {
        input: 1.0,
        cached_input: 0.1,
        output: 4.0,
    };
    table.insert(CHEAP.into(), cheap);
    f.reactor.set_prices(table).unwrap();
    let mut spec = spec(&f.repo, "delegating", &[]);
    spec.permissions.agents = true;
    let id = f.reactor.start(spec).unwrap();
    for _ in 0..2 {
        let text = format!("SPAWN {CHEAP} for this.");
        let run = f.reactor.send(&id, &text, None).unwrap();
        let end = f.reactor.wait(&id, &run).unwrap();
        assert_eq!(end.status, "completed", "{}", end.reason);

        // Once a Run has ended, all its agents spent has been charged, and charged once.
        let usage = f.reactor.usage(&Labels::new()).unwrap();
        for (model, input, output) in [(MODEL, 2.0, 8.0), (CHEAP, 1.0, 4.0)] {
            let asked = f.provider.requests_to(model) as i64;
            assert!(asked > 0, "{model} was never asked");
            let row = usage.iter().find(|r| r.model == model).unwrap();
            assert_eq!(row.session, id);
            assert_eq!(
                (row.input_tokens, row.output_tokens),
                (11 * asked, 3 * asked)
            );
            assert!(row.known && row.priced);
            let dollars = asked as f64 * (11.0 * input + 3.0 * output) / 1e6;
            assert!(close(row.dollars, dollars), "{model}: {}", row.dollars);
        }
    }
    assert_eq!(f.provider.requests_to(CHEAP), 2);
}

/// Built-in agents are off unless the spec asks for them: the model is not offered `spawn`.
#[test]
fn built_in_agents_are_off_unless_the_spec_asks() {
    let f = Fixture::new();
    let id = f.reactor.start(spec(&f.repo, "alone", &[])).unwrap();
    let run = f
        .reactor
        .send(&id, "SPAWN gpt-6-luna please.", None)
        .unwrap();
    f.reactor.wait(&id, &run).unwrap();
    assert_eq!(f.provider.requests_to("gpt-6-luna"), 0);
}
