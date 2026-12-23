# reactor

reactor runs many coding-agent sessions for one consumer that embeds it. A **session** is an
agent's conversation, the process that serves it, the git worktree it works in, and labels:
opaque key/value strings only the consumer interprets. The agent is
[re:agent](https://github.com/satmihir/re-agent), which is built in, or
[Claude Code](#claude-code), which the user installs and signs in to.
reactor starts, stops and resumes sessions, hands their host-tool calls to the consumer, keeps
one durable event stream across all of them, and meters what they spend.

reactor is a library, not a daemon, and has no UI. It knows nothing about what sessions are
for: no units, roles, tasks or gates. Its API blocks and runs on threads, as re:agent's does.

## Embedding it

```toml
[dependencies]
reactor = { git = "…", rev = "…" }
```

Sessions run in **seat** processes, which reactor starts. A seat is a mode of a binary: either
reactor's own (`reactor seat`), or the consumer's, dispatching to the library:

```rust
fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("reactor-seat") {
        std::process::exit(reactor::seat::main(&args[1..]));
    }
    // … the consumer's own program …
}
```

Then:

```rust
use reactor::{Config, Harness, Reactor, Spec, Workspace, Permissions, HostToolOutcome};

let exe = std::env::current_exe()?;
let mut config = Config::new(data_dir.join("reactor"), vec![exe.into(), "reactor-seat".into()]);
config.seat_env = vec![("REAGENT_OPENAI_BASE_URL".into(), endpoint.into())]; // optional
let reactor = Reactor::open(config)?;
reactor.on_tool(|call| HostToolOutcome { ok: true, message: String::new(), data: answer(call) })?;

let id = reactor.start(Spec {
    harness: Harness::Reagent, // or Harness::ClaudeCode
    workspace: Workspace::Worktree { repo: repo.into(), base: "main".into(), branch: "fix-auth".into() },
    model: "gpt-6.1-sol".into(),
    effort: None,
    instructions: Some("…".into()),
    permissions: Permissions { read_only: false, commands: true, web_search: false, agents: false },
    host_tools: vec![/* reactor::HostTool { name, description, input_schema, read_only } */],
    labels: [("unit".into(), "auth".into())].into(),
})?;
let run = reactor.send(&id, "Fix the failing login test.", None)?;
let end = reactor.wait(&id, &run)?; // status, reason, reply, steps, tool_calls, usage, cost
```

Call `on_tool` right after `open`, even before starting anything: after a restart, seats are
already waiting to hand over calls that the previous consumer never answered.

Seats inherit the consumer's environment, plus `seat_env`. Provider endpoints and credentials
are process environment in re:agent, not per Session, so they belong there.

## Surface

| Call | What it does |
|---|---|
| `Reactor::open(config)` | Opens reactor's folder (one reactor at a time). Follows sessions whose seats still run and settles the ones whose seats ended while no reactor was watching. |
| `on_tool(handler)` | One handler for every host-tool call, given the session ID and labels. |
| `start(spec)` | Makes the worktree, starts the seat, returns the session ID. A model or effort that re:agent's catalog does not list is refused with `invalid_argument` before anything is made. |
| `adopt(spec, agent)` | Takes over a session the agent program saved without reactor, by its re:agent Session ID or Claude Code session ID, in the `Existing` folder it worked in. It resumes on the next call that needs a process. Its past is not charged or turned into events, and a Claude Code session's history starts empty. Refused with `conflict` if reactor has it, and `busy` while another process has a re:agent Session open. Claude Code has no such lock: make sure nothing else runs the session. |
| `stop(id)` | Cancels live work and ends the process. The session can resume. |
| `retire(id, remove_worktree)` | Ends the session for good. Removes the worktree reactor made if asked, and keeps the branch. |
| `list(labels)`, `status(id)` | Sessions carrying every given label, oldest first; state, pid, workspace, branch. |
| `send(id, text, note)` | Starts a Run, or queues it behind the one in progress. Returns the Run ID. |
| `send_once(id, request_id, text, note)` | `send` for a request that may be repeated: while the session's process runs, the same `request_id` is sent once and returns the same Run. |
| `steer(id, run, text)` | Guidance for the Run in progress, applied at its next settled boundary. |
| `ask(id, question)` | A side question without tools that never enters history. Returns the answer. |
| `cancel(id, run)`, `wait(id, run)` | Cancel a Run; wait for its `RunEnd`. |
| `events(cursor, labels, wait)` | Events after `cursor` across all sessions, waiting up to `wait` for one. |
| `read(id, before)` | A page of a session's history (re:agent `EntryView`s) ending before `before`. |
| `saved(id)` | What is stored for a session, process or not: when it last changed, its first message, how its last Run ended, its total usage (re:agent's `SavedSession`). |
| `set_prices(table)`, `set_budget(dollars)`, `usage(labels)` | Metering; see below. |

There is no resume call. Any call that needs a process starts one, so a stopped, lost or idle
session resumes on its next `send`, `ask` or `steer`.

A consumer that also waits on work of its own can run a short thread that loops on `events`
and signals whatever the consumer waits on. The cursor means nothing is missed between calls.

### Reading beside a live consumer

Only one reactor can have a folder open, but any number of **viewers** can read it from any
process, whether or not a reactor is open:

```rust
let viewer = reactor::Viewer::open(config)?; // the same Config the consumer opens
for session in viewer.list(&Labels::new())? { /* … */ }
```

`Viewer` has `list`, `status`, `usage`, `events`, `saved` and `read`, which answer as `Reactor`'s do, and
no call that starts, sends or changes anything. `open` refuses with `not_found` if no reactor has
ever opened the folder. `events` checks for news every tenth of a second.

A viewer shows what has been recorded. Reactors do nearly all the recording, so with none open a
viewer shows the sessions as the last one left them: a session can read `working` after its Run
has ended or its process has died, until a reactor opens again.

### Claude Code

`Spec.harness = Harness::ClaudeCode` makes the session a Claude Code one. Every call in the
table above works on it as it does on a re:agent session, and both kinds can run side by side.
Its seat runs the `claude` program as a child (`claude -p`, with stream-json in and out), one
long-lived process per session, in its own process group.

- **Install and sign in yourself.** reactor never installs Claude Code or signs it in.
  `Config.claude.program` names the executable (`claude` on the seat's PATH by default).
  `start` fails with `unavailable` if it is not there.
- **It uses the subscription Claude Code is logged in to.** In `-p` mode an API key in the
  environment wins over the login, so the seat takes every inherited variable named
  `ANTHROPIC_…` or `CLAUDE…` out of Claude Code's environment, except
  `CLAUDE_CODE_OAUTH_TOKEN` (what `claude setup-token` prints, for machines with no browser)
  and `CLAUDE_CONFIG_DIR`. This also keeps a consumer that itself runs inside Claude Code from
  passing that session's settings on. To use a key or another endpoint on purpose, name it in
  `Config.claude.env`, which is applied afterwards.
- **Model and effort.** `model` is `fable`, `opus`, `sonnet`, `haiku` or a full `claude-…` ID;
  `effort` is `low`, `medium`, `high`, `xhigh` or `max`. Claude Code decides which models the
  account may use, when the first Run starts.
- **Instructions** are given after Claude Code's own system prompt, not in place of it.
- **Permissions** become tools Claude Code is denied: `read_only` denies `Edit`, `Write`,
  `NotebookEdit`, `Bash` and `Monitor`; `commands: false` denies `Bash` and `Monitor`;
  `web_search: false` denies `WebSearch` and `WebFetch`; `agents: false` denies `Task`,
  `Agent`, `Workflow`, `SendMessage` and `ListAgents`. Tools that wait on a person or reach
  outside the session (questions to the user, schedules, remote triggers, notifications,
  worktrees) are always denied. Everything else runs without asking
  (`--permission-mode bypassPermissions`); as with re:agent, there is no sandbox.
- **Settings.** Claude Code loads the workspace's own CLAUDE.md and project settings and
  nothing of the user's: no user settings, hooks, plugins or MCP servers
  (`--setting-sources project --strict-mcp-config`). `Config.claude.setting_sources` changes
  which settings it loads.
- **Host tools** reach Claude Code as tools of an MCP server named `host`, which is the seat
  program in another mode. A call goes to `on_tool` exactly as a re:agent session's does, may
  take as long as the consumer needs, and is in the event stream under the tool's own name.
- **`steer`** writes the guidance to the running turn; Claude Code reads it when the tool
  calls in progress finish. Guidance that arrives as the turn ends becomes one more turn of
  the same Run.
- **`cancel`** interrupts the turn and the session stays open. If Claude Code has not ended
  the turn fifteen seconds later, its process group is killed and the next message resumes
  the session.
- **`ask`** is answered by a copy of the session with no tools that is never saved
  (`--resume … --fork-session --no-session-persistence --tools ""`), in a process of its own,
  so the session is not interrupted and never sees the question. Each question reads the
  session's whole context again.
- **History and events** are made from what Claude Code writes on its output, kept by the
  seat in `dir/claude/<session>/`. reactor never reads Claude Code's own transcript files,
  whose format is internal. An agent the model starts is metered but its own messages and
  tool calls are not in the stream or the history, as with re:agent's built-in agents.
- **`SessionInfo.agent_session`** is Claude Code's session ID. With the session stopped,
  `claude --resume <ID>` opens it in a terminal; what is done there is not in reactor's
  history.
- **A Run's `status`** is `completed`, `cancelled`, `failed` (with Claude Code's own words as
  the reason, also when it exits in the middle of a turn) or `rate_limited`.
- **The plan's limit.** When Claude Code reports that the subscription's rate-limit status
  changed, the stream gets a `plan_limit` event with the status, the window and when it
  resets. Sessions share the plan's quota with each other and with the user's own use of
  Claude.

A seat killed during a Run loses that Run, as a re:agent seat does. Claude Code was the seat's
child and may still be running; the next seat to open the session ends it first.

### Built-in agents

`Permissions.agents` (off by default) lets the session's model start and direct re:agent's own
agents, which may start more of their own. They work in the session's workspace, may run on other
models, cannot write if the session is read-only, and have no host tools. Their own tool calls
are not in the event stream; the session's calls that start and direct them are. Cancelling a Run
stops its agents. What they spend is metered; see below.

### States

`starting` → `idle` ⇄ `working`, then `stopped` (by `stop`, resumable), `lost` (the process died
during a Run, whose effects are unknown; nothing is retried), and `retired` (final). An `idle`
session's process may have exited; it starts again on the next call.

### Events

One append-only stream with a single sequence across sessions. Each event has `seq`, `at_ms`,
`session`, `labels`, `kind` and a JSON `payload`. Label filters match sessions carrying every
given label; events of no session (the budget's) always match.

| Kind | Source | Payload |
|---|---|---|
| `session_started`, `session_adopted`, `session_stopped`, `session_retired`, `session_lost` | reactor | workspace, branch, model / workspace, agent_session, model / – / worktree_removed, reason / run |
| `process_started`, `process_exited` | reactor | pid / pid, reason (`idle`, `stop`, `retire`, `reopen`, `exited`) |
| `session_unwatched` | the seat | runs: the Runs it cancelled because no reactor was open |
| `run_changed` | re:agent change events | run, state, activity |
| `run_ended` | re:agent Run result | run, status, reason, reply, steps, tool_calls, usage, cost |
| `compaction` | re:agent change events | run, status, reason, replaced_entries |
| `tool_call`, `host_tool_call`, `tool_result`, `reply` | re:agent history | run, call_id, name, arguments / ok, code, message, effect / text |
| `history_rewritten` | reactor | entries: history was rewritten (such as by compaction) and reactor skipped past it |
| `usage_gap` | metering | source, unreported_attempts |
| `plan_limit` | a Claude Code seat | status, window, resets_at |
| `budget_exhausted`, `budget_raised` | metering | budget, spent |

Text copied from history is clipped to 4 KiB; `read` has the full text.

reactor follows each running seat with re:agent's waiting event read (no busy polling) and
turns history Entries into events from a position it saves together with the events, so a
restarted consumer neither repeats nor skips them. When a seat's process ends with Runs that
reactor never saw end, reactor reads what re:agent saved. If the Session was mid-step, the Run
in progress is `lost` and the Runs queued behind it are `cancelled`. Otherwise the latest Run's
end is taken from the saved Session.

reactor never uses the pid to tell whether a seat is alive. A dead seat's pid can still answer
`kill(pid, 0)`, as a zombie or after the kernel gives it to another process. A killed seat's
socket can also still accept a connection while the process is being torn down. So a seat is
alive only if it answers a request on its socket. A seat is gone once re:agent's lease on its
Session is released, which happens when the process holding the lease exits. A seat is sent
SIGTERM (by `stop`, `retire`, `reopen` and the idle exit) or SIGKILL (if it has not ended a
minute later) only while it still answers or still holds that lease. A pid that now belongs
to another process is never signalled.

### Metering

- re:agent counts tokens, not dollars. reactor charges what the session's running total
  (`SessionSnapshot.usage`, which covers Runs and compaction) has grown since it last read it.
  Side questions are outside that total, so `ask` charges their usage separately. Nothing is
  counted twice. If the total shrinks because a process died before saving, what was charged
  stays charged and growth from the new total is charged again.
- re:agent leaves built-in agents out of that total. reactor reads each agent's own total from
  the Session's checkpoint and charges its growth at the agent's model, so `usage` has a row for
  each model and the budget covers them all. `RunEnd.usage` and `RunEnd.cost` are re:agent's and
  cover the session's own model only.
- re:agent saves agents' totals when the session's model takes its next step and when the Run
  ends, not while that model waits for its agents. Until then their spending is not in `usage`
  and cannot set off the budget, so a Run with agents can overshoot by all they spend during one
  wait.
- Usage is priced when recorded, at the model that spent it, from `set_prices` (dollars per
  million input, cached-input and output tokens; reasoning is output). Usage of a model with no
  price is recorded with no dollars, and `UsageRow.priced` is false. It does not count towards the
  budget, so price every model that agents may use.
- Where re:agent's usage is incomplete, reactor records the gap rather than guessing:
  `UsageRow.known` is false, unreported attempts are counted, and a `usage_gap` event is
  emitted.
- `set_budget(Some(dollars))` caps priced spending across all sessions. When spending reaches
  it, reactor records `budget_exhausted`, cancels every live Run, and refuses `send`, `steer`
  and `ask` with `budget_exhausted` until the budget is raised (`budget_raised`). Usage is only
  known after each model response, so spending can overshoot the budget by the responses in
  flight.
- A Claude Code session is charged from what Claude Code reports: the usage on each model
  message as it arrives, then the turn's own totals by model when the turn ends, which also
  cover models that write no messages. So the budget can act during a long Run, and `usage`
  has a row for each model the session used, named as Claude Code names it
  (`claude-haiku-5-5`, not `haiku`); price those names. Input read from the cache is priced at
  `cached_input`. Input written to the cache is priced at 1.25 times `input`, or twice `input`
  when it is kept for an hour, which are Anthropic's rates. On a subscription the dollars are
  an estimate of what the same usage would cost by the token, not a bill.
- Only an open reactor enforces the budget. With none open, each session can spend for up to
  `config.unwatched_limit` before its seat cancels its Runs; see below. The next reactor to open
  charges what was spent.

### Processes

- Each seat runs in its own process group and outlives the consumer. reactor finds seats again
  from its registry when it reopens.
- A seat exits after `config.idle_exit` (default ten minutes) with nothing to do. re:agent's
  `serve` counts reactor's waiting event read as activity, so while reactor follows a seat it
  ends the seat itself; the seat's own timer covers the time when no reactor runs.
- Seats check whether a reactor has the folder open. Once none has for `config.unwatched_limit`
  (default one minute), a seat cancels its live Runs, queued ones included, and records
  `session_unwatched`. The session stays idle and resumable, and the next consumer finds the
  event and the cancelled Runs' `run_ended`. A consumer that restarts within the limit
  interrupts nothing. A running seat keeps the limit it was started with. A consumer that hangs
  but still has the reactor open counts as open, and reactor's own threads go on metering in it;
  one suspended as a whole also counts as open, and then nothing is metered until it continues.
- re:agent keeps at most 256 command receipts per opening. After 224 commands (messages,
  questions, steers), reactor closes and reopens the session at its next idle moment. A
  consumer that keeps a Run queued without pause past 256 commands gets re:agent's
  `resource_exhausted`.
- A seat forwards host-tool calls over `dir/host.sock`. If reactor is unreachable, the seat
  keeps the Run waiting and tries again for up to a minute, sending the same `call_id`. An
  answered call is stored and never asked again; one handed out and never answered comes back
  with `retry: true`.
- reactor never merges or pushes. It makes the worktree on the branch the consumer names and,
  when asked, removes it on retire.

### Files

`dir/reactor.db` (SQLite: sessions, labels, Runs, events, usage, agents, host-tool calls, settings),
`dir/host.sock`, `dir/lock`, `dir/logs/<session>.log` (seat stderr), `dir/worktrees/<session>`.
re:agent keeps its checkpoints in its own cache folder, in the seats' environment. A Claude
Code session has `dir/claude/<its Claude Code session ID>/` (state, history journal, lease,
the host tools' MCP configuration) and a socket `dir/<start of the session ID>.s`; Claude Code
keeps its own transcript under the user's `~/.claude`.

## Left out on purpose

Approving access to other folders, streaming reply previews, a model proxy, and any sandbox.

## Development

The toolchain is pinned to Rust 1.99.1 (`rust-toolchain.toml`), as re:agent's is. re:agent is
pinned by git revision in `Cargo.toml`.

```bash
cargo fmt --check && cargo test --locked
```

The tests run offline with no API key. They use a loopback server playing the model, real git
worktrees in temporary repositories under `/tmp` (to keep socket paths short on macOS), and real
seat processes. Consumer restarts are tested by running a test as a child consumer and killing
it.

The Claude Code tests (`tests/claude.rs`) run a stand-in for the `claude` program,
`tests/fake/claude.rs`, which speaks the parts of its command line and stream-json protocol a
seat uses, as Claude Code 2.1.357 was seen to speak them.

`tests/claude_live.rs` is the opt-in run against the real Claude Code: a host tool, guidance
during a Run, a side question, a cancel, and a stop and resume, on `haiku`. It takes under a
minute and a few cents of usage from whatever Claude Code is signed in with. Run it after
updating Claude Code:

```bash
REACTOR_LIVE=1 cargo test --test claude_live -- --ignored --no-capture
```

`tests/live.rs` is one opt-in run against a real model, and it spends real tokens: about a
tenth of a cent with `gpt-6-luna`, under a $1 budget. It needs re:agent credentials on the
machine, either an API key in the environment or `reagent login`. `cargo test` skips it. Run it
with:

```bash
REACTOR_LIVE=1 cargo test --test live -- --ignored --no-capture
```

## License

Apache License 2.0; see [LICENSE](LICENSE).
