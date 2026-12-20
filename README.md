# pi-monitor

A [pi](https://github.com/earendil-works/pi) extension that gives the agent a Claude Code-style **Monitor** tool. The agent starts a background watch, keeps working, and gets each output line back as a notification. An idle agent is woken by it; a busy one gets everything that arrived during the turn as one message at the end of that turn.

## Tools

| Tool | What it does |
|---|---|
| `Monitor` | Starts a watch. Pass `command` (run with `bash -c`; each stdout/stderr line is an event) **or** `ws: { url, protocols? }` (each WebSocket text message is an event). Also takes `description`, `timeout_ms` (default 5 min, max 30 min) and `persistent` (no deadline). Returns a `mon_N` id right away. |
| `MonitorStop` | Stops a watch by id. |
| `MonitorList` | Lists running watches. |

`/monitor` lists watches; `/monitor stop <id|all>` stops them. The footer shows `👁 N monitors` while any are running.

## Behaviour

- Lines arriving within 300 ms are batched. A batch keeps at most 100 lines: the first 50 and the **latest** 50. Lines in between are counted as dropped, and the agent is told to filter its output. Lines over 2000 characters are cut.
- While the agent is busy, events wait in an outbox and are handed over as **one** message at the next turn boundary, merged per watch with the same 100-line budget. pi feeds queued steer messages to the model one per request, so sending one message per batch would build a backlog. That backlog costs a model request per batch and keeps arriving after a watch is stopped. Events still queued from a stopped watch are discarded.
- After you press Esc, notifications no longer wake the agent. They wait until your next prompt.
- **Non-interactive runs** (`pi -p`, `--mode json`): pi normally exits as soon as the agent's turn ends. While watches are running, the extension keeps the run open and continues it with each event. Like Claude Code's `-p`, watches are capped at 10 minutes there, `persistent` included. SIGTERM/SIGHUP/SIGINT kill all watches and let pi exit.
- A watch ends when the command exits, the socket closes, or the deadline passes. The agent gets one notice each time, and a timeout notice tells it to restart the watch if it still needs one.
- Stopping a watch kills the command's whole process group, so pipelines like `tail -F x | grep y` die too.
- WebSocket (via the `ws` package pi already ships): binary frames become `[binary frame, N bytes]`, a message over 1 MiB ends the watch, and a refused connection ends it at once. Stopping sends a close frame, and the connection is cut after 1s if the server never answers, so a misbehaving server can't keep pi from exiting. URLs must be `ws://` or `wss://`, ASCII, with no embedded credentials.
- All watches stop on session shutdown, reload, new, resume or fork. Watched process groups are also killed synchronously on process exit, so they don't outlive a pi that crashes or is force-quit. `kill -9` can't be caught, though.

**Not ported from Claude Code:** permission rules and the private-address block for WebSockets. pi runs `Monitor` commands with the same trust as `bash`.

## Install

```bash
pi install git:github.com/kolt-mcb/pi-monitor
```

Or try it for one session: `pi -e ./monitor.ts`.

## Develop

```bash
npm test             # unit tests (commands, deadlines, batching, merging, WebSocket)
npm run typecheck
npm run bench        # engine benchmarks, no LLM (bench/perf.ts)
npm run bench:agent  # agent scenarios in real pi sessions (bench/agent.ts)
```

### Benchmarks

**Engine** (`bench/perf.ts`, about 10s): notification latency, throughput of a million lines, 5 MB lines, 50 concurrent watches, stop and cleanup (including a child that ignores SIGTERM), deadline accuracy, orphans after shutdown, WebSocket throughput, oversize WebSocket messages and refused connections. Each benchmark has pass criteria. Results go to `bench/results/perf.json`.

**Agent** (`bench/agent.ts`): each scenario builds a small world in a temp dir, asks the agent in a real pi session to handle it with Monitor, then checks what the agent said and did. That covers the right answer, no blocking `sleep` in bash, finishing in time, no leftover processes, and a bounded context. Every scenario runs in two modes:

- `json`: `pi -p --mode json`. This exercises the non-interactive hold-open path.
- `rpc`: `pi --mode rpc`. The idle agent is woken by notifications, as in the TUI.

| scenario | what it checks |
|---|---|
| log-error | tail a busy log; report the error code when it appears, then stop |
| status-flip | wait for a JSON status file to leave `running`; report the final state and build id |
| ws-alert | watch a WebSocket feed with the `ws` option; report the alert id, then stop |
| stop-on-condition | persistent watch on an endless ticker; `MonitorStop` at tick 4, with no leftover process |
| deadline | a silent watch hits `timeout_ms`; the agent explains why it ended and doesn't restart it |
| flood | 200k unfiltered lines; context stays bounded and the last line (the checksum) still arrives |
| two-logs | two watches at once; report both error codes |
| bad-command | a command that doesn't exist; the agent reports exit 127 |

Options: `--mode json|rpc|both`, `--runs N`, `--model provider/id`, `--full` (load your whole pi setup instead of only this extension), plus scenario names to run a subset. A failed run keeps its transcript (`run.json`) in its temp dir. The latest results are in [bench/results/agent-latest.md](bench/results/agent-latest.md).
