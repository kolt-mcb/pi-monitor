# pi-monitor

A [pi](https://github.com/earendil-works/pi) extension that gives the agent a Claude Code-style **Monitor** tool. The agent starts a background watch, keeps working, and gets each output line back as a notification. An idle agent is woken by it; a busy one gets it steered into the current run.

## Tools

| Tool | What it does |
|---|---|
| `Monitor` | Starts a watch. Pass `command` (run with `bash -c`; each stdout/stderr line is an event) **or** `ws: { url, protocols? }` (each WebSocket text message is an event). Also takes `description`, `timeout_ms` (default 5 min, max 30 min) and `persistent` (no deadline). Returns a `mon_N` id right away. |
| `MonitorStop` | Stops a watch by id. |
| `MonitorList` | Lists running watches. |

`/monitor` lists watches; `/monitor stop <id|all>` stops them. The footer shows `👁 N monitors` while any are running.

## Behaviour

- Lines arriving within 300 ms are batched into one notification. Each batch keeps at most 100 lines, and the rest are counted as dropped, which tells the agent to filter its output. Lines over 2000 characters are cut.
- A watch ends when the command exits, the socket closes, or the deadline passes. The agent gets one notice each time, and a timeout notice tells it to restart the watch if it still needs one.
- Stopping a watch kills the command's whole process group, so pipelines like `tail -F x | grep y` die too.
- WebSocket: binary frames become `[binary frame, N bytes]`, and a message over 1 MiB ends the watch. URLs must be `ws://` or `wss://`, ASCII, with no embedded credentials.
- All watches stop on session shutdown, reload, new, resume or fork.

**Not ported from Claude Code:** permission rules and the private-address block for WebSockets. pi runs `Monitor` commands with the same trust as `bash`.

## Install

```bash
pi install git:github.com/kolt-mcb/pi-monitor
```

Or try it for one session: `pi -e ./monitor.ts`.

## Develop

```bash
npm test        # unit tests (commands, deadlines, batching, WebSocket)
npm run typecheck
```
