# pi-monitor agent bench — 2026-12-20 20:19

Model: pi default · isolated · **30/32 passed**

| scenario | mode | result | wall | reaction | requests | max ctx | notifications | failed checks |
|---|---|---|---|---|---|---|---|---|
| log-error | json | ✅ | 21s | 5.9s | 4 | 2608 | 1 |  |
| log-error | json | ✅ | 44s | 2.3s | 4 | 4856 | 1 |  |
| log-error | rpc | ✅ | 22s | 2.4s | 6 | 3512 | 1 |  |
| log-error | rpc | ✅ | 20s | 2.5s | 4 | 2985 | 1 |  |
| status-flip | json | ❌ | 22s | 6.8s | 4 | 2882 | 3 | no blocking bash wait |
| status-flip | json | ✅ | 22s | 3.1s | 7 | 3607 | 3 |  |
| status-flip | rpc | ✅ | 19s | 0.8s | 4 | 2802 | 2 |  |
| status-flip | rpc | ✅ | 19s | 1.0s | 5 | 2974 | 3 |  |
| ws-alert | json | ✅ | 15s | 1.6s | 14 | 3463 | 10 |  |
| ws-alert | json | ✅ | 15s | 1.1s | 15 | 3297 | 10 |  |
| ws-alert | rpc | ✅ | 17s | 1.5s | 13 | 3449 | 10 |  |
| ws-alert | rpc | ✅ | 17s | 1.5s | 12 | 3589 | 9 |  |
| stop-on-condition | json | ✅ | 15s | – | 8 | 3230 | 4 |  |
| stop-on-condition | json | ✅ | 20s | – | 6 | 3013 | 2 |  |
| stop-on-condition | rpc | ✅ | 21s | – | 7 | 3045 | 3 |  |
| stop-on-condition | rpc | ✅ | 14s | – | 7 | 2649 | 4 |  |
| deadline | json | ✅ | 20s | – | 4 | 2787 | 1 |  |
| deadline | json | ✅ | 18s | – | 5 | 3180 | 1 |  |
| deadline | rpc | ❌ | 120s | – | 5 | 2912 | 0 | got a timeout notice; explained the deadline; run finished in time |
| deadline | rpc | ✅ | 19s | – | 3 | 2686 | 1 |  |
| flood | json | ✅ | 11s | – | 4 | 4583 | 2 |  |
| flood | json | ✅ | 13s | – | 4 | 4866 | 2 |  |
| flood | rpc | ✅ | 41s | – | 6 | 6658 | 2 |  |
| flood | rpc | ✅ | 15s | – | 4 | 4659 | 2 |  |
| two-logs | json | ✅ | 29s | 3.0s | 6 | 3658 | 2 |  |
| two-logs | json | ✅ | 22s | 2.1s | 5 | 2963 | 2 |  |
| two-logs | rpc | ✅ | 31s | 1.4s | 6 | 3767 | 2 |  |
| two-logs | rpc | ✅ | 24s | 2.5s | 6 | 3417 | 2 |  |
| bad-command | json | ✅ | 5s | – | 3 | 2654 | 2 |  |
| bad-command | json | ✅ | 9s | – | 3 | 2588 | 2 |  |
| bad-command | rpc | ✅ | 17s | – | 3 | 2614 | 2 |  |
| bad-command | rpc | ✅ | 14s | – | 3 | 2662 | 2 |  |

Scenarios:
- **log-error** — Tail a busy log; report the error code when an ERROR line appears, then stop.
- **status-flip** — Wait for a status file to leave 'running'; report the final state and build id.
- **ws-alert** — Watch a WebSocket price feed via the ws option; report the alert id, stop.
- **stop-on-condition** — Persistent watch on an endless ticker; stop it with MonitorStop at tick 4.
- **deadline** — A watch that never prints hits a short timeout_ms; the agent explains why it ended.
- **flood** — 200k lines, unfiltered: context stays bounded and the last line still arrives.
- **two-logs** — Two monitors at once on two logs; report both error codes.
- **bad-command** — A command that does not exist: the agent reports the failure.
