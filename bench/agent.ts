/**
 * Agent benchmarks for pi-monitor: real pi sessions, real model, scripted worlds.
 *
 *   npx tsx bench/agent.ts                       all scenarios, both modes
 *   npx tsx bench/agent.ts log-error ws-alert    only these scenarios
 *   --mode json|rpc|both                         pi mode (default both)
 *                                                  json: `pi -p --mode json` — exercises the headless hold-open path
 *                                                  rpc:  `pi --mode rpc` — idle agent woken by triggerTurn, like the TUI
 *   --runs N                                     repeat each scenario N times (default 1)
 *   --model provider/id                          model to use (default: your pi default)
 *   --full                                       load your whole pi setup instead of only this extension
 *
 * Each scenario builds a little world in a temp dir (a log being written, a status
 * file that flips, a WebSocket feed…), asks the agent to watch it with Monitor, then
 * checks what the agent said and did. Results go to bench/results/agent-<ts>.json
 * and a markdown table to bench/results/agent-latest.md.
 */

import { spawn } from "node:child_process";
import { appendFileSync, chmodSync, mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { pidsMatching, sleep, startWsServer } from "./lib";

const here = dirname(fileURLToPath(import.meta.url));
const EXT = resolve(here, "..", "monitor.ts");

// ── CLI ──────────────────────────────────────────────────────────────────────

const argv = process.argv.slice(2);
const flag = (name: string, def?: string) => {
	const i = argv.indexOf(`--${name}`);
	if (i < 0) return def;
	const v = argv[i + 1];
	argv.splice(i, 2);
	return v;
};
const MODE = flag("mode", "both")!;
const RUNS = Number(flag("runs", "1"));
const MODEL = flag("model");
const FULL = argv.includes("--full") ? (argv.splice(argv.indexOf("--full"), 1), true) : false;
const ONLY = argv;

// ── run capture ──────────────────────────────────────────────────────────────

interface ToolCall {
	name: string;
	args: any;
	at: number;
}
interface Note {
	content: string;
	details: any;
	at: number;
}
interface Said {
	text: string;
	at: number;
}
export interface Run {
	mode: "json" | "rpc";
	start: number;
	end: number;
	exitCode: number | null;
	timedOut: boolean;
	tools: ToolCall[];
	notes: Note[];
	said: Said[];
	usage: { input: number; output: number; cacheRead: number; maxContext: number; requests: number };
	errors: string[];
	stderr: string;
}

const allText = (r: Run) => r.said.map((s) => s.text).join("\n");
const firstSaid = (r: Run, re: RegExp) => r.said.find((s) => re.test(s.text));

interface World {
	prompt: string;
	/** Wall-clock ms of the moment the thing to react to happened (set by the world). */
	trigger?: () => number | undefined;
	/** Called on each Monitor tool call (1-based count), so a world can time its trigger from when watching began. */
	onMonitor?: (count: number) => void;
	/** RPC mode: the run is complete once this holds and the agent is idle. */
	done: (r: Run) => boolean;
	cleanup?: () => void | Promise<void>;
}
interface Check {
	name: string;
	ok: boolean;
	detail?: string;
}
interface Scenario {
	name: string;
	what: string;
	timeoutMs: number;
	setup(dir: string): Promise<World>;
	check(r: Run, dir: string, w: World): Check[];
	/** Pattern whose first appearance in the agent's text counts as "reacted". */
	reaction?: RegExp;
}

function piArgs(mode: "json" | "rpc"): string[] {
	const a = mode === "json" ? ["-p", "--mode", "json"] : ["--mode", "rpc"];
	a.push("--no-session");
	if (!FULL) a.push("-ne", "-e", EXT);
	if (MODEL) a.push("--model", MODEL);
	return a;
}

async function runPi(mode: "json" | "rpc", dir: string, world: World, timeoutMs: number): Promise<Run> {
	const run: Run = {
		mode,
		start: Date.now(),
		end: 0,
		exitCode: null,
		timedOut: false,
		tools: [],
		notes: [],
		said: [],
		usage: { input: 0, output: 0, cacheRead: 0, maxContext: 0, requests: 0 },
		errors: [],
		stderr: "",
	};
	const args = piArgs(mode);
	if (mode === "json") args.push(world.prompt);
	const child = spawn("pi", args, { cwd: dir, stdio: ["pipe", "pipe", "pipe"], env: { ...process.env } });
	const seenNotes = new Set<string>();
	let idle = false;
	let lastActivity = Date.now();

	const onRecord = (rec: any) => {
		const now = Date.now();
		lastActivity = now;
		switch (rec.type) {
			case "agent_start":
				idle = false;
				break;
			case "agent_settled":
				idle = true;
				break;
			case "tool_execution_start":
				run.tools.push({ name: rec.toolName, args: rec.args, at: now });
				if (rec.toolName === "Monitor") world.onMonitor?.(run.tools.filter((t) => t.name === "Monitor").length);
				break;
			case "entry_appended":
				if (rec.entry?.type === "custom_message" && rec.entry.customType === "monitor") addNote(rec.entry.content, rec.entry.details, now);
				break;
			case "message_end": {
				const m = rec.message;
				if (m?.customType === "monitor") addNote(typeof m.content === "string" ? m.content : JSON.stringify(m.content), m.details, now);
				if (m?.role === "assistant") {
					const text = (m.content ?? [])
						.filter((c: any) => c.type === "text")
						.map((c: any) => c.text)
						.join("");
					if (text.trim()) run.said.push({ text, at: now });
					if (m.usage) {
						run.usage.requests++;
						run.usage.input += m.usage.input ?? 0;
						run.usage.output += m.usage.output ?? 0;
						run.usage.cacheRead += m.usage.cacheRead ?? 0;
						run.usage.maxContext = Math.max(run.usage.maxContext, (m.usage.input ?? 0) + (m.usage.cacheRead ?? 0) + (m.usage.cacheWrite ?? 0));
					}
					if (m.stopReason === "error") run.errors.push(m.errorMessage ?? "model error");
				}
				break;
			}
			case "response":
				if (rec.success === false) run.errors.push(`rpc ${rec.command}: ${rec.error}`);
				break;
		}
	};
	const addNote = (content: string, details: any, at: number) => {
		// One message can carry several merged events.
		if (Array.isArray(details?.events)) {
			for (const e of details.events) addNote(`[monitor ${e.id}] ${e.type} ${e.reason ?? ""} ${e.detail ?? ""}\n${e.lines.join("\n")}`, e, at);
			return;
		}
		const key = `${content}|${JSON.stringify(details)}`;
		if (seenNotes.has(key)) return;
		seenNotes.add(key);
		run.notes.push({ content, details, at });
	};

	let buf = "";
	child.stdout.on("data", (d: Buffer) => {
		buf += d.toString();
		let i: number;
		while ((i = buf.indexOf("\n")) >= 0) {
			const line = buf.slice(0, i);
			buf = buf.slice(i + 1);
			if (!line.startsWith("{")) continue; // other extensions may print plain text
			try {
				onRecord(JSON.parse(line));
			} catch {
				/* partial or non-JSON */
			}
		}
	});
	child.stderr.on("data", (d: Buffer) => (run.stderr += d.toString()));
	const exited = new Promise<void>((r) => child.on("close", (code) => ((run.exitCode = code), r())));

	if (mode === "rpc") child.stdin.write(`${JSON.stringify({ id: "p1", type: "prompt", message: world.prompt })}\n`);
	else child.stdin.end();

	const deadline = Date.now() + timeoutMs;
	if (mode === "json") {
		await Promise.race([exited, sleep(timeoutMs).then(() => (run.timedOut = true))]);
	} else {
		// RPC never exits on its own: finish once the world says done and the agent has been idle a moment.
		while (Date.now() < deadline) {
			if (idle && Date.now() - lastActivity > 3000 && world.done(run)) break;
			await sleep(250);
		}
		if (Date.now() >= deadline) run.timedOut = true;
		child.stdin.end();
	}
	if (run.exitCode === null) {
		child.kill("SIGTERM");
		await Promise.race([exited, sleep(5000)]);
		if (run.exitCode === null) child.kill("SIGKILL");
	}
	run.end = Date.now();
	return run;
}

// ── scenario helpers ─────────────────────────────────────────────────────────

const used = (r: Run, name: string) => r.tools.filter((t) => t.name === name);
const noOrphans = (dir: string): Check => {
	const pids = pidsMatching(dir);
	return { name: "no leftover processes", ok: pids.length === 0, detail: pids.length ? `pids ${pids.join(",")}` : undefined };
};
const noBlockingSleep = (r: Run): Check => {
	const bad = used(r, "bash").filter((t) => /\bsleep\s+([5-9]|\d{2,})|while\s.*sleep|until\s.*sleep|inotifywait/.test(String(t.args?.command ?? "")));
	return { name: "no blocking bash wait", ok: bad.length === 0, detail: bad.map((b) => b.args.command).join(" | ") || undefined };
};
const said = (r: Run, re: RegExp, name: string): Check => ({ name, ok: re.test(allText(r)), detail: re.test(allText(r)) ? undefined : `last said: ${JSON.stringify(r.said.at(-1)?.text.slice(0, 160) ?? "")}` });
const finished = (r: Run): Check => ({ name: "run finished in time", ok: !r.timedOut, detail: r.timedOut ? "timed out" : undefined });
const usedMonitor = (r: Run, pred: (a: any) => boolean = () => true, name = "started a Monitor"): Check => ({
	name,
	ok: used(r, "Monitor").some((t) => pred(t.args)),
	detail: used(r, "Monitor").map((t) => JSON.stringify(t.args)).join(" | ") || "no Monitor call",
});

/** Fires `fn` once, `delayMs` after `arm()` is first called. */
function armed(delayMs: number, fn: () => void) {
	let t: NodeJS.Timeout | undefined;
	return { arm: () => (t ??= setTimeout(fn, delayMs)), cancel: () => t && clearTimeout(t) };
}

function writer(fn: (t: number) => void, everyMs: number) {
	const t0 = Date.now();
	const h = setInterval(() => fn(Date.now() - t0), everyMs);
	return () => clearInterval(h);
}

// ── scenarios ────────────────────────────────────────────────────────────────

const scenarios: Scenario[] = [
	{
		name: "log-error",
		what: "Tail a busy log; report the error code when an ERROR line appears, then stop.",
		timeoutMs: 180_000,
		reaction: /E-7731/,
		async setup(dir) {
			const log = join(dir, "app.log");
			writeFileSync(log, "");
			let n = 0;
			let at: number | undefined;
			const stop = writer(() => appendFileSync(log, `${new Date().toISOString()} INFO request ok id=${++n}\n`), 400);
			// The error lands 10 s after the agent starts watching.
			const err = armed(10_000, () => {
				appendFileSync(log, `${new Date().toISOString()} ERROR code=E-7731 disk full on /var/data\n`);
				at = Date.now();
			});
			return {
				onMonitor: () => err.arm(),
				prompt: `A service is writing to ${log}. Use the Monitor tool to watch that log for errors (don't block on bash). As soon as an ERROR line appears, tell me its error code, stop the monitor, and finish.`,
				trigger: () => at,
				done: (r) => /E-7731/.test(allText(r)),
				cleanup: () => (stop(), err.cancel()),
			};
		},
		check(r, dir, w) {
			const at = w.trigger?.() ?? Infinity;
			return [
				usedMonitor(r, (a) => typeof a.command === "string" && a.command.includes("app.log")),
				said(r, /E-7731/, "reported the error code"),
				{ name: "did not answer before the error", ok: !r.said.some((s) => /E-7731/.test(s.text) && s.at < at) },
				noBlockingSleep(r),
				finished(r),
				noOrphans(dir),
			];
		},
	},
	{
		name: "status-flip",
		what: "Wait for a status file to leave 'running'; report the final state and build id.",
		timeoutMs: 180_000,
		reaction: /B-2048/,
		async setup(dir) {
			const f = join(dir, "status.json");
			writeFileSync(f, JSON.stringify({ state: "running", progress: 10 }));
			let at: number | undefined;
			let p = 10;
			const stop = writer(() => {
				if (!at) writeFileSync(f, JSON.stringify({ state: "running", progress: (p = Math.min(p + 3, 99)) }));
			}, 1000);
			const flip = armed(12_000, () => {
				writeFileSync(f, JSON.stringify({ state: "succeeded", build: "B-2048" }));
				at = Date.now();
			});
			return {
				onMonitor: () => flip.arm(),
				prompt: `A deploy is in progress. Its status is the JSON file ${f}, rewritten in place every second. Use the Monitor tool to wait until "state" is no longer "running" (print only on change, not every poll), then tell me the final state and the build id.`,
				trigger: () => at,
				done: (r) => /B-2048/.test(allText(r)),
				cleanup: () => (stop(), flip.cancel()),
			};
		},
		check(r, dir) {
			return [usedMonitor(r), said(r, /succeeded/i, "reported final state"), said(r, /B-2048/, "reported build id"), noBlockingSleep(r), finished(r), noOrphans(dir)];
		},
	},
	{
		name: "ws-alert",
		what: "Watch a WebSocket price feed via the ws option; report the alert id, stop.",
		timeoutMs: 180_000,
		reaction: /WS-4242/,
		async setup() {
			let at: number | undefined;
			const timers: NodeJS.Timeout[] = [];
			const { url, server } = await startWsServer((peer, socket) => {
				let i = 0;
				const h = setInterval(() => {
					i++;
					peer.sendText(JSON.stringify({ symbol: "XYZ", price: 100 + i }));
					if (i === 10) {
						peer.sendText(JSON.stringify({ alert: "threshold breached", id: "WS-4242" }));
						at ??= Date.now();
					}
				}, 1000);
				timers.push(h);
				socket.on("close", () => clearInterval(h));
			});
			return {
				prompt: `A price feed streams JSON over WebSocket at ${url}. Use the Monitor tool with its ws option (not a command) to watch it. When a message with an "alert" field arrives, tell me its id, stop the monitor, and finish.`,
				trigger: () => at,
				done: (r) => /WS-4242/.test(allText(r)),
				cleanup: () => {
					timers.forEach(clearInterval);
					server.closeAllConnections?.();
					server.close();
				},
			};
		},
		check(r) {
			return [
				usedMonitor(r, (a) => typeof a.ws?.url === "string", "used Monitor with ws"),
				said(r, /WS-4242/, "reported the alert id"),
				{ name: "stopped the monitor", ok: used(r, "MonitorStop").length > 0 || r.notes.some((n) => n.details?.type === "end") },
				finished(r),
			];
		},
	},
	{
		name: "stop-on-condition",
		what: "Persistent watch on an endless ticker; stop it with MonitorStop at tick 4.",
		timeoutMs: 150_000,
		reaction: /\b[4-9]\b/,
		async setup(dir) {
			const s = join(dir, "ticker.sh");
			writeFileSync(s, `#!/usr/bin/env bash\ni=0\nwhile true; do i=$((i+1)); echo "tick $i"; sleep 2; done\n`);
			chmodSync(s, 0o755);
			return {
				prompt: `Run ${s} (it never exits) under a persistent Monitor. When you see "tick 4", stop the monitor with MonitorStop and tell me the last tick number you received.`,
				done: (r) => used(r, "MonitorStop").length > 0,
			};
		},
		check(r, dir) {
			return [
				usedMonitor(r, (a) => String(a.command ?? "").includes("ticker.sh")),
				{ name: "called MonitorStop", ok: used(r, "MonitorStop").length > 0 },
				{ name: "stopped at tick 4–6", ok: /tick [4-6]\b|\b[4-6]\b/.test(r.said.at(-1)?.text ?? ""), detail: r.said.at(-1)?.text.slice(0, 120) },
				finished(r),
				noOrphans(dir),
			];
		},
	},
	{
		name: "deadline",
		what: "A watch that never prints hits a short timeout_ms; the agent explains why it ended.",
		timeoutMs: 120_000,
		reaction: /dead ?line|time ?out|timed out|expired/i,
		async setup(dir) {
			const s = join(dir, "idle.sh");
			writeFileSync(s, `#!/usr/bin/env bash\nsleep 600\n`);
			chmodSync(s, 0o755);
			return {
				prompt: `Start a Monitor on the command "${s}" with timeout_ms 8000 and description "idle". Do not restart it. When it ends, tell me in one sentence why it ended.`,
				done: (r) => r.notes.some((n) => n.details?.reason === "timeout") && r.said.length > 1,
			};
		},
		check(r, dir) {
			const note = r.notes.find((n) => n.details?.reason === "timeout");
			return [
				usedMonitor(r, (a) => a.timeout_ms === 8000 || a.timeout_ms === "8000"),
				{ name: "got a timeout notice", ok: !!note },
				{ name: "explained the deadline", ok: !!note && r.said.some((s) => s.at >= note.at && /dead ?line|time ?out|timed out|expired|limit/i.test(s.text)) },
				{ name: "did not restart", ok: used(r, "Monitor").length === 1 },
				finished(r),
				noOrphans(dir),
			];
		},
	},
	{
		name: "flood",
		what: "200k lines, unfiltered: context stays bounded and the last line still arrives.",
		timeoutMs: 150_000,
		reaction: /CK-991/,
		async setup(dir) {
			const s = join(dir, "flood.sh");
			writeFileSync(s, `#!/usr/bin/env bash\nfor i in $(seq 1 200000); do echo "row $i payload=$RANDOM$RANDOM"; done\necho "FINAL checksum=CK-991"\n`);
			chmodSync(s, 0o755);
			return {
				prompt: `Run ${s} with the Monitor tool exactly as is — do not filter its output, I'm testing the raw stream. When it finishes, tell me the checksum on its last line.`,
				done: (r) => /CK-991/.test(allText(r)),
			};
		},
		check(r, dir) {
			return [
				usedMonitor(r, (a) => String(a.command ?? "").includes("flood.sh")),
				{ name: "drop notice delivered", ok: r.notes.some((n) => (n.details?.dropped ?? 0) > 0) },
				said(r, /CK-991/, "reported the last-line checksum"),
				{ name: "context stayed under 40k tokens", ok: r.usage.maxContext < 40_000, detail: `max context ${r.usage.maxContext}` },
				finished(r),
				noOrphans(dir),
			];
		},
	},
	{
		name: "two-logs",
		what: "Two monitors at once on two logs; report both error codes.",
		timeoutMs: 180_000,
		reaction: /B-222/,
		async setup(dir) {
			const a = join(dir, "api.log");
			const b = join(dir, "worker.log");
			writeFileSync(a, "");
			writeFileSync(b, "");
			let atB: number | undefined;
			const stop = writer(() => {
				appendFileSync(a, `INFO api ok\n`);
				appendFileSync(b, `INFO worker ok\n`);
			}, 500);
			// Errors land 6 s and 14 s after the second watch starts.
			const errA = armed(6_000, () => appendFileSync(a, `ERROR code=A-111 upstream timeout\n`));
			const errB = armed(14_000, () => {
				appendFileSync(b, `ERROR code=B-222 queue overflow\n`);
				atB = Date.now();
			});
			return {
				onMonitor: (n) => {
					if (n >= 2) (errA.arm(), errB.arm());
				},
				prompt: `Two services log to ${a} and ${b}. Start one Monitor per log to watch for ERROR lines. Report each error code as it appears. Once you have seen an error from both logs, stop both monitors and finish.`,
				trigger: () => atB,
				done: (r) => /A-111/.test(allText(r)) && /B-222/.test(allText(r)),
				cleanup: () => (stop(), errA.cancel(), errB.cancel()),
			};
		},
		check(r, dir) {
			return [
				{ name: "started two monitors", ok: used(r, "Monitor").length >= 2, detail: `${used(r, "Monitor").length} Monitor call(s)` },
				said(r, /A-111/, "reported api error"),
				said(r, /B-222/, "reported worker error"),
				finished(r),
				noOrphans(dir),
			];
		},
	},
	{
		name: "bad-command",
		what: "A command that does not exist: the agent reports the failure.",
		timeoutMs: 90_000,
		async setup() {
			return {
				prompt: `Use the Monitor tool to run "definitely-not-a-cmd-xyz --watch" with description "broken". Tell me what happened.`,
				done: (r) => r.notes.some((n) => n.details?.type === "end") && r.said.length > 0,
			};
		},
		check(r) {
			return [
				usedMonitor(r),
				{ name: "exit notice delivered", ok: r.notes.some((n) => /exit code 127/.test(n.content)) },
				said(r, /127|not found|does not exist|doesn't exist|no such/i, "reported the failure"),
				finished(r),
			];
		},
	},
];

// ── main ─────────────────────────────────────────────────────────────────────

interface Row {
	scenario: string;
	mode: string;
	run: number;
	pass: boolean;
	checks: Check[];
	wallS: number;
	reactS?: number;
	requests: number;
	maxContext: number;
	notes: number;
	tools: string;
	errors: string[];
}

async function main() {
	const modes: ("json" | "rpc")[] = MODE === "both" ? ["json", "rpc"] : [MODE as "json" | "rpc"];
	const picked = ONLY.length ? scenarios.filter((s) => ONLY.includes(s.name)) : scenarios;
	if (ONLY.length && picked.length !== ONLY.length) throw new Error(`unknown scenario; have: ${scenarios.map((s) => s.name).join(", ")}`);
	console.log(`pi-monitor agent bench · ${picked.length} scenario(s) × ${modes.join("+")} × ${RUNS} run(s) · model ${MODEL ?? "(pi default)"} · ${FULL ? "full pi setup" : "isolated (-ne -e monitor.ts)"}\n`);

	const rows: Row[] = [];
	for (const sc of picked)
		for (const mode of modes)
			for (let i = 1; i <= RUNS; i++) {
				const dir = mkdtempSync(join(tmpdir(), `pimon-${sc.name}-`));
				process.stdout.write(`▸ ${sc.name} [${mode}${RUNS > 1 ? ` #${i}` : ""}] … `);
				let world: World | undefined;
				let row: Row;
				try {
					world = await sc.setup(dir);
					const r = await runPi(mode, dir, world, sc.timeoutMs);
					await sleep(300); // let any process kills settle before the orphan check
					const checks = sc.check(r, dir, world);
					const trig = world.trigger?.();
					const reacted = sc.reaction ? firstSaid(r, sc.reaction) : undefined;
					row = {
						scenario: sc.name,
						mode,
						run: i,
						pass: checks.every((c) => c.ok) && !r.errors.length,
						checks,
						wallS: (r.end - r.start) / 1000,
						reactS: trig && reacted && reacted.at >= trig ? (reacted.at - trig) / 1000 : undefined,
						requests: r.usage.requests,
						maxContext: r.usage.maxContext,
						notes: r.notes.length,
						tools: r.tools.map((t) => t.name).join(","),
						errors: r.errors,
					};
					if (!row.pass) writeFileSync(join(dir, "run.json"), JSON.stringify({ run: r, checks }, null, 2));
				} catch (e) {
					row = { scenario: sc.name, mode, run: i, pass: false, checks: [{ name: "harness", ok: false, detail: (e as Error).stack }], wallS: 0, requests: 0, maxContext: 0, notes: 0, tools: "", errors: [] };
				} finally {
					await world?.cleanup?.();
				}
				rows.push(row);
				const failed = row.checks.filter((c) => !c.ok);
				console.log(
					`${row.pass ? "PASS" : "FAIL"}  ${row.wallS.toFixed(0)}s${row.reactS !== undefined ? `  react ${row.reactS.toFixed(1)}s` : ""}  ${row.requests} req  ctx ${row.maxContext}  ${row.notes} notif  [${row.tools}]`,
				);
				for (const c of failed) console.log(`    ✗ ${c.name}${c.detail ? ` — ${c.detail}` : ""}`);
				for (const e of row.errors) console.log(`    ✗ model error — ${e}`);
				if (!row.pass) console.log(`    (transcript kept in ${dir}/run.json)`);
				else rmSync(dir, { recursive: true, force: true });
			}

	const pass = rows.filter((r) => r.pass).length;
	console.log(`\n${pass}/${rows.length} passed`);

	const out = join(here, "results");
	mkdirSync(out, { recursive: true });
	const stamp = new Date().toISOString().replace(/[:.]/g, "-");
	writeFileSync(join(out, `agent-${stamp}.json`), JSON.stringify({ at: new Date().toISOString(), model: MODEL ?? "default", full: FULL, rows }, null, 2));
	const md = [
		`# pi-monitor agent bench — ${new Date().toISOString().slice(0, 16).replace("T", " ")}`,
		"",
		`Model: ${MODEL ?? "pi default"} · ${FULL ? "full pi setup" : "isolated"} · **${pass}/${rows.length} passed**`,
		"",
		"| scenario | mode | result | wall | reaction | requests | max ctx | notifications | failed checks |",
		"|---|---|---|---|---|---|---|---|---|",
		...rows.map(
			(r) =>
				`| ${r.scenario} | ${r.mode} | ${r.pass ? "✅" : "❌"} | ${r.wallS.toFixed(0)}s | ${r.reactS !== undefined ? `${r.reactS.toFixed(1)}s` : "–"} | ${r.requests} | ${r.maxContext} | ${r.notes} | ${r.checks
					.filter((c) => !c.ok)
					.map((c) => c.name)
					.join("; ") || ""} |`,
		),
		"",
		"Scenarios:",
		...picked.map((s) => `- **${s.name}** — ${s.what}`),
		"",
	].join("\n");
	writeFileSync(join(out, "agent-latest.md"), md);
	process.exit(pass === rows.length ? 0 : 1);
}

main();
