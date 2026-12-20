/**
 * Engine benchmarks for pi-monitor — no LLM involved.
 *
 *   npx tsx bench/perf.ts            run all, print a table, write bench/results/perf.json
 *   npx tsx bench/perf.ts latency    run one by name
 *
 * Each benchmark has pass criteria, so this doubles as a stress test.
 */

import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { MonitorManager, type MonitorEvent, type StartSpec } from "../src/core";
import { fmtMs, pct, pidsMatching, sleep, startWsServer, waitFor } from "./lib";

const here = dirname(fileURLToPath(import.meta.url));
const cwd = process.cwd();

interface Result {
	name: string;
	pass: boolean;
	metrics: Record<string, string | number>;
	note?: string;
}

/** Start one watch and collect its events until it ends (or `until` resolves). */
function run(spec: StartSpec, opts: ConstructorParameters<typeof MonitorManager>[1] = {}) {
	const events: { at: number; e: MonitorEvent }[] = [];
	let done!: () => void;
	const ended = new Promise<void>((r) => (done = r));
	const m = new MonitorManager((e) => {
		events.push({ at: performance.now(), e });
		if (e.type === "end") done();
	}, opts);
	const info = m.start(spec);
	return { m, info, events, ended };
}

const lines = (events: { e: MonitorEvent }[]) => events.flatMap(({ e }) => e.lines);
const dropped = (events: { e: MonitorEvent }[]) => events.reduce((n, { e }) => n + e.dropped, 0);

const benches: Record<string, () => Promise<Result>> = {
	/** Time from a line being printed to its event reaching onEvent, at default 300 ms batching. */
	async latency() {
		const N = 40;
		const t0 = Date.now();
		const r = run({
			source: { kind: "command", command: `for i in $(seq 1 ${N}); do echo "$(date +%s%3N)"; sleep 0.15; done`, cwd },
			description: "latency",
		});
		await r.ended;
		const lat: number[] = [];
		for (const { e, at } of r.events) {
			if (e.type !== "output") continue;
			const recv = performance.timeOrigin + at;
			for (const l of e.lines) lat.push(recv - Number(l));
		}
		const p50 = pct(lat, 50);
		const p95 = pct(lat, 95);
		return {
			name: "latency",
			pass: lat.length === N && p95 < 500,
			metrics: { lines: lat.length, p50: fmtMs(p50), p95: fmtMs(p95), max: fmtMs(Math.max(...lat)), batches: r.events.length - 1, wall: fmtMs(Date.now() - t0) },
			note: "line printed → event emitted (300 ms batch window); pass if p95 < 500 ms",
		};
	},

	/** Same, with a 25 ms batch window — shows the latency floor of the pipe itself. */
	async "latency-fast"() {
		const N = 40;
		const r = run(
			{ source: { kind: "command", command: `for i in $(seq 1 ${N}); do echo "$(date +%s%3N)"; sleep 0.05; done`, cwd }, description: "latency-fast" },
			{ batchMs: 25 },
		);
		await r.ended;
		const lat: number[] = [];
		for (const { e, at } of r.events) for (const l of e.lines) lat.push(performance.timeOrigin + at - Number(l));
		return {
			name: "latency-fast",
			pass: lat.length === N && pct(lat, 95) < 100,
			metrics: { lines: lat.length, p50: fmtMs(pct(lat, 50)), p95: fmtMs(pct(lat, 95)) },
			note: "batchMs 25; pass if p95 < 100 ms",
		};
	},

	/** A million lines as fast as bash can print them: counts must add up, memory must stay bounded. */
	async throughput() {
		const N = 1_000_000;
		const rss0 = process.memoryUsage().rss;
		let peak = rss0;
		const sampler = setInterval(() => (peak = Math.max(peak, process.memoryUsage().rss)), 20);
		const t0 = performance.now();
		const r = run({ source: { kind: "command", command: `seq 1 ${N}`, cwd }, description: "throughput" });
		await r.ended;
		const ms = performance.now() - t0;
		clearInterval(sampler);
		const kept = lines(r.events).length;
		const drop = dropped(r.events);
		const batches = r.events.filter(({ e }) => e.type === "output").length;
		return {
			name: "throughput",
			pass: kept + drop === N && lines(r.events).at(-1) === String(N) && batches <= Math.ceil(ms / 300) + 2 && peak - rss0 < 200 * 1024 * 1024,
			metrics: {
				lines: N,
				wall: fmtMs(ms),
				"lines/s": Math.round(N / (ms / 1000)),
				notifications: batches,
				"kept/dropped": `${kept}/${drop}`,
				"peak RSS Δ": `${((peak - rss0) / 1024 / 1024).toFixed(1)} MiB`,
			},
			note: "every line counted; last line kept; ≤1 notification per batch window; RSS growth < 200 MiB",
		};
	},

	/** Huge lines are cut to maxLineChars, not passed through whole. */
	async "long-lines"() {
		const r = run({ source: { kind: "command", command: `for i in 1 2 3; do head -c 5000000 /dev/zero | tr '\\0' x; echo; done`, cwd }, description: "long" });
		await r.ended;
		const ls = lines(r.events);
		const maxLen = Math.max(...ls.map((l) => l.length));
		return {
			name: "long-lines",
			pass: ls.length === 3 && maxLen < 2100,
			metrics: { lines: ls.length, "input line": "5,000,000 chars", "delivered max": `${maxLen} chars` },
		};
	},

	/** 50 watches at once, 200 lines each. */
	async concurrency() {
		const W = 50;
		const L = 200;
		const got = new Map<string, number>();
		let ends = 0;
		let done!: () => void;
		const all = new Promise<void>((r) => (done = r));
		const m = new MonitorManager((e) => {
			got.set(e.id, (got.get(e.id) ?? 0) + e.lines.length + e.dropped);
			if (e.type === "end" && ++ends === W) done();
		});
		const t0 = performance.now();
		for (let i = 0; i < W; i++) m.start({ source: { kind: "command", command: `for j in $(seq 1 ${L}); do echo w${i}-$j; done; sleep 0.2`, cwd }, description: `w${i}` });
		await all;
		const ms = performance.now() - t0;
		const ok = [...got.values()].filter((n) => n === L).length;
		return { name: "concurrency", pass: ok === W && m.size === 0, metrics: { watches: W, "complete watches": ok, wall: fmtMs(ms) } };
	},

	/** Stopping kills the whole process group fast, even with SIGTERM ignored (falls back to SIGKILL). */
	async "stop-cleanup"() {
		const marker = `pimon-stop-${process.pid}`;
		const m = new MonitorManager(() => {}, { killGraceMs: 500 });
		const a = m.start({ source: { kind: "command", command: `sleep 1000 | cat; : ${marker}-a`, cwd }, description: "a" });
		const b = m.start({ source: { kind: "command", command: `bash -c 'sleep 999; : ${marker}-b' | grep x; : ${marker}-b`, cwd }, description: "b" });
		const c = m.start({ source: { kind: "command", command: `trap "" TERM; while true; do sleep 0.1; done; : ${marker}-c`, cwd }, description: "c (ignores TERM)" });
		await waitFor(() => pidsMatching(marker).length >= 3, 2000);
		const before = pidsMatching(marker).length;
		const time = async (id: string, tag: string) => {
			const t0 = performance.now();
			m.stop(id);
			await waitFor(() => pidsMatching(`${marker}-${tag}`).length === 0, 3000);
			return performance.now() - t0;
		};
		const ta = await time(a.id, "a");
		const tb = await time(b.id, "b");
		const tc = await time(c.id, "c");
		const left = pidsMatching(marker).length;
		return {
			name: "stop-cleanup",
			pass: before >= 3 && left === 0 && ta < 200 && tc < 1000,
			metrics: { "procs before": before, "procs after": left, "stop pipeline": fmtMs(ta), "stop nested": fmtMs(tb), "stop TERM-ignoring": fmtMs(tc) },
			note: "TERM-ignoring child gets SIGKILL after the grace period (500 ms here, 3 s default)",
		};
	},

	/** Deadline fires on time. */
	async deadline() {
		const t0 = performance.now();
		const r = run({ source: { kind: "command", command: "sleep 60", cwd }, description: "d", timeoutMs: 500 });
		await r.ended;
		const ms = performance.now() - t0;
		const end = r.events.at(-1)!.e;
		return { name: "deadline", pass: end.reason === "timeout" && ms >= 500 && ms < 700, metrics: { requested: "500 ms", "ended after": fmtMs(ms), reason: end.reason! } };
	},

	/** stopAll (session shutdown) leaves nothing behind. */
	async "shutdown-orphans"() {
		const marker = `pimon-shut-${process.pid}`;
		const m = new MonitorManager(() => {});
		for (let i = 0; i < 10; i++) m.start({ source: { kind: "command", command: `tail -f /dev/null | cat; : ${marker}`, cwd }, description: `s${i}` });
		await waitFor(() => pidsMatching(marker).length >= 10, 2000);
		const before = pidsMatching(marker).length;
		m.stopAll();
		await waitFor(() => pidsMatching(marker).length === 0, 4000);
		const left = pidsMatching(marker).length;
		return { name: "shutdown-orphans", pass: before >= 10 && left === 0 && m.size === 0, metrics: { "procs before": before, "procs after": left } };
	},

	/** WebSocket: 20k text messages; then a binary frame; then close. */
	async "ws-throughput"() {
		const N = 20_000;
		const { url, server } = await startWsServer((peer) => {
			for (let i = 0; i < N; i++) peer.sendText(`{"seq":${i}}`);
			peer.sendBinary(Buffer.alloc(64));
			setTimeout(() => peer.close(4000, "done"), 100);
		});
		const t0 = performance.now();
		const r = run({ source: { kind: "ws", url }, description: "ws" });
		await r.ended;
		const ms = performance.now() - t0;
		server.close();
		const kept = lines(r.events).length;
		const drop = dropped(r.events);
		const end = r.events.at(-1)!.e;
		return {
			name: "ws-throughput",
			pass: kept + drop === N + 1 && end.reason === "closed" && /4000/.test(end.detail ?? "") && lines(r.events).at(-1) === "[binary frame, 64 bytes]",
			metrics: { messages: N + 1, wall: fmtMs(ms), "msgs/s": Math.round((N + 1) / (ms / 1000)), "kept/dropped": `${kept}/${drop}`, end: end.detail ?? "" },
		};
	},

	/** A message over 1 MiB ends the watch. */
	async "ws-oversize"() {
		const { url, server } = await startWsServer((peer) => {
			peer.sendText("small");
			setTimeout(() => peer.sendText("x".repeat(1024 * 1024 + 1)), 50);
		});
		const r = run({ source: { kind: "ws", url }, description: "big" });
		await r.ended;
		server.close();
		const end = r.events.at(-1)!.e;
		return { name: "ws-oversize", pass: lines(r.events).includes("small") && end.reason === "error" && /1 MiB/.test(end.detail ?? ""), metrics: { end: end.detail ?? "" } };
	},

	/** Stopping a watch whose server ignores the close handshake still frees the TCP connection (else pi can't exit). */
	async "ws-stuck-close"() {
		let serverSaw: number | undefined;
		const { url, server } = await startWsServer((_peer, socket) => {
			const saw = () => (serverSaw ??= performance.now());
			socket.on("end", saw);
			socket.on("close", saw);
		});
		const m = new MonitorManager(() => {});
		const info = m.start({ source: { kind: "ws", url }, description: "stuck" });
		await sleep(200);
		const t0 = performance.now();
		m.stop(info.id);
		await waitFor(() => serverSaw !== undefined, 4000);
		server.close();
		const ms = serverSaw !== undefined ? serverSaw - t0 : NaN;
		return { name: "ws-stuck-close", pass: ms < 2000, metrics: { "connection freed after": fmtMs(ms) }, note: "server never answers close; client must terminate (1 s grace)" };
	},

	/** Unreachable WebSocket ends with an error instead of hanging. */
	async "ws-refused"() {
		const t0 = performance.now();
		const r = run({ source: { kind: "ws", url: "ws://127.0.0.1:1/" }, description: "refused" });
		await Promise.race([r.ended, sleep(5000)]);
		const end = r.events.at(-1)?.e;
		return { name: "ws-refused", pass: end?.type === "end" && performance.now() - t0 < 5000, metrics: { reason: end?.reason ?? "none", detail: end?.detail ?? "", after: fmtMs(performance.now() - t0) } };
	},
};

async function main() {
	const only = process.argv.slice(2);
	const names = only.length ? only : Object.keys(benches);
	const results: Result[] = [];
	for (const name of names) {
		const fn = benches[name];
		if (!fn) throw new Error(`unknown bench ${name}; have: ${Object.keys(benches).join(", ")}`);
		process.stdout.write(`▸ ${name} … `);
		let res: Result;
		try {
			res = await fn();
		} catch (e) {
			res = { name, pass: false, metrics: {}, note: `threw: ${(e as Error).stack}` };
		}
		results.push(res);
		console.log(`${res.pass ? "PASS" : "FAIL"}  ${Object.entries(res.metrics).map(([k, v]) => `${k}=${v}`).join("  ")}`);
		if (!res.pass && res.note) console.log(`    ${res.note}`);
	}
	const out = join(here, "results");
	mkdirSync(out, { recursive: true });
	writeFileSync(join(out, "perf.json"), JSON.stringify({ at: new Date().toISOString(), node: process.version, results }, null, 2));
	const failed = results.filter((r) => !r.pass).length;
	console.log(`\n${results.length - failed}/${results.length} passed`);
	process.exit(failed ? 1 : 0);
}

main();
