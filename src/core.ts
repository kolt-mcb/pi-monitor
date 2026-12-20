/**
 * pi-monitor core — no pi imports, so it can be unit tested directly.
 *
 * A MonitorManager owns every running watch. Each watch is either:
 *   - a command: run with `bash -c` in its own process group; each stdout/stderr
 *     line is an event.
 *   - a WebSocket: each text message is an event; binary frames become a
 *     placeholder line; a message over 1 MiB or a socket close ends the watch.
 *
 * Events are batched for a short window so a burst of lines reaches the agent as
 * one notification instead of dozens. The manager calls `onEvent` with
 * ready-to-send text; the extension layer decides how to deliver it.
 */

import { spawn, type ChildProcess } from "node:child_process";
import WsClient from "ws";

export const DEFAULT_TIMEOUT_MS = 5 * 60_000;
export const MAX_TIMEOUT_MS = 30 * 60_000;
export const MAX_WS_MESSAGE_BYTES = 1024 * 1024;

export interface MonitorOptions {
	/** How long to collect lines before flushing a batch. */
	batchMs?: number;
	/**
	 * Most lines kept per batch. When a batch overflows, the first half and the
	 * most recent half are kept and the middle is counted as dropped, so the
	 * latest state is never lost.
	 */
	maxLinesPerBatch?: number;
	/** Longest line kept, in characters; longer lines are cut. */
	maxLineChars?: number;
	/** Grace period between SIGTERM and SIGKILL when stopping a command. */
	killGraceMs?: number;
}

export type MonitorSource =
	| { kind: "command"; command: string; cwd: string }
	| { kind: "ws"; url: string; protocols?: string[] };

export interface StartSpec {
	source: MonitorSource;
	description: string;
	/** Deadline in ms. Ignored when persistent. */
	timeoutMs?: number;
	/** No deadline: runs until stopped or the session ends. */
	persistent?: boolean;
}

export type MonitorEndReason = "exited" | "timeout" | "stopped" | "error" | "closed" | "shutdown";

export interface MonitorEvent {
	id: string;
	description: string;
	/** "output": a batch of lines. "end": the watch is over. */
	type: "output" | "end";
	lines: string[];
	/** Lines dropped from the middle of this batch. */
	dropped: number;
	/** When dropped > 0: index in `lines` where the gap sits. */
	gapAt?: number;
	reason?: MonitorEndReason;
	/** Human-readable detail for an end event (exit code, close code, error). */
	detail?: string;
}

export interface MonitorInfo {
	id: string;
	description: string;
	source: MonitorSource;
	startedAt: number;
	deadline?: number;
	persistent: boolean;
	eventCount: number;
}

interface Watch extends MonitorInfo {
	pending: string[];
	/** Ring buffer of the most recent lines once `pending` (the head) is full. */
	tail: string[];
	tailPos: number;
	droppedPending: number;
	flushTimer?: NodeJS.Timeout;
	deadlineTimer?: NodeJS.Timeout;
	child?: ChildProcess;
	socket?: WsClient;
	ended: boolean;
	partial: { stdout: string; stderr: string };
}

export function clampTimeout(ms: number | undefined): number {
	if (ms === undefined || !Number.isFinite(ms) || ms <= 0) return DEFAULT_TIMEOUT_MS;
	return Math.min(Math.floor(ms), MAX_TIMEOUT_MS);
}

/** Returns an error message, or undefined when the URL/protocols are acceptable. */
export function validateWs(url: string, protocols?: string[]): string | undefined {
	if (!/^[\x21-\x7e]+$/.test(url)) return "ws.url must be ASCII with no whitespace";
	let parsed: URL;
	try {
		parsed = new URL(url);
	} catch {
		return `ws.url is not a valid URL: ${url}`;
	}
	if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") return "ws.url must start with ws:// or wss://";
	if (parsed.username || parsed.password) return "ws.url must not embed credentials";
	if (protocols) {
		const token = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
		const seen = new Set<string>();
		for (const p of protocols) {
			if (!token.test(p)) return `ws.protocols: "${p}" is not a valid subprotocol token`;
			if (seen.has(p)) return `ws.protocols: duplicate "${p}"`;
			seen.add(p);
		}
	}
	return undefined;
}

export class MonitorManager {
	private watches = new Map<string, Watch>();
	private seq = 0;
	private readonly batchMs: number;
	private readonly maxLines: number;
	private readonly maxLineChars: number;
	private readonly killGraceMs: number;

	constructor(
		private readonly onEvent: (event: MonitorEvent) => void,
		opts: MonitorOptions = {},
	) {
		this.batchMs = opts.batchMs ?? 300;
		this.maxLines = opts.maxLinesPerBatch ?? 100;
		this.maxLineChars = opts.maxLineChars ?? 2000;
		this.killGraceMs = opts.killGraceMs ?? 3000;
	}

	list(): MonitorInfo[] {
		return [...this.watches.values()].map(({ id, description, source, startedAt, deadline, persistent, eventCount }) => ({
			id,
			description,
			source,
			startedAt,
			deadline,
			persistent,
			eventCount,
		}));
	}

	get size(): number {
		return this.watches.size;
	}

	start(spec: StartSpec): MonitorInfo {
		if (spec.source.kind === "ws") {
			const err = validateWs(spec.source.url, spec.source.protocols);
			if (err) throw new Error(err);
		} else if (!spec.source.command.trim()) {
			throw new Error("command must not be empty");
		}

		const id = `mon_${++this.seq}`;
		const persistent = spec.persistent === true;
		const timeoutMs = clampTimeout(spec.timeoutMs);
		const watch: Watch = {
			id,
			description: spec.description,
			source: spec.source,
			startedAt: Date.now(),
			deadline: persistent ? undefined : Date.now() + timeoutMs,
			persistent,
			eventCount: 0,
			pending: [],
			tail: [],
			tailPos: 0,
			droppedPending: 0,
			ended: false,
			partial: { stdout: "", stderr: "" },
		};
		this.watches.set(id, watch);

		if (!persistent) {
			watch.deadlineTimer = setTimeout(
				() => this.finish(watch, "timeout", `deadline of ${Math.round(timeoutMs / 1000)}s reached`),
				timeoutMs,
			);
			watch.deadlineTimer.unref?.();
		}

		if (spec.source.kind === "command") this.startCommand(watch, spec.source.command, spec.source.cwd);
		else this.startWs(watch, spec.source.url, spec.source.protocols);

		return this.list().find((w) => w.id === id)!;
	}

	/** Stop one watch. Returns false when no such watch is running. */
	stop(id: string): boolean {
		const watch = this.watches.get(id);
		if (!watch) return false;
		this.finish(watch, "stopped", "stopped on request");
		return true;
	}

	/**
	 * Last resort for process exit: SIGKILL every command's process group,
	 * synchronously. Watches are spawned detached, so without this they would
	 * outlive a pi that is killed or crashes.
	 */
	killAllSync(): void {
		for (const watch of this.watches.values()) {
			const pid = watch.child?.pid;
			if (!pid) continue;
			try {
				process.kill(-pid, "SIGKILL");
			} catch {
				/* already gone */
			}
		}
	}

	/** Stop everything, silently (no end events). Used on session shutdown. */
	stopAll(): void {
		for (const watch of [...this.watches.values()]) this.finish(watch, "shutdown", undefined, true);
	}

	// ── sources ────────────────────────────────────────────────────────────────

	private startCommand(watch: Watch, command: string, cwd: string): void {
		let child: ChildProcess;
		try {
			child = spawn("bash", ["-c", command], {
				cwd,
				detached: true, // own process group, so we can kill the whole pipeline
				stdio: ["ignore", "pipe", "pipe"],
				env: process.env,
			});
		} catch (e) {
			this.finish(watch, "error", `failed to start: ${(e as Error).message}`);
			return;
		}
		watch.child = child;

		const onData = (stream: "stdout" | "stderr") => (chunk: Buffer) => {
			if (watch.ended) return;
			const text = watch.partial[stream] + chunk.toString("utf8");
			const parts = text.split(/\r?\n/);
			watch.partial[stream] = parts.pop() ?? "";
			for (const line of parts) this.push(watch, stream === "stderr" ? `[stderr] ${line}` : line);
		};
		child.stdout?.on("data", onData("stdout"));
		child.stderr?.on("data", onData("stderr"));

		child.on("error", (e) => this.finish(watch, "error", `failed to start: ${e.message}`));
		child.on("close", (code, signal) => {
			if (watch.ended) return;
			for (const stream of ["stdout", "stderr"] as const) {
				const rest = watch.partial[stream];
				if (rest) this.push(watch, stream === "stderr" ? `[stderr] ${rest}` : rest);
				watch.partial[stream] = "";
			}
			this.finish(watch, "exited", signal ? `killed by ${signal}` : `exit code ${code}`);
		});
	}

	private startWs(watch: Watch, url: string, protocols?: string[]): void {
		let socket: WsClient;
		try {
			socket = new WsClient(url, protocols?.length ? protocols : undefined, {
				maxPayload: MAX_WS_MESSAGE_BYTES,
				handshakeTimeout: 15_000,
			});
		} catch (e) {
			this.finish(watch, "error", `could not open WebSocket: ${(e as Error).message}`);
			return;
		}
		watch.socket = socket;
		let errored: string | undefined;

		socket.on("message", (data: Buffer | ArrayBuffer | Buffer[], isBinary: boolean) => {
			if (watch.ended) return;
			const buf = Array.isArray(data) ? Buffer.concat(data) : Buffer.from(data as ArrayBuffer);
			// One text message is one event even when it spans lines.
			this.push(watch, isBinary ? `[binary frame, ${buf.length} bytes]` : buf.toString("utf8"));
		});
		socket.on("error", (err: Error & { code?: string }) => {
			if (watch.ended) return;
			if (err.code === "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH") {
				this.finish(watch, "error", "a message exceeded the 1 MiB limit; subscribe to a filtered feed if one exists");
				return;
			}
			errored = err.message || "WebSocket error";
			// Normally close follows; if the connection never opened it may not.
			setTimeout(() => {
				if (!watch.ended) this.finish(watch, "error", `could not connect: ${errored}`);
			}, 100);
		});
		socket.on("close", (code: number, reason: Buffer) => {
			if (watch.ended) return;
			const why = reason?.length ? `, reason: ${reason.toString()}` : "";
			if (errored) this.finish(watch, "error", `could not connect: ${errored}`);
			else this.finish(watch, "closed", `close code ${code}${why}`);
		});
	}

	// ── batching ───────────────────────────────────────────────────────────────

	private push(watch: Watch, line: string): void {
		const cut = line.length > this.maxLineChars ? `${line.slice(0, this.maxLineChars)}… [${line.length - this.maxLineChars} chars cut]` : line;
		const headMax = Math.ceil(this.maxLines / 2);
		const tailMax = this.maxLines - headMax;
		if (watch.pending.length < headMax) watch.pending.push(cut);
		else if (watch.tail.length < tailMax) watch.tail.push(cut);
		else if (tailMax > 0) {
			watch.tail[watch.tailPos] = cut; // overwrite the oldest tail line
			watch.tailPos = (watch.tailPos + 1) % tailMax;
			watch.droppedPending++;
		} else watch.droppedPending++;
		if (!watch.flushTimer) {
			watch.flushTimer = setTimeout(() => this.flush(watch), this.batchMs);
		}
	}

	private flush(watch: Watch): void {
		if (watch.flushTimer) clearTimeout(watch.flushTimer);
		watch.flushTimer = undefined;
		if (!watch.pending.length && !watch.droppedPending) return;
		const tail = watch.tail.slice(watch.tailPos).concat(watch.tail.slice(0, watch.tailPos));
		const lines = watch.pending.concat(tail);
		const dropped = watch.droppedPending;
		const gapAt = dropped ? watch.pending.length : undefined;
		watch.pending = [];
		watch.tail = [];
		watch.tailPos = 0;
		watch.droppedPending = 0;
		watch.eventCount += lines.length + dropped;
		this.onEvent({ id: watch.id, description: watch.description, type: "output", lines, dropped, gapAt });
	}

	private finish(watch: Watch, reason: MonitorEndReason, detail?: string, silent = false): void {
		if (watch.ended) return;
		watch.ended = true;
		this.watches.delete(watch.id);
		if (watch.deadlineTimer) clearTimeout(watch.deadlineTimer);

		if (!silent) this.flush(watch);
		else if (watch.flushTimer) clearTimeout(watch.flushTimer);

		if (watch.child && watch.child.exitCode === null && watch.child.signalCode === null) {
			this.killGroup(watch.child);
		}
		if (watch.socket) {
			const socket = watch.socket;
			try {
				if (socket.readyState === WsClient.OPEN) socket.close(1000, "monitor ended");
				else if (socket.readyState === WsClient.CONNECTING) socket.terminate();
			} catch {
				/* ignore */
			}
			// A server that never answers the close handshake would hold the
			// connection (and pi's event loop) open: cut it after a grace period.
			if (socket.readyState !== WsClient.CLOSED) {
				setTimeout(() => socket.terminate(), 1000);
			}
		}

		if (!silent) {
			this.onEvent({ id: watch.id, description: watch.description, type: "end", lines: [], dropped: 0, reason, detail });
		}
	}

	private killGroup(child: ChildProcess): void {
		const pid = child.pid;
		if (!pid) return;
		const kill = (sig: NodeJS.Signals) => {
			try {
				process.kill(-pid, sig);
			} catch {
				try {
					child.kill(sig);
				} catch {
					/* already gone */
				}
			}
		};
		kill("SIGTERM");
		const t = setTimeout(() => {
			if (child.exitCode === null && child.signalCode === null) kill("SIGKILL");
		}, this.killGraceMs);
		t.unref?.();
	}
}

/**
 * Coalesce queued events into at most one output event per monitor (plus its
 * end event), keeping the same head + tail line budget as a single batch. Used
 * when events pile up while the agent is busy, so they reach it as one message
 * instead of one model request per batch.
 */
export function mergeEvents(events: MonitorEvent[], maxLines = 100): MonitorEvent[] {
	const order: string[] = [];
	const outputs = new Map<string, MonitorEvent[]>();
	const ends = new Map<string, MonitorEvent>();
	for (const e of events) {
		if (!order.includes(e.id)) order.push(e.id);
		if (e.type === "end") ends.set(e.id, e);
		else outputs.set(e.id, [...(outputs.get(e.id) ?? []), e]);
	}
	const out: MonitorEvent[] = [];
	for (const id of order) {
		const outs = outputs.get(id);
		if (outs?.length) {
			if (outs.length === 1) out.push(outs[0]);
			else {
				const all = outs.flatMap((e) => e.lines);
				let dropped = outs.reduce((n, e) => n + e.dropped, 0);
				let lines = all;
				let gapAt: number | undefined;
				const headMax = Math.ceil(maxLines / 2);
				if (dropped || all.length > maxLines) {
					const head = all.slice(0, Math.min(headMax, all.length));
					const tail = all.length > headMax ? all.slice(Math.max(headMax, all.length - (maxLines - headMax))) : [];
					dropped += all.length - head.length - tail.length;
					lines = head.concat(tail);
					gapAt = head.length;
				}
				out.push({ id, description: outs[0].description, type: "output", lines, dropped, gapAt: dropped ? gapAt : undefined });
			}
		}
		const end = ends.get(id);
		if (end) out.push(end);
	}
	return out;
}

/** Render an event as the text the agent sees. */
export function formatEvent(e: MonitorEvent): string {
	const head = `[monitor ${e.id} · ${e.description}]`;
	if (e.type === "output") {
		if (!e.dropped) return `${head}\n${e.lines.join("\n")}`;
		const at = e.gapAt ?? e.lines.length;
		const gap = `… ${e.dropped} line(s) dropped (output is too chatty; consider filtering with grep) …`;
		return `${head}\n${[...e.lines.slice(0, at), gap, ...e.lines.slice(at)].join("\n")}`;
	}
	const why: Record<MonitorEndReason, string> = {
		exited: "The command finished",
		timeout: "The watch hit its deadline and was stopped. Start it again with Monitor if it is still needed",
		stopped: "The watch was stopped",
		error: "The watch failed",
		closed: "The WebSocket closed",
		shutdown: "The session ended",
	};
	return `${head} ended — ${why[e.reason ?? "exited"]}${e.detail ? ` (${e.detail})` : ""}.`;
}
