import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "node:test";
import { MonitorManager, clampTimeout, formatEvent, validateWs, type MonitorEvent } from "../src/core";

function collect(opts = {}) {
	const events: MonitorEvent[] = [];
	let resolveEnd: (() => void) | undefined;
	const ended = new Promise<void>((r) => (resolveEnd = r));
	const m = new MonitorManager((e) => {
		events.push(e);
		if (e.type === "end") resolveEnd?.();
	}, { batchMs: 50, ...opts });
	return { m, events, ended };
}

test("command lines arrive batched, then an exit event", async () => {
	const { m, events, ended } = collect();
	m.start({ source: { kind: "command", command: "echo one; echo two; echo err >&2; sleep 0.2; echo three", cwd: process.cwd() }, description: "t" });
	await ended;
	const out = events.filter((e) => e.type === "output").flatMap((e) => e.lines);
	assert.deepEqual(out.sort(), ["[stderr] err", "one", "three", "two"].sort());
	assert.ok(events.filter((e) => e.type === "output").length >= 2, "sleep splits batches");
	const end = events.at(-1)!;
	assert.equal(end.reason, "exited");
	assert.equal(end.detail, "exit code 0");
	assert.equal(m.size, 0);
});

test("trailing line without newline is delivered", async () => {
	const { m, events, ended } = collect();
	m.start({ source: { kind: "command", command: "printf 'no newline'", cwd: process.cwd() }, description: "t" });
	await ended;
	assert.deepEqual(events[0].lines, ["no newline"]);
});

test("deadline kills the process group", async () => {
	const { m, events, ended } = collect();
	m.start({ source: { kind: "command", command: "sleep 30 | cat", cwd: process.cwd() }, description: "t", timeoutMs: 200 });
	await ended;
	assert.equal(events.at(-1)!.reason, "timeout");
	assert.match(formatEvent(events.at(-1)!), /Start it again/);
});

test("stop ends a persistent watch", async () => {
	const { m, events, ended } = collect();
	const info = m.start({ source: { kind: "command", command: "while true; do echo tick; sleep 0.05; done", cwd: process.cwd() }, description: "t", persistent: true });
	assert.equal(info.deadline, undefined);
	await new Promise((r) => setTimeout(r, 200));
	assert.ok(m.stop(info.id));
	await ended;
	assert.ok(events.some((e) => e.lines.includes("tick")));
	assert.equal(events.at(-1)!.reason, "stopped");
	assert.equal(m.stop(info.id), false);
});

test("chatty output is capped per batch", async () => {
	const { m, events, ended } = collect({ maxLinesPerBatch: 10, batchMs: 200 });
	m.start({ source: { kind: "command", command: "seq 1 500", cwd: process.cwd() }, description: "t" });
	await ended;
	const out = events.filter((e) => e.type === "output");
	const total = out.reduce((n, e) => n + e.lines.length + e.dropped, 0);
	assert.equal(total, 500);
	assert.ok(out.every((e) => e.lines.length <= 10));
	assert.match(formatEvent(out[0]), /more line\(s\) dropped/);
});

test("stopAll is silent", async () => {
	const { m, events } = collect();
	m.start({ source: { kind: "command", command: "sleep 30", cwd: process.cwd() }, description: "t" });
	m.stopAll();
	await new Promise((r) => setTimeout(r, 100));
	assert.equal(events.length, 0);
	assert.equal(m.size, 0);
});

test("ws validation", () => {
	assert.equal(validateWs("wss://example.com/feed"), undefined);
	assert.match(validateWs("http://example.com")!, /ws:\/\//);
	assert.match(validateWs("ws://u:p@example.com")!, /credentials/);
	assert.match(validateWs("ws://exa mple.com")!, /whitespace/);
	assert.match(validateWs("ws://example.com", ["a", "a"])!, /duplicate/);
	assert.match(validateWs("ws://example.com", ["a b"])!, /token/);
	assert.equal(clampTimeout(undefined), 300000);
	assert.equal(clampTimeout(99_999_999), 1800000);
});

test("websocket text and binary messages become events; close ends the watch", async () => {
	// Minimal WebSocket server on raw http upgrade (no deps).
	const { createHash } = await import("node:crypto");
	const server = createServer();
	server.on("upgrade", (req, socket) => {
		const key = req.headers["sec-websocket-key"] as string;
		const accept = createHash("sha1").update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest("base64");
		socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
		const frame = (op: number, payload: Buffer) => Buffer.concat([Buffer.from([0x80 | op, payload.length]), payload]);
		socket.write(frame(1, Buffer.from("hello\nworld")));
		socket.write(frame(2, Buffer.alloc(12)));
		const close = Buffer.alloc(2);
		close.writeUInt16BE(4001);
		setTimeout(() => socket.end(frame(8, close)), 100);
	});
	await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
	const port = (server.address() as { port: number }).port;

	const { m, events, ended } = collect();
	m.start({ source: { kind: "ws", url: `ws://127.0.0.1:${port}/` }, description: "ws" });
	await ended;
	server.close();
	const lines = events.filter((e) => e.type === "output").flatMap((e) => e.lines);
	assert.deepEqual(lines, ["hello\nworld", "[binary frame, 12 bytes]"]);
	assert.equal(events.at(-1)!.reason, "closed");
	assert.match(events.at(-1)!.detail!, /4001/);
});
