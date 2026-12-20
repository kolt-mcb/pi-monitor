/** Shared helpers for the benchmarks: a dependency-free WebSocket server, stats, process checks. */

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { Duplex } from "node:stream";

export interface WsPeer {
	sendText(s: string): void;
	sendBinary(b: Buffer): void;
	close(code: number, reason?: string): void;
}

function frame(op: number, payload: Buffer): Buffer {
	const len = payload.length;
	let head: Buffer;
	if (len < 126) head = Buffer.from([0x80 | op, len]);
	else if (len < 65536) {
		head = Buffer.alloc(4);
		head[0] = 0x80 | op;
		head[1] = 126;
		head.writeUInt16BE(len, 2);
	} else {
		head = Buffer.alloc(10);
		head[0] = 0x80 | op;
		head[1] = 127;
		head.writeBigUInt64BE(BigInt(len), 2);
	}
	return Buffer.concat([head, payload]);
}

/** Start a WebSocket server on 127.0.0.1; `onConnect` drives each connection. */
export async function startWsServer(onConnect: (peer: WsPeer, socket: Duplex) => void): Promise<{ url: string; server: Server }> {
	const server = createServer();
	server.on("upgrade", (req, socket) => {
		const key = req.headers["sec-websocket-key"] as string;
		const accept = createHash("sha1").update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest("base64");
		const proto = (req.headers["sec-websocket-protocol"] as string | undefined)?.split(",")[0]?.trim();
		socket.write(
			`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n${proto ? `Sec-WebSocket-Protocol: ${proto}\r\n` : ""}\r\n`,
		);
		socket.on("error", () => {});
		socket.on("data", () => {}); // ignore client frames (incl. close)
		const peer: WsPeer = {
			sendText: (s) => socket.writable && socket.write(frame(1, Buffer.from(s))),
			sendBinary: (b) => socket.writable && socket.write(frame(2, b)),
			close: (code, reason = "") => {
				const p = Buffer.alloc(2 + Buffer.byteLength(reason));
				p.writeUInt16BE(code);
				p.write(reason, 2);
				if (socket.writable) socket.end(frame(8, p));
			},
		};
		onConnect(peer, socket);
	});
	await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
	const port = (server.address() as { port: number }).port;
	return { url: `ws://127.0.0.1:${port}/`, server };
}

export function pct(values: number[], p: number): number {
	if (!values.length) return NaN;
	const s = [...values].sort((a, b) => a - b);
	return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))];
}

export function fmtMs(n: number): string {
	return Number.isFinite(n) ? `${n.toFixed(n < 10 ? 1 : 0)} ms` : "–";
}

/** PIDs of processes whose command line contains `marker` (excluding pgrep itself). */
export function pidsMatching(marker: string): number[] {
	try {
		return execFileSync("pgrep", ["-f", marker], { encoding: "utf8" })
			.split("\n")
			.filter(Boolean)
			.map(Number)
			.filter((p) => p !== process.pid);
	} catch {
		return [];
	}
}

export async function waitFor(cond: () => boolean, timeoutMs: number, stepMs = 10): Promise<boolean> {
	const end = Date.now() + timeoutMs;
	while (Date.now() < end) {
		if (cond()) return true;
		await new Promise((r) => setTimeout(r, stepMs));
	}
	return cond();
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
