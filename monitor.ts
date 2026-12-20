/**
 * pi-monitor — Claude Code-style Monitor tool for pi.
 *
 * The agent starts a background watch with the Monitor tool and keeps working.
 * Each output line (or WebSocket message) comes back as a custom message that
 * wakes the agent if it is idle, or is steered into the current run if it is busy.
 *
 * Tools:
 *   Monitor       start a watch: { command } or { ws: { url, protocols? } },
 *                 plus description, timeout_ms (default 5 min, max 30 min) and
 *                 persistent (no deadline).
 *   MonitorStop   stop a watch by id.
 *   MonitorList   list running watches.
 *
 * Command:
 *   /monitor              list running watches
 *   /monitor stop <id>    stop one ("all" stops every watch)
 *
 * Watches are session-scoped: they all stop on session shutdown, reload, new,
 * resume or fork.
 */

import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";
import {
	DEFAULT_TIMEOUT_MS,
	MAX_TIMEOUT_MS,
	MonitorManager,
	formatEvent,
	type MonitorEvent,
	type MonitorInfo,
} from "./src/core";

const CUSTOM_TYPE = "monitor";
const STATUS_KEY = "monitor";

function describeInfo(m: MonitorInfo): string {
	const src = m.source.kind === "command" ? `$ ${m.source.command}` : `ws ${m.source.url}`;
	const left = m.persistent
		? "persistent"
		: `${Math.max(0, Math.round(((m.deadline ?? Date.now()) - Date.now()) / 1000))}s left`;
	return `${m.id} · ${m.description} · ${left} · ${m.eventCount} event(s)\n    ${src}`;
}

export default function (pi: ExtensionAPI) {
	let ui: ExtensionContext["ui"] | undefined;
	let hasUI = false;

	const updateStatus = () => {
		if (!hasUI || !ui) return;
		const n = manager.size;
		ui.setStatus(STATUS_KEY, n ? `👁 ${n} monitor${n === 1 ? "" : "s"}` : undefined);
	};

	const deliver = (event: MonitorEvent) => {
		// A watch the agent stopped itself needs no notice: the tool result said so.
		if (event.type === "end" && event.reason === "stopped") {
			updateStatus();
			return;
		}
		try {
			pi.sendMessage(
				{ customType: CUSTOM_TYPE, content: formatEvent(event), display: true, details: event },
				{ triggerTurn: true, deliverAs: "steer" },
			);
		} catch {
			// Session is going away; nothing to deliver to.
		}
		if (event.type === "end") updateStatus();
	};

	const manager = new MonitorManager(deliver);

	pi.registerTool({
		name: "Monitor",
		label: "Monitor",
		description:
			"Run a command in the background and receive each line it prints (stdout and stderr) as a notification, " +
			"so you can react to log entries, file changes or polled status while continuing to work. " +
			"Alternatively pass `ws` instead of `command` to open a WebSocket and receive each text message as an event. " +
			"Returns immediately with a monitor id. Lines that arrive close together are batched into one notification. " +
			`The watch ends when the command exits, the socket closes, or the deadline passes (timeout_ms: default ${DEFAULT_TIMEOUT_MS / 60000} min, max ${MAX_TIMEOUT_MS / 60000} min) — ` +
			"unless persistent is true, in which case it runs until stopped with MonitorStop or the session ends.",
		promptSnippet: "Watch a command's output or a WebSocket in the background and get notified of each event",
		promptGuidelines: [
			"Use Monitor instead of a blocking bash call or a sleep loop when waiting on something that changes over time: tailing a log for errors, polling CI or a PR, watching a directory, or following a long-running script.",
			"When using Monitor, write the command so it prints only lines worth reacting to (e.g. `tail -F app.log | grep --line-buffered -i error`, or a poll loop that prints only on state change). Every printed line becomes a notification, so use `grep --line-buffered` or `stdbuf -oL` to avoid block buffering.",
			"When a Monitor watch is no longer needed, stop it with MonitorStop.",
		],
		parameters: Type.Object({
			command: Type.Optional(
				Type.String({ description: "Shell command run with bash -c in the working directory. Each output line is an event." }),
			),
			ws: Type.Optional(
				Type.Object(
					{
						url: Type.String({ description: "ws:// or wss:// URL, ASCII, no embedded credentials" }),
						protocols: Type.Optional(Type.Array(Type.String(), { description: "WebSocket subprotocols to offer" })),
					},
					{ description: "Open a WebSocket instead of running a command. Each text message is one event." },
				),
			),
			description: Type.String({ description: "Short label for what is being watched, shown with every notification" }),
			timeout_ms: Type.Optional(
				Type.Number({ description: `Deadline in ms (default ${DEFAULT_TIMEOUT_MS}, max ${MAX_TIMEOUT_MS}). Ignored when persistent.` }),
			),
			persistent: Type.Optional(
				Type.Boolean({ description: "Run with no deadline until MonitorStop or the session ends. Default false." }),
			),
		}),

		async execute(_id, params, _signal, _onUpdate, ctx) {
			if (params.command && params.ws) throw new Error("Pass either command or ws, not both.");
			if (!params.command && !params.ws) throw new Error("Pass a command or a ws object.");

			const info = manager.start({
				source: params.command
					? { kind: "command", command: params.command, cwd: ctx.cwd }
					: { kind: "ws", url: params.ws!.url, protocols: params.ws!.protocols },
				description: params.description,
				timeoutMs: params.timeout_ms,
				persistent: params.persistent,
			});
			updateStatus();

			const until = info.persistent
				? "It runs until you call MonitorStop or the session ends."
				: `It ends in ${Math.round(((info.deadline ?? 0) - info.startedAt) / 1000)}s unless it finishes sooner.`;
			return {
				content: [
					{
						type: "text",
						text: `Started monitor ${info.id} (${info.description}). Events will arrive as notifications; you do not need to wait for them. ${until}`,
					},
				],
				details: { id: info.id },
			};
		},
	});

	pi.registerTool({
		name: "MonitorStop",
		label: "Monitor Stop",
		description: "Stop a running Monitor watch by its id (e.g. mon_1).",
		promptSnippet: "Stop a running Monitor watch",
		parameters: Type.Object({ id: Type.String({ description: "Monitor id returned by Monitor" }) }),
		async execute(_id, params) {
			if (!manager.stop(params.id)) {
				const running = manager.list().map((m) => m.id);
				throw new Error(`No running monitor ${params.id}. Running: ${running.length ? running.join(", ") : "none"}.`);
			}
			updateStatus();
			return { content: [{ type: "text", text: `Stopped monitor ${params.id}.` }], details: { id: params.id } };
		},
	});

	pi.registerTool({
		name: "MonitorList",
		label: "Monitor List",
		description: "List running Monitor watches with their ids, sources and time left.",
		parameters: Type.Object({}),
		async execute() {
			const list = manager.list();
			return {
				content: [{ type: "text", text: list.length ? list.map(describeInfo).join("\n") : "No monitors running." }],
				details: { count: list.length },
			};
		},
	});

	pi.registerCommand("monitor", {
		description: "List running monitors, or stop one: /monitor stop <id|all>",
		handler: async (args, ctx) => {
			const [verb, target] = args.trim().split(/\s+/);
			if (verb === "stop") {
				if (!target) return ctx.ui.notify("Usage: /monitor stop <id|all>", "warning");
				const ids = target === "all" ? manager.list().map((m) => m.id) : [target];
				const stopped = ids.filter((id) => manager.stop(id));
				updateStatus();
				if (!stopped.length) return ctx.ui.notify(`No running monitor ${target}`, "warning");
				ctx.ui.notify(`Stopped ${stopped.join(", ")}`, "info");
				// Tell the agent on its next turn, without waking it.
				pi.sendMessage(
					{ customType: CUSTOM_TYPE, content: `[monitor] The user stopped ${stopped.join(", ")}.`, display: false },
					{ deliverAs: "nextTurn" },
				);
				return;
			}
			const list = manager.list();
			ctx.ui.notify(list.length ? list.map(describeInfo).join("\n") : "No monitors running.", "info");
		},
	});

	pi.on("session_start", async (_event, ctx) => {
		ui = ctx.ui;
		hasUI = ctx.hasUI;
		updateStatus();
	});

	pi.on("session_shutdown", async () => {
		manager.stopAll();
		if (hasUI) ui?.setStatus(STATUS_KEY, undefined);
		ui = undefined;
	});
}
