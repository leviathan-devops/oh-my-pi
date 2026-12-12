/**
 * tools.ts — Five native OMP MiMo-Code tools (`loadMode: "essential"`):
 *   1. `epoch_memory_search`  — FTS5 BM25 + CJK search over L1/L2/L3 via verbatim `memory/service.ts`
 *   2. `epoch_history_query`  — Verbatim trajectory query (`search`/`sessions`/`turns`/`part`) via `history/service.ts`
 *   3. `epoch_memory_status`  — Live structured status (46/46 provenance, watermark, deltas, pins, :8420 state)
 *   4. `epoch_memory_note`    — Appends scratchpad note to `notes.md` + emits 4-subscriber `MemoryEventBus`
 *   5. `epoch_task_progress`  — Writes & validates `tasks/<taskId>/progress.md` via `SubagentProgressCheckerPlugin`
 */
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { type } from "@oh-my-pi/omptype";
import type { ToolDefinition } from "../extensibility/extensions";
import { listActivePins, listPendingDeltas, openContinuityDb } from "./epochseal-kernel";
import {
	atomicWriteFileSync,
	buildMemoryEventEnvelope,
	canonicalProjectSlug,
	computeSha16,
	createProductionEventBus,
	ensureSessionTemplatesSync,
	evaluateMaintenanceCadence,
	getCheckpointWatermark,
	NOTES_TEMPLATE,
	notesPath,
	openMemoryDb,
	progressPath,
	queryHistoryService,
	runSubagentProgressCheck,
	searchMemoryService,
	setActiveProject,
	setActiveSession,
	setMemoryRoot,
	validateProgress,
	verifyProvenanceShas,
} from "./vendor/bridge.mjs";

export interface MimocodeToolContext {
	resolveStateRoot: () => string;
	resolveProjectSlug: (cwd: string) => string;
	resolveSessionId: (ctxSessionId?: string) => string;
}

const searchSchema = type({
	query: type("string").describe(
		"Search query across session checkpoint, project MEMORY.md, notes, and global memory",
	),
	"scope?": type("'all' | 'project' | 'session' | 'global'").describe("Memory scope filter (default: all)"),
	"limit?": type("number").describe("Maximum results to return (default: 8)"),
});

const historySchema = type({
	action: type("'search' | 'sessions' | 'turns' | 'part'").describe("History query mode"),
	"query?": type("string").describe("Search terms when action='search' (or optional filter when action='sessions')"),
	"session_id?": type("string").describe("Optional session ID filter"),
	"message_id?": type("string").describe(
		"Target message ID when action='turns' (defaults to latest message in session_id)",
	),
	"before?": type("number").describe("Turns before message_id when action='turns' (default: 5)"),
	"after?": type("number").describe("Turns after message_id when action='turns' (default: 5)"),
	"part_id?": type("string").describe("Exact part ID when action='part'"),
	"offset?": type("number").describe("Character offset when action='part' (default: 0)"),
	"length?": type("number").describe("Character length when action='part' (default: 4000)"),
	"tool_name?": type("string").describe("Optional tool name filter (e.g. bash, edit, read)"),
	"limit?": type("number").describe("Maximum rows to return (default: 10)"),
});

const statusSchema = type({
	"include_provenance?": type("boolean").describe("Verify 46/46 PROVENANCE.json SHA-256 hashes (default: true)"),
});

const noteSchema = type({
	title: type("string").describe("Concise note heading"),
	body: type("string").describe(
		"Durable fact, pitfall, or decision to stage in notes.md for checkpoint-writer reconciliation",
	),
	"tags?": type("string[]").describe("Optional tags"),
});

const progressSchema = type({
	task_id: type("string").describe("Task identifier (e.g. T1, W3-shims)"),
	status: type("'started' | 'in_progress' | 'done' | 'blocked'").describe("Current task status"),
	summary: type("string").describe("Concise progress summary, verified artifacts, or blocker reason"),
	"details?": type("string").describe("Optional detailed findings, paths, and exit codes"),
});

export function createMimocodeTools(toolCtx: MimocodeToolContext): ToolDefinition<any, any>[] {
	const memorySearchTool: ToolDefinition<typeof searchSchema> = {
		name: "epoch_memory_search",
		label: "Epoch Memory Search",
		description:
			"Search MiMo-Code durable memory across session checkpoints, project MEMORY.md, scratch notes, and global memory using upstream FTS5 BM25 + CJK isolation.",
		parameters: searchSchema,
		loadMode: "essential",
		async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
			const stateRoot = toolCtx.resolveStateRoot();
			const projectId = toolCtx.resolveProjectSlug(ctx.cwd);
			const sessionId = toolCtx.resolveSessionId(ctx.sessionManager.getSessionId());
			const scopeMap: Record<string, string | undefined> = {
				all: undefined,
				project: "projects",
				session: "sessions",
				global: "global",
			};
			const res = await searchMemoryService({
				root: stateRoot,
				query: params.query,
				scope: scopeMap[params.scope ?? "all"],
				project: projectId,
				conv_id: sessionId,
				limit: params.limit ?? 8,
			});
			return {
				content: [{ type: "text", text: JSON.stringify(res, null, 2) }],
				details: res,
			};
		},
	};

	const historyQueryTool: ToolDefinition<typeof historySchema> = {
		name: "epoch_history_query",
		label: "Epoch History Query",
		description:
			"Query verbatim session trajectory history (past turns, tool calls, outputs, sessions) indexed in epoch_trajectory.sqlite via upstream MiMo-Code History.Service.",
		parameters: historySchema,
		loadMode: "essential",
		async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
			const stateRoot = toolCtx.resolveStateRoot();
			const projectId = toolCtx.resolveProjectSlug(ctx.cwd);
			const sessionId = params.session_id || toolCtx.resolveSessionId(ctx.sessionManager.getSessionId());
			const lim = Math.max(1, Math.min(params.limit ?? 10, 50));

			if (params.action === "sessions") {
				setMemoryRoot(stateRoot);
				setActiveProject(projectId, ctx.cwd);
				const trajDb = openMemoryDb();
				const qFilter = (params.query ?? "").trim();
				const likePat = qFilter ? `%${qFilter.toLowerCase()}%` : "";
				const rows = trajDb
					.prepare(
						`SELECT s.id, s.project_id, s.directory, s.title, s.parent_id, s.time_created, s.time_updated,
						        (SELECT COUNT(*) FROM message m WHERE m.session_id = s.id) AS message_count
						 FROM session s
						 WHERE (? = '' OR s.project_id = ?)
						   AND (? = '' OR s.id = ?)
						   AND (? = '' OR lower(COALESCE(s.title, '')) LIKE ? OR lower(COALESCE(s.directory, '')) LIKE ? OR lower(s.id) LIKE ?)
						 ORDER BY s.time_updated DESC, s.time_created DESC
						 LIMIT ?`,
					)
					.all(
						params.session_id ? "" : projectId,
						params.session_id ? "" : projectId,
						params.session_id ?? "",
						params.session_id ?? "",
						likePat,
						likePat,
						likePat,
						likePat,
						lim,
					) as Array<Record<string, unknown>>;
				const res = {
					ok: true,
					data: {
						mode: "sessions",
						project_id: projectId,
						query: qFilter || undefined,
						count: rows.length,
						sessions: rows,
					},
				};
				return {
					content: [{ type: "text", text: JSON.stringify(res, null, 2) }],
					details: res,
				};
			}

			let targetMessageId = params.message_id?.trim() || undefined;
			if (params.action === "turns" && !targetMessageId) {
				setMemoryRoot(stateRoot);
				setActiveProject(projectId, ctx.cwd);
				const trajDb = openMemoryDb();
				const latest = trajDb
					.prepare("SELECT id FROM message WHERE session_id = ? ORDER BY time_created DESC LIMIT 1")
					.get(sessionId) as { id: string } | null;
				if (!latest?.id) {
					const emptyRes = {
						ok: false,
						code: "MISSING_MESSAGE_ID",
						data: {
							mode: "around",
							session_id: sessionId,
							messages: [],
							error: "No message_id provided and no indexed messages found for session_id.",
						},
					};
					return {
						content: [{ type: "text", text: JSON.stringify(emptyRes, null, 2) }],
						details: emptyRes,
					};
				}
				targetMessageId = latest.id;
			}

			const modeMap: Record<string, "search" | "around" | "get"> = {
				search: "search",
				turns: "around",
				part: "get",
			};
			const res = await queryHistoryService({
				root: stateRoot,
				mode: modeMap[params.action] ?? "search",
				query: params.query,
				session_id: sessionId,
				project_id: projectId,
				message_id: targetMessageId,
				before: params.before,
				after: params.after,
				part_id: params.part_id,
				offset: params.offset,
				length: params.length,
				tool_name: params.tool_name,
				limit: lim,
			});
			return {
				content: [{ type: "text", text: JSON.stringify(res, null, 2) }],
				details: res,
			};
		},
	};

	const memoryStatusTool: ToolDefinition<typeof statusSchema> = {
		name: "epoch_memory_status",
		label: "Epoch Memory Status",
		description:
			"Inspect native MiMo-Code + EpochSeal v6.3 memory health: 46/46 provenance, watermark, pending deltas, P-pins, hot facts, dream/distill cadence, and TencentDB mirror status.",
		parameters: statusSchema,
		loadMode: "essential",
		async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
			const stateRoot = toolCtx.resolveStateRoot();
			const projectId = toolCtx.resolveProjectSlug(ctx.cwd);
			const sessionId = toolCtx.resolveSessionId(ctx.sessionManager.getSessionId());
			setMemoryRoot(stateRoot);
			setActiveProject(projectId, ctx.cwd);
			setActiveSession(sessionId);
			const trajDb = openMemoryDb();
			const contDb = openContinuityDb(stateRoot);
			const wm = getCheckpointWatermark(trajDb, sessionId);
			const pending = listPendingDeltas(stateRoot, sessionId, 100);
			const pins = listActivePins(stateRoot, sessionId, 20);
			const hotRow = contDb
				.prepare("SELECT COUNT(*) AS cnt FROM hot_fact_index WHERE session_id = ?")
				.get(sessionId) as { cnt: number } | null;
			const lastSeal = contDb
				.prepare(
					"SELECT seal_id, epoch_num, checkpoint_sha16, wakeup_bytes, mode_used, tdai_status, created_at FROM epoch_seal_cards WHERE session_id = ? ORDER BY created_at DESC LIMIT 1",
				)
				.get(sessionId) as Record<string, unknown> | null;
			const cadence = await evaluateMaintenanceCadence(stateRoot);
			const provenance = params.include_provenance === false ? undefined : verifyProvenanceShas();
			const legacyDir = path.join(
				process.env.OMP_AGENT_DIR || path.join(os.homedir(), ".omp", "agent"),
				"extensions",
				"omp-epochseal-v6",
			);
			const payload = {
				ok: true,
				backend: "mimocode",
				stateRoot,
				projectId,
				sessionId,
				provenance,
				watermarkStep: wm?.last_checkpoint_step ?? 0,
				compactionCount: wm?.checkpoint_count ?? 0,
				pendingDeltas: pending.length,
				activePins: pins.length,
				hotFactsCount: hotRow?.cnt ?? 0,
				dreamDue: cadence.dreamDue,
				distillDue: cadence.distillDue,
				lastSeal: lastSeal ?? null,
				legacyExtensionPresent: fs.existsSync(legacyDir),
			};
			return {
				content: [{ type: "text", text: JSON.stringify(payload, null, 2) }],
				details: payload,
			};
		},
	};

	const memoryNoteTool: ToolDefinition<typeof noteSchema> = {
		name: "epoch_memory_note",
		label: "Epoch Memory Note",
		description:
			"Stage a durable fact, decision, or pitfall into the current session's MiMo-Code scratchpad (notes.md) and broadcast across the 4-subscriber MemoryEventBus.",
		parameters: noteSchema,
		loadMode: "essential",
		async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
			const stateRoot = toolCtx.resolveStateRoot();
			const projectId = toolCtx.resolveProjectSlug(ctx.cwd);
			const sessionId = toolCtx.resolveSessionId(ctx.sessionManager.getSessionId());
			setMemoryRoot(stateRoot);
			setActiveProject(projectId, ctx.cwd);
			setActiveSession(sessionId);
			const trajDb = openMemoryDb();
			ensureSessionTemplatesSync(stateRoot, sessionId, projectId);

			const file = notesPath(sessionId);
			const existing = fs.existsSync(file) ? fs.readFileSync(file, "utf-8") : NOTES_TEMPLATE;
			const ts = new Date().toISOString();
			const tagLine = params.tags && params.tags.length > 0 ? `\ntags: ${params.tags.join(", ")}` : "";
			const entry = `\n## [${ts}] ${params.title.trim()}${tagLine}\n${params.body.trim()}\n`;
			const nextBody = `${existing.trimEnd()}\n${entry}`;
			atomicWriteFileSync(file, nextBody);

			const wm = getCheckpointWatermark(trajDb, sessionId);
			const bus = createProductionEventBus({ memoryRoot: stateRoot, projectId });
			const busOut = await bus.emit(
				buildMemoryEventEnvelope({
					kind: "notes.appended",
					convId: sessionId,
					domainSlug: projectId,
					artifactPath: file,
					watermarkStep: wm?.last_checkpoint_step ?? 0,
					contentForHash: nextBody,
					sha16: computeSha16(nextBody),
					metadata: { title: params.title.trim() },
				}),
			);
			const res = {
				ok: true,
				notesPath: file,
				sha16: computeSha16(nextBody),
				busResults: busOut.results,
			};
			return {
				content: [{ type: "text", text: JSON.stringify(res, null, 2) }],
				details: res,
			};
		},
	};

	const taskProgressTool: ToolDefinition<typeof progressSchema> = {
		name: "epoch_task_progress",
		label: "Epoch Task Progress",
		description:
			"Write and validate task progress in MiMo-Code's `tasks/<task_id>/progress.md` and emit task lifecycle events across the 4-subscriber MemoryEventBus.",
		parameters: progressSchema,
		loadMode: "essential",
		async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
			const stateRoot = toolCtx.resolveStateRoot();
			const projectId = toolCtx.resolveProjectSlug(ctx.cwd);
			const sessionId = toolCtx.resolveSessionId(ctx.sessionManager.getSessionId());
			setMemoryRoot(stateRoot);
			setActiveProject(projectId, ctx.cwd);
			setActiveSession(sessionId);
			const trajDb = openMemoryDb();
			ensureSessionTemplatesSync(stateRoot, sessionId, projectId);

			const rawTaskId = params.task_id.trim();
			// Preserve MiMo-Code TASK_ID_RE (`^T\d+(\.\d+)*$`) casing (e.g. T1, T2.1); sanitize custom slugs safely
			const cleanTaskId = /^[tT]\d+(?:\.\d+)*$/.test(rawTaskId)
				? `T${rawTaskId.slice(1)}`
				: rawTaskId.replace(/[^A-Za-z0-9._-]+/g, "-").replace(/^[.-]+|[.-]+$/g, "") ||
					canonicalProjectSlug(rawTaskId);
			const file = progressPath(sessionId, cleanTaskId);
			fs.mkdirSync(path.dirname(file), { recursive: true });
			const body = [
				`# Task ${cleanTaskId} (${params.status})`,
				"",
				"## Status",
				`- state: ${params.status}`,
				`- updated_at: ${new Date().toISOString()}`,
				"",
				"## Summary",
				params.summary.trim(),
				...(params.details?.trim() ? ["", "## Details", params.details.trim()] : []),
				"",
			].join("\n");
			atomicWriteFileSync(file, body);

			const validationIssues = validateProgress(body, "progress.md");
			const check = await runSubagentProgressCheck({
				sessionId,
				taskId: cleanTaskId,
				actorId: `subagent:${cleanTaskId}`,
				memoryRoot: stateRoot,
				projectId,
				worktree: ctx.cwd,
			});

			const evtKind =
				params.status === "done" ? "task.done" : params.status === "blocked" ? "task.blocked" : "task.started";
			const wm = getCheckpointWatermark(trajDb, sessionId);
			const bus = createProductionEventBus({ memoryRoot: stateRoot, projectId });
			const busOut = await bus.emit(
				buildMemoryEventEnvelope({
					kind: evtKind,
					convId: sessionId,
					domainSlug: projectId,
					taskId: cleanTaskId,
					artifactPath: file,
					watermarkStep: wm?.last_checkpoint_step ?? 0,
					contentForHash: body,
					sha16: computeSha16(body),
					metadata: { status: params.status },
				}),
			);

			const res = {
				ok: true,
				taskId: cleanTaskId,
				progressPath: file,
				validationIssues,
				progressChecker: check,
				busResults: busOut.results,
			};
			return {
				content: [{ type: "text", text: JSON.stringify(res, null, 2) }],
				details: res,
			};
		},
	};

	return [memorySearchTool, historyQueryTool, memoryStatusTool, memoryNoteTool, taskProgressTool];
}
