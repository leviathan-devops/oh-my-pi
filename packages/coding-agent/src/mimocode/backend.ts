/**
 * backend.ts — Native OMP `MemoryBackend` (`id: "mimocode"`) powered by the verbatim 46/46
 * XiaomiMiMo/MiMo-Code core + EpochSeal v6.3 kernel + OMP native in-process subagents.
 */
import * as fs from "node:fs";
import * as path from "node:path";
import { logger } from "@oh-my-pi/pi-utils";
import type {
	MemoryBackend,
	MemoryBackendSaveResult,
	MemoryBackendSearchItem,
	MemoryBackendStatus,
	MemoryPromptPreparation,
} from "../memory-backend/types";
import type { AgentSession } from "../session/agent-session";
import {
	appendDeltaToRing,
	buildWaterFillingWakeupBundle,
	clearPendingPostCompactionWakeup,
	drainPendingDeltasWithSystemOne,
	extractAndStorePinsFromPrompt,
	formatToolExecutionDelta,
	hasPendingPostCompactionWakeup,
	listActivePins,
	listPendingDeltas,
	loadMimocodeCalibration,
	markPendingPostCompactionWakeup,
	openContinuityDb,
	runAwaitedPreCompactionSeal,
} from "./epochseal-kernel";
import { registerOmpNativeSessionRunner } from "./omp-shim/actor-spawn";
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
	resolveEpochMarkdownRoot,
	searchMemoryService,
	setActiveProject,
	setActiveSession,
	setMemoryRoot,
	syncTranscriptToTrajectoryDb,
	verifyProvenanceShas,
} from "./vendor/bridge.mjs";

interface MimocodeSessionResources {
	unsubscribe: () => void;
	stateRoot: string;
	projectSlug: string;
	sessionId: string;
	pendingWakeupSessionId: string | null;
	inFlightSeal: Promise<unknown> | null;
	inFlightAgentEnd: Promise<void> | null;
	syncTimer: ReturnType<typeof setTimeout> | null;
	templatesEnsured: boolean;
	disposed: boolean;
	lastPrefilterCode: string;
	lastTdaiStatus: string;
}

const kMimocodeSessionResources = Symbol.for("omp.mimocode.sessionResources");
const TRANSCRIPT_SYNC_DEBOUNCE_MS = 750;

interface MimocodeAgentSession extends AgentSession {
	[kMimocodeSessionResources]?: MimocodeSessionResources;
}

export function deriveMimocodeProjectSlug(cwd: string): string {
	return canonicalProjectSlug(path.basename(path.resolve(cwd || process.cwd())) || "omp");
}

export function resolveMimocodeStateRoot(): string {
	return resolveEpochMarkdownRoot();
}

function ensureSessionReady(
	resources: MimocodeSessionResources | undefined,
	stateRoot: string,
	sid: string,
	projectSlug: string,
): void {
	if (resources?.templatesEnsured && resources.sessionId === sid) return;
	ensureSessionTemplatesSync(stateRoot, sid, projectSlug);
	if (resources) {
		resources.sessionId = sid;
		resources.templatesEnsured = true;
	}
}

function clearPendingSyncTimer(resources: MimocodeSessionResources | undefined): void {
	if (resources?.syncTimer) {
		clearTimeout(resources.syncTimer);
		resources.syncTimer = null;
	}
}

function scheduleDebouncedTranscriptSync(
	resources: MimocodeSessionResources,
	sid: string,
	sessionFile: string,
	worktree: string,
): void {
	if (resources.disposed || !sessionFile) return;
	clearPendingSyncTimer(resources);
	const timer = setTimeout(() => {
		resources.syncTimer = null;
		if (resources.disposed) return;
		try {
			if (fs.existsSync(sessionFile)) {
				syncTranscriptToTrajectoryDb({
					sessionId: sid,
					projectId: resources.projectSlug,
					transcriptPath: sessionFile,
					worktree,
				});
			}
		} catch (err) {
			logger.warn("MiMo-Code deferred transcript sync failed", { error: String(err) });
		}
	}, TRANSCRIPT_SYNC_DEBOUNCE_MS);
	if (typeof (timer as { unref?: () => void }).unref === "function") {
		(timer as { unref: () => void }).unref();
	}
	resources.syncTimer = timer;
}

async function runSerializedSeal<T>(
	resources: MimocodeSessionResources | undefined,
	runner: () => Promise<T>,
): Promise<T> {
	if (!resources) return await runner();
	const prior = resources.inFlightSeal;
	const nextPromise = (async () => {
		if (prior) {
			await prior.catch(err => {
				logger.warn("MiMo-Code prior serialized seal failed", { error: String(err) });
			});
		}
		return await runner();
	})();
	resources.inFlightSeal = nextPromise;
	try {
		return await nextPromise;
	} finally {
		if (resources.inFlightSeal === nextPromise) {
			resources.inFlightSeal = null;
		}
	}
}

/** Release session-owned MiMo-Code subscriptions cleanly on dispose or backend switch. */
export function releaseMimocodeSession(session: AgentSession): void {
	const owned = session as MimocodeAgentSession;
	const resources = owned[kMimocodeSessionResources];
	if (!resources) return;
	resources.disposed = true;
	clearPendingSyncTimer(resources);
	delete owned[kMimocodeSessionResources];
	try {
		resources.unsubscribe();
	} catch (err) {
		logger.warn("MiMo-Code: unsubscribe failed during release", { error: String(err) });
	}
}

export const mimocodeBackend: MemoryBackend = {
	id: "mimocode",

	start(options): void {
		if (options.taskDepth > 0 || process.env.OMP_MIMOCODE_SUBAGENT_CHILD === "1") return;
		const { session, settings, modelRegistry, agentDir } = options;
		try {
			releaseMimocodeSession(session);
			const cwd = session.sessionManager.getCwd();
			const sessionId = session.sessionId || session.sessionManager.getSessionId();
			const projectSlug = deriveMimocodeProjectSlug(cwd);
			const stateRoot = resolveMimocodeStateRoot();

			setMemoryRoot(stateRoot);
			setActiveProject(projectSlug, cwd);
			setActiveSession(sessionId);
			openMemoryDb();
			openContinuityDb(stateRoot);
			// Do NOT eagerly create blank session template dirs in start() — ephemeral probes
			// (e.g. Orca acp-listing-sessions) have 0 turns and would leave orphaned blank dirs.

			// Register OMP native in-process createAgentSession() runner for checkpoint-writer/dream/distill
			registerOmpNativeSessionRunner({
				agentDir,
				settings,
				modelRegistry,
				parentSession: session,
				parentTaskDepth: options.taskDepth,
			});

			const resources: MimocodeSessionResources = {
				unsubscribe: () => {},
				stateRoot,
				projectSlug,
				sessionId,
				pendingWakeupSessionId: null,
				inFlightSeal: null,
				inFlightAgentEnd: null,
				syncTimer: null,
				templatesEnsured: false,
				disposed: false,
				lastPrefilterCode: "IDLE",
				lastTdaiStatus: "PENDING",
			};

			const inFlightToolArgs = new Map<string, { args: unknown; intent?: string }>();
			const MAX_IN_FLIGHT_TOOLS = 128;

			const unsubscribe = session.subscribe(event => {
				if (resources.disposed) return;
				const sid = session.sessionId || session.sessionManager.getSessionId();
				if (resources.sessionId !== sid) {
					resources.sessionId = sid;
					resources.templatesEnsured = false;
				}

				if (event.type === "tool_execution_start") {
					const callId = String(event.toolCallId || "");
					if (callId) {
						if (inFlightToolArgs.size >= MAX_IN_FLIGHT_TOOLS) {
							const oldest = inFlightToolArgs.keys().next().value;
							if (oldest !== undefined) inFlightToolArgs.delete(oldest);
						}
						inFlightToolArgs.set(callId, { args: event.args, intent: event.intent });
					}
					return;
				}

				if (event.type === "tool_execution_end") {
					// Fast local WAL enriched delta append (<5ms, 0 HTTP, 0 blocking transcript sync)
					const callId = String(event.toolCallId || "");
					const started = callId ? inFlightToolArgs.get(callId) : undefined;
					if (callId) inFlightToolArgs.delete(callId);
					const summary = formatToolExecutionDelta({
						toolName: event.toolName,
						args: started?.args,
						intent: started?.intent,
						result: event.result,
						isError: event.isError,
					});
					appendDeltaToRing({
						stateRoot: resources.stateRoot,
						sessionId: sid,
						kind: `tool:${event.toolName}`,
						payload: summary,
					});
					const sessionFile = session.sessionManager.getSessionFile();
					if (sessionFile) {
						scheduleDebouncedTranscriptSync(resources, sid, sessionFile, session.sessionManager.getCwd());
					}
					return;
				}

				if (event.type === "agent_end") {
					if (resources.disposed || resources.inFlightSeal || resources.inFlightAgentEnd) return;
					const agentEndTask = (async () => {
						try {
							clearPendingSyncTimer(resources);
							const sessionFile = session.sessionManager.getSessionFile();
							if (sessionFile && fs.existsSync(sessionFile)) {
								syncTranscriptToTrajectoryDb({
									sessionId: sid,
									projectId: resources.projectSlug,
									transcriptPath: sessionFile,
									worktree: session.sessionManager.getCwd(),
								});
							}
							if (resources.disposed || resources.inFlightSeal) return;
							const pf = await drainPendingDeltasWithSystemOne({
								stateRoot: resources.stateRoot,
								sessionId: sid,
							});
							resources.lastPrefilterCode = pf.code;
							if (!pf.ok || resources.disposed) {
								if (!pf.ok) {
									logger.warn("MiMo-Code System One prefilter unavailable", {
										code: pf.code,
										detail: pf.detail,
									});
								}
								return;
							}
							const contDb = openContinuityDb(resources.stateRoot);
							const keptRow = contDb
								.prepare(
									"SELECT COUNT(*) AS cnt FROM delta_staging_ring WHERE session_id = ? AND curated = 0 AND kept = 1",
								)
								.get(sid) as { cnt: number } | null;
							if ((keptRow?.cnt ?? 0) >= 6 && !resources.inFlightSeal && !resources.disposed) {
								ensureSessionReady(resources, resources.stateRoot, sid, resources.projectSlug);
								await runSerializedSeal(resources, async () => {
									const res = await runAwaitedPreCompactionSeal({
										stateRoot: resources.stateRoot,
										sessionId: sid,
										projectId: resources.projectSlug,
										worktree: session.sessionManager.getCwd(),
										transcriptPath: session.sessionManager.getSessionFile(),
									});
									resources.lastTdaiStatus = res.tdaiStatus;
									return res;
								});
							}
						} catch (err) {
							logger.warn("MiMo-Code agent_end prefilter/seal background error", { error: String(err) });
						}
					})();
					resources.inFlightAgentEnd = agentEndTask;
					void agentEndTask.finally(() => {
						if (resources.inFlightAgentEnd === agentEndTask) {
							resources.inFlightAgentEnd = null;
						}
					});
				}
			});

			resources.unsubscribe = unsubscribe;
			(session as MimocodeAgentSession)[kMimocodeSessionResources] = resources;
		} catch (error) {
			logger.warn("MiMo-Code: backend startup failed; memory backend inert.", { error: String(error) });
		}
	},

	async buildDeveloperInstructions(
		_agentDir,
		cwd,
		_settings,
		session,
		taskDepth,
		sessionManager,
	): Promise<string | undefined> {
		if ((taskDepth ?? 0) > 0 || process.env.OMP_MIMOCODE_SUBAGENT_CHILD === "1") return undefined;
		const stateRoot = resolveMimocodeStateRoot();
		const projectSlug = deriveMimocodeProjectSlug(cwd);
		const sid = session?.sessionId || sessionManager?.getSessionId() || "bootstrap";

		const wakeup = await buildWaterFillingWakeupBundle({
			stateRoot,
			sessionId: sid,
			projectId: projectSlug,
			worktree: cwd,
		});

		const contract = [
			"## Native MiMo-Code Memory Backend (EpochSeal v6.3)",
			"- Use `epoch_memory_search` to recall durable facts across checkpoints, project MEMORY.md, notes, and global memory.",
			"- Use `epoch_history_query` to inspect verbatim past turns and tool calls in `epoch_trajectory.sqlite`.",
			"- Use `epoch_memory_note` to stage durable facts/pitfalls into `notes.md`; use `epoch_task_progress` for task progress.",
			"- Run `/dream` for 7-day project memory consolidation and `/distill` for 30-day recurring workflow skill distillation.",
			"- Never edit files inside the MiMo-Code state root directly (enforced by path-guard).",
		].join("\n");

		return `${contract}\n\n${wakeup.text}`;
	},

	async beforeAgentStartPrompt(session, promptText): Promise<MemoryPromptPreparation | undefined> {
		const resources = (session as MimocodeAgentSession)[kMimocodeSessionResources];
		const stateRoot = resources?.stateRoot || resolveMimocodeStateRoot();
		const sid = session.sessionId || session.sessionManager.getSessionId();
		const cwd = session.sessionManager.getCwd();
		const projectSlug = resources?.projectSlug || deriveMimocodeProjectSlug(cwd);
		if (promptText.trim()) {
			ensureSessionReady(resources, stateRoot, sid, projectSlug);
		}

		const pinRes = await extractAndStorePinsFromPrompt({ stateRoot, sessionId: sid, promptText });
		if (!pinRes.ok) {
			logger.warn("MiMo-Code System One pin classifier unavailable", {
				code: pinRes.code,
				detail: pinRes.detail,
			});
		}

		const wakeupPending = resources?.pendingWakeupSessionId === sid || hasPendingPostCompactionWakeup(stateRoot, sid);
		if (!wakeupPending) {
			return undefined;
		}

		const wakeup = await buildWaterFillingWakeupBundle({
			stateRoot,
			sessionId: sid,
			projectId: projectSlug,
			worktree: cwd,
		});

		return {
			context: wakeup.text,
			commit: () => {
				if (resources && resources.pendingWakeupSessionId === sid) {
					resources.pendingWakeupSessionId = null;
				}
				clearPendingPostCompactionWakeup(stateRoot, sid);
				return true;
			},
		};
	},

	async preCompactionContext(messages, _settings, session): Promise<string | undefined> {
		if (!session) return undefined;
		const resources = (session as MimocodeAgentSession)[kMimocodeSessionResources];
		const stateRoot = resources?.stateRoot || resolveMimocodeStateRoot();
		const cwd = session.sessionManager.getCwd();
		const sid = session.sessionId || session.sessionManager.getSessionId();
		const projectSlug = resources?.projectSlug || deriveMimocodeProjectSlug(cwd);
		clearPendingSyncTimer(resources);
		ensureSessionReady(resources, stateRoot, sid, projectSlug);

		const seal = await runSerializedSeal(resources, async () => {
			return await runAwaitedPreCompactionSeal({
				stateRoot,
				sessionId: sid,
				projectId: projectSlug,
				worktree: cwd,
				transcriptPath: session.sessionManager.getSessionFile(),
				messages: messages as unknown as ReadonlyArray<Record<string, unknown>>,
				bumpCompaction: true,
			});
		});

		markPendingPostCompactionWakeup(stateRoot, sid);
		if (resources) {
			resources.pendingWakeupSessionId = sid;
			resources.lastTdaiStatus = seal.tdaiStatus;
			resources.lastPrefilterCode = seal.prefilterCode;
		}

		return seal.reconstructionFrame;
	},

	async clear(_agentDir, cwd, session): Promise<void> {
		const resources = session ? (session as MimocodeAgentSession)[kMimocodeSessionResources] : undefined;
		const pendingOps: Promise<unknown>[] = [];
		if (resources) {
			resources.disposed = true;
			clearPendingSyncTimer(resources);
			if (resources.inFlightAgentEnd) pendingOps.push(resources.inFlightAgentEnd);
			if (resources.inFlightSeal) pendingOps.push(resources.inFlightSeal);
		}
		if (session) releaseMimocodeSession(session);
		if (pendingOps.length > 0) {
			await Promise.race([Promise.allSettled(pendingOps), new Promise(resolve => setTimeout(resolve, 15_000))]);
		}
		const stateRoot = resolveMimocodeStateRoot();
		const sid = session?.sessionId || session?.sessionManager.getSessionId();
		if (sid) {
			const sessDir = path.join(stateRoot, "sessions", sid);
			if (fs.existsSync(sessDir)) {
				fs.rmSync(sessDir, { recursive: true, force: true });
			}
			const contDb = openContinuityDb(stateRoot);
			contDb.prepare("DELETE FROM delta_staging_ring WHERE session_id = ?").run(sid);
			contDb.prepare("DELETE FROM active_pins WHERE session_id = ?").run(sid);
			contDb.prepare("DELETE FROM hot_fact_index WHERE session_id = ?").run(sid);
			contDb.prepare("DELETE FROM epoch_seal_cards WHERE session_id = ?").run(sid);
			clearPendingPostCompactionWakeup(stateRoot, sid);
			const projectSlug = deriveMimocodeProjectSlug(cwd);
			ensureSessionTemplatesSync(stateRoot, sid, projectSlug);
		}
	},

	async enqueue(_agentDir, cwd, session): Promise<void> {
		if (!session) return;
		const resources = (session as MimocodeAgentSession)[kMimocodeSessionResources];
		const stateRoot = resources?.stateRoot || resolveMimocodeStateRoot();
		const sid = session.sessionId || session.sessionManager.getSessionId();
		const projectSlug = resources?.projectSlug || deriveMimocodeProjectSlug(cwd);
		clearPendingSyncTimer(resources);
		ensureSessionReady(resources, stateRoot, sid, projectSlug);
		const seal = await runSerializedSeal(resources, async () => {
			return await runAwaitedPreCompactionSeal({
				stateRoot,
				sessionId: sid,
				projectId: projectSlug,
				worktree: cwd,
				transcriptPath: session.sessionManager.getSessionFile(),
				messages: session.messages as unknown as ReadonlyArray<Record<string, unknown>>,
			});
		});
		if (resources) {
			resources.lastTdaiStatus = seal.tdaiStatus;
			resources.lastPrefilterCode = seal.prefilterCode;
		}
	},

	async status({ cwd, session }): Promise<MemoryBackendStatus> {
		const stateRoot = resolveMimocodeStateRoot();
		const projectSlug = deriveMimocodeProjectSlug(cwd);
		const sid = session?.sessionId || session?.sessionManager.getSessionId() || "global";
		setMemoryRoot(stateRoot);
		const trajDb = openMemoryDb();
		const contDb = openContinuityDb(stateRoot);
		const wm = getCheckpointWatermark(trajDb, sid);
		const pending = listPendingDeltas(stateRoot, sid, 200);
		const pins = listActivePins(stateRoot, sid, 50);
		const hotRow = contDb.prepare("SELECT COUNT(*) AS cnt FROM hot_fact_index WHERE session_id = ?").get(sid) as {
			cnt: number;
		} | null;
		const lastSeal = contDb
			.prepare(
				"SELECT seal_id, mode_used, tdai_status FROM epoch_seal_cards WHERE session_id = ? ORDER BY created_at DESC LIMIT 1",
			)
			.get(sid) as { seal_id: string; mode_used: string; tdai_status: string } | null;
		const prov = verifyProvenanceShas();

		return {
			backend: "mimocode",
			active: true,
			writable: true,
			searchable: true,
			scope: projectSlug,
			workingCount: pending.length,
			episodicCount: hotRow?.cnt ?? 0,
			tripleCount: pins.length,
			database: path.join(stateRoot, ".db", "epoch_trajectory.sqlite"),
			lastMemory: lastSeal ? `${lastSeal.seal_id} (${lastSeal.mode_used}, tdai=${lastSeal.tdai_status})` : "none",
			message: `MiMo-Code 46/46 provenance=${prov.checked}/${prov.total} (${prov.ok ? "OK" : "DRIFT"}); watermark=${wm?.last_checkpoint_step ?? 0}; checkpoints=${wm?.checkpoint_count ?? 0}; pendingDeltas=${pending.length}`,
		};
	},

	async search({ cwd, session }, query, options) {
		if (options?.signal?.aborted) {
			return { backend: "mimocode", query, count: 0, items: [], message: "Search aborted." };
		}
		const stateRoot = resolveMimocodeStateRoot();
		const projectSlug = deriveMimocodeProjectSlug(cwd);
		const sid = session?.sessionId || session?.sessionManager.getSessionId();
		const res = await searchMemoryService({
			root: stateRoot,
			query,
			project: projectSlug,
			conv_id: sid,
			limit: options?.limit ?? 10,
		});
		const items: MemoryBackendSearchItem[] = res.hits.map(hit => ({
			id: hit.path,
			content: hit.snippet,
			source: `${hit.scope}:${hit.path}`,
			score: hit.score,
		}));
		return {
			backend: "mimocode",
			query,
			count: items.length,
			items,
		};
	},

	async save({ cwd, session }, input): Promise<MemoryBackendSaveResult> {
		const stateRoot = resolveMimocodeStateRoot();
		const projectSlug = deriveMimocodeProjectSlug(cwd);
		const sid = session?.sessionId || session?.sessionManager.getSessionId() || "global";
		setMemoryRoot(stateRoot);
		setActiveProject(projectSlug, cwd);
		setActiveSession(sid);
		const trajDb = openMemoryDb();
		ensureSessionTemplatesSync(stateRoot, sid, projectSlug);

		const file = notesPath(sid);
		const existing = fs.existsSync(file) ? fs.readFileSync(file, "utf-8") : NOTES_TEMPLATE;
		const title = (input.context || input.source || "Saved note").trim().slice(0, 80);
		const nextBody = `${existing.trimEnd()}\n\n## [${new Date().toISOString()}] ${title}\n${input.content.trim()}\n`;
		atomicWriteFileSync(file, nextBody);

		const bus = createProductionEventBus({ memoryRoot: stateRoot, projectId: projectSlug });
		const wm = getCheckpointWatermark(trajDb, sid);
		const busOut = await bus.emit(
			buildMemoryEventEnvelope({
				kind: "notes.appended",
				convId: sid,
				domainSlug: projectSlug,
				artifactPath: file,
				watermarkStep: wm?.last_checkpoint_step ?? 0,
				contentForHash: nextBody,
				sha16: computeSha16(nextBody),
			}),
		);
		const tdaiRes = busOut.results.find(r => r.subscriberId === "tencentdb-tdai-mirror");
		return {
			backend: "mimocode",
			stored: 1,
			ids: [computeSha16(nextBody)],
			message: `Saved to notes.md (tdai=${tdaiRes?.code ?? "unknown"})`,
		};
	},

	async stats(_agentDir, cwd, session): Promise<string> {
		const stateRoot = resolveMimocodeStateRoot();
		const projectSlug = deriveMimocodeProjectSlug(cwd);
		const sid = session?.sessionId || session?.sessionManager.getSessionId() || "global";
		setMemoryRoot(stateRoot);
		const trajDb = openMemoryDb();
		const contDb = openContinuityDb(stateRoot);
		const memCount =
			(trajDb.prepare("SELECT COUNT(*) AS cnt FROM memory_fts").get() as { cnt: number } | null)?.cnt ?? 0;
		const histCount =
			(trajDb.prepare("SELECT COUNT(*) AS cnt FROM history_fts").get() as { cnt: number } | null)?.cnt ?? 0;
		const genCount =
			(
				trajDb.prepare("SELECT COUNT(*) AS cnt FROM history_fts WHERE tool_name = 'generic'").get() as {
					cnt: number;
				} | null
			)?.cnt ?? 0;
		const sealCount =
			(
				contDb.prepare("SELECT COUNT(*) AS cnt FROM epoch_seal_cards WHERE session_id = ?").get(sid) as {
					cnt: number;
				} | null
			)?.cnt ?? 0;
		const cadence = await evaluateMaintenanceCadence(stateRoot);
		return [
			"# MiMo-Code Memory Stats (EpochSeal v6.3)",
			"",
			`- State Root: \`${stateRoot}\``,
			`- Project Slug: \`${projectSlug}\``,
			`- Indexed Memory Docs (\`memory_fts\`): ${memCount}`,
			`- Indexed Trajectory Rows (\`history_fts\`): ${histCount} (generic tool rows: ${genCount})`,
			`- Session Seal Cards: ${sealCount}`,
			`- Maintenance Cadence: dreamDue=${cadence.dreamDue}, distillDue=${cadence.distillDue}`,
		].join("\n");
	},

	async diagnose(_agentDir, cwd, session): Promise<string> {
		const stateRoot = resolveMimocodeStateRoot();
		const prov = verifyProvenanceShas();
		const cal = loadMimocodeCalibration();
		const resources = session ? (session as MimocodeAgentSession)[kMimocodeSessionResources] : undefined;
		const cadence = await evaluateMaintenanceCadence(stateRoot);
		const calSummary =
			cal.ok && cal.artifact
				? `CALIBRATED_LIVE (deltaMinP=${cal.artifact.gates.delta_worthiness.actThreshold.toFixed(4)} sep=${cal.artifact.gates.delta_worthiness.holdout_sep.toFixed(4)}; pinMinP=${cal.artifact.gates.pin_worthiness.actThreshold.toFixed(4)} sep=${cal.artifact.gates.pin_worthiness.holdout_sep.toFixed(4)})`
				: `${cal.code}: ${cal.detail}`;
		return [
			"# MiMo-Code Memory Diagnostics",
			"",
			`- State Root: \`${stateRoot}\``,
			`- Verbatim Upstream Provenance: ${prov.checked}/${prov.total} (${prov.ok ? "OK" : `MISMATCH: ${prov.mismatches.join(", ")}`})`,
			`- System One (:8090) Calibration: ${calSummary}`,
			`- Last System One Prefilter: ${resources?.lastPrefilterCode ?? "IDLE"}`,
			`- Last TencentDB (:8420) Mirror: ${resources?.lastTdaiStatus ?? "PENDING"}`,
			`- Auto-Dream (7d) Due: ${cadence.dreamDue}`,
			`- Auto-Distill (30d) Due: ${cadence.distillDue}`,
			`- Project Scope: ${deriveMimocodeProjectSlug(cwd)}`,
		].join("\n");
	},

	async queuePreview({ cwd, session }): Promise<string> {
		const stateRoot = resolveMimocodeStateRoot();
		const sid = session?.sessionId || session?.sessionManager.getSessionId() || "global";
		const pending = listPendingDeltas(stateRoot, sid, 30);
		if (pending.length === 0) return `No pending MiMo-Code deltas for ${deriveMimocodeProjectSlug(cwd)}.`;
		return [
			`# Pending MiMo-Code Deltas (${pending.length})`,
			"",
			...pending.map(
				d =>
					`- #${d.seq} \`${d.kind}\` (p=${d.p_score === null ? "unscored" : d.p_score.toFixed(2)}, kept=${d.kept}): ${d.payload.slice(0, 140)}`,
			),
		].join("\n");
	},
};
