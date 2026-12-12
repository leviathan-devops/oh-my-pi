/**
 * omp-shim/actor-spawn.ts — Native in-process OMP `createAgentSession()` runner for
 * MiMo-Code's `checkpoint-writer`, `dream`, and `distill` subagents.
 *
 * ZERO `omp -p` / `agy --print` / external subprocess hacks.
 * Runs each writer inside an isolated in-process `AgentSession` with:
 *   - `Settings.isolated({ "memory.backend": "off", "autolearn.enabled": false, "tools.approvalMode": "yolo" })`
 *   - `SessionManager.inMemory(opts.cwd)` (zero session-file pollution)
 *   - `systemPrompt: () => opts.systemPromptText` (verbatim `agent/prompt/*.txt`)
 *   - `toolNames: ["read", "edit", "write", "bash", "grep", "find"]`, `restrictToolNames: true`
 *   - `disableExtensionDiscovery: true`, `enableMCP: false`, `enableLsp: false`, `enableIrc: false`
 *   - `preloadedPreparedExtensions: [createScopedSubagentGuard(opts.allowedWriteRoots)]`
 *   - Same-session Turn-2 Splitover retry preserving prompt prefix cache!
 */
import * as crypto from "node:crypto";
import type { Model } from "@oh-my-pi/pi-ai";
import { logger } from "@oh-my-pi/pi-utils";
import type { ModelRegistry } from "../../config/model-registry";
import { cfgModelRoles } from "../../config/model-settings";
import { Settings } from "../../config/settings";
import type { PreparedExtension } from "../../extensibility/extensions";
import type { AgentSession } from "../../session/agent-session";
import { SessionManager } from "../../session/session-manager";
import {
	registerNativeSessionRunner,
	type NativePromptResult,
	type NativeSessionOpenOptions,
	type NativeSubagentSession,
} from "../vendor/bridge.mjs";
import { createScopedSubagentGuard } from "./path-guard";

export interface OmpNativeHostContext {
	agentDir: string;
	settings: Settings;
	modelRegistry: ModelRegistry;
	parentSession?: AgentSession;
	parentTaskDepth?: number;
}

let activeHostContext: OmpNativeHostContext | null = null;

function resolveModelForRole(ctx: OmpNativeHostContext, role: "smol" | "task"): Model | undefined {
	const available = ctx.modelRegistry.getAvailable();
	const roles = cfgModelRoles.get(ctx.settings) as Record<string, string | undefined>;
	const desiredSpec = roles?.[role] || roles?.smol || roles?.default;
	if (desiredSpec) {
		const cleaned = desiredSpec.replace(/:(?:off|minimal|low|medium|high|xhigh)$/i, "").trim();
		const slashIdx = cleaned.indexOf("/");
		if (slashIdx > 0) {
			const provider = cleaned.slice(0, slashIdx);
			const id = cleaned.slice(slashIdx + 1);
			const exact = available.find(m => m.provider === provider && m.id === id);
			if (exact) return exact;
		}
		const byId = available.find(m => m.id === cleaned || `${m.provider}/${m.id}` === cleaned);
		if (byId) return byId;
	}
	if (ctx.parentSession?.model) return ctx.parentSession.model;
	return available[0];
}

function extractTextAndUsageFromNewMessages(
	messages: ReadonlyArray<Record<string, unknown>>,
	startIndex: number,
): { textOutput: string; cachedReadTokens: number; toolCalls: string[] } {
	const texts: string[] = [];
	let cachedReadTokens = 0;
	const seenCallIds = new Set<string>();
	const toolCalls: string[] = [];

	for (let i = startIndex; i < messages.length; i++) {
		const msg = messages[i];
		if (!msg || typeof msg !== "object") continue;
		if (msg.role === "assistant") {
			const usage = msg.usage as Record<string, unknown> | undefined;
			if (usage && typeof usage === "object") {
				const cacheRead = Number(usage.cacheRead ?? usage.cache_read_input_tokens ?? 0);
				if (Number.isFinite(cacheRead) && cacheRead > 0) cachedReadTokens += cacheRead;
			}
			const content = msg.content;
			if (Array.isArray(content)) {
				for (const blk of content) {
					if (!blk || typeof blk !== "object") continue;
					const rec = blk as Record<string, unknown>;
					if (rec.type === "text" && typeof rec.text === "string" && rec.text.trim()) {
						texts.push(rec.text.trim());
					} else if (rec.type === "toolCall") {
						const cid = String(rec.id || `${i}:${toolCalls.length}`);
						if (!seenCallIds.has(cid)) {
							seenCallIds.add(cid);
							const name = String(rec.name || "tool");
							toolCalls.push(name);
						}
					}
				}
			}
		}
	}
	return { textOutput: texts.join("\n").trim(), cachedReadTokens, toolCalls };
}

/**
 * Registers OMP's native in-process `createAgentSession()` runner into the vendored
 * MiMo-Code actor spawner so every `checkpoint-writer`, `dream`, and `distill` invocation
 * runs natively inside OMP without any external CLI subprocess.
 */
export function registerOmpNativeSessionRunner(hostCtx: OmpNativeHostContext): void {
	activeHostContext = hostCtx;
	registerNativeSessionRunner(async (opts: NativeSessionOpenOptions): Promise<NativeSubagentSession> => {
		const ctx = activeHostContext;
		if (!ctx) {
			throw new Error("OMP_MIMOCODE_HOST_CONTEXT_UNSET: no active OMP host context");
		}
		if ((ctx.parentTaskDepth ?? 0) > 0 || process.env.OMP_MIMOCODE_SUBAGENT_CHILD === "1") {
			throw new Error("OMP_MIMOCODE_RECURSION_BLOCKED: refusing to spawn MiMo-Code subagent from a child session");
		}

		const model = resolveModelForRole(ctx, opts.modelRole);
		if (!model) {
			throw new Error("OMP_MIMOCODE_NO_MODEL_AVAILABLE: modelRegistry has no authenticated model for subagent");
		}

		const childSettings = Settings.isolated(
			{
				"memory.backend": "off",
				"autolearn.enabled": false,
				"autolearn.autoContinue": false,
				"tools.approvalMode": "yolo",
			},
			{ storage: ctx.settings.getStorage() },
		);

		const childSessionId = `mimo-${opts.agentName.replace(/^epochseal-/, "")}-${crypto.randomBytes(6).toString("hex")}`;
		const sessionManager = SessionManager.inMemory(opts.cwd, undefined, { sessionId: childSessionId });

		const guardPrepared: PreparedExtension = {
			path: "<inline-mimocode-subagent-guard>",
			resolvedPath: "<inline-mimocode-subagent-guard>",
			factory: createScopedSubagentGuard(opts.allowedWriteRoots),
			error: null,
		};

		// Lazy dynamic import avoids circular load with sdk.ts
		const { createAgentSession } = await import("../../sdk");
		const prevChildFlag = process.env.OMP_MIMOCODE_SUBAGENT_CHILD;
		process.env.OMP_MIMOCODE_SUBAGENT_CHILD = "1";
		let childSession: AgentSession;
		try {
			const created = await createAgentSession({
				cwd: opts.cwd,
				agentDir: ctx.agentDir,
				settings: childSettings,
				modelRegistry: ctx.modelRegistry,
				model,
				sessionManager,
				systemPrompt: () => opts.systemPromptText,
				toolNames: ["read", "edit", "write", "bash", "grep", "find"],
				restrictToolNames: true,
				disableExtensionDiscovery: true,
				preloadedPreparedExtensions: [guardPrepared],
				enableMCP: false,
				enableLsp: false,
				enableIrc: false,
				skipPythonPreflight: true,
				skills: [],
				rules: [],
				contextFiles: [],
				noContextFiles: true,
				excludeAgentsMd: true,
				hasUI: false,
				bindProcessState: false,
				cacheWarming: "off",
				taskDepth: (ctx.parentTaskDepth ?? 0) + 1,
				agentName: opts.agentName,
				agentDisplayName: opts.agentName,
			});
			childSession = created.session;
		} finally {
			if (prevChildFlag === undefined) delete process.env.OMP_MIMOCODE_SUBAGENT_CHILD;
			else process.env.OMP_MIMOCODE_SUBAGENT_CHILD = prevChildFlag;
		}

		let closed = false;
		const modelLabel = `${model.provider}/${model.id}`;

		return {
			agentName: opts.agentName,
			modelId: modelLabel,
			sessionId: childSession.sessionId || childSessionId,
			async prompt(text: string, timeoutMs: number): Promise<NativePromptResult> {
				if (closed) {
					throw new Error("OMP_MIMOCODE_CHILD_CLOSED: cannot prompt a disposed subagent session");
				}
				const beforeCount = childSession.messages.length;
				let timer: ReturnType<typeof setTimeout> | undefined;
				const timeoutPromise = new Promise<never>((_, reject) => {
					timer = setTimeout(() => {
						const partial = extractTextAndUsageFromNewMessages(
							childSession.messages as unknown as ReadonlyArray<Record<string, unknown>>,
							beforeCount,
						);
						void childSession.abort().catch(err => {
							logger.warn("MiMo-Code subagent abort after timeout failed", { error: String(err) });
						});
						reject(
							new Error(
								`SUBAGENT_TIMEOUT_2888: ${opts.agentName} exceeded ${timeoutMs}ms (toolCalls=${partial.toolCalls.length}, lastTool=${partial.toolCalls[partial.toolCalls.length - 1] || "none"})`,
							),
						);
					}, timeoutMs);
				});
				try {
					await Promise.race([childSession.prompt(text), timeoutPromise]);
				} finally {
					if (timer) clearTimeout(timer);
				}
				const parsed = extractTextAndUsageFromNewMessages(
					childSession.messages as unknown as ReadonlyArray<Record<string, unknown>>,
					beforeCount,
				);
				return {
					stopReason: "end_turn",
					cachedReadTokens: parsed.cachedReadTokens,
					textOutput: parsed.textOutput,
					toolCalls: parsed.toolCalls,
				};
			},
			async close(): Promise<void> {
				if (closed) return;
				closed = true;
				try {
					await childSession.dispose();
				} catch (err) {
					logger.warn("MiMo-Code subagent dispose error", { agentName: opts.agentName, error: String(err) });
				}
			},
		};
	});
}
