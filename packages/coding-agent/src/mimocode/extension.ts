/**
 * extension.ts — Inline OMP `ExtensionFactory` injected by `sdk.ts` whenever
 * `memory.backend === "mimocode"`.
 *
 * Registers:
 *   1. All 5 native `epoch_*` tools (`loadMode: "essential"`).
 *   2. Native `/dream` (7-day consolidation) and `/distill` (30-day workflow distillation) commands.
 *   3. Synchronous state-root-anchored `path-guard` on `tool_call`, `user_bash`, and `user_python`.
 */
import type { ExtensionFactory } from "../extensibility/extensions";
import { deriveMimocodeProjectSlug, resolveMimocodeStateRoot } from "./backend";
import { executeDistillSweep, executeDreamSweep } from "./commands";
import { checkMainAgentToolCallGuard } from "./omp-shim/path-guard";
import { createMimocodeTools } from "./tools";

export const createMimocodeRuntimeExtension: ExtensionFactory = api => {
	const toolCtx = {
		resolveStateRoot: () => resolveMimocodeStateRoot(),
		resolveProjectSlug: (cwd: string) => deriveMimocodeProjectSlug(cwd),
		resolveSessionId: (ctxSessionId?: string) => ctxSessionId || "default",
	};

	for (const tool of createMimocodeTools(toolCtx)) {
		api.registerTool(tool);
	}

	api.registerCommand("dream", {
		description: "Run MiMo-Code 7-day project memory consolidation (/dream)",
		async handler(args, ctx) {
			const result = await executeDreamSweep({
				stateRoot: resolveMimocodeStateRoot(),
				sessionId: ctx.sessionManager.getSessionId(),
				projectId: deriveMimocodeProjectSlug(ctx.cwd),
				worktree: ctx.cwd,
				extraInstructions: args?.trim() || undefined,
			});
			const summary = result.ok
				? `[MiMo-Code /dream] ${result.code} (timeout=${result.timeoutSec}s, tools=${result.toolCalls.length}, path=${result.memoryPath})`
				: `[MiMo-Code /dream] ${result.code}: ${result.error || "unknown error"}`;
			if (ctx.hasUI) ctx.ui.notify(summary, result.ok ? "info" : "error");
			api.sendMessage({
				customType: "mimocode-dream",
				content: `${summary}\n\n${result.textOutput}`.trim(),
				display: true,
			});
		},
	});

	api.registerCommand("distill", {
		description: "Run MiMo-Code 30-day recurring workflow skill distillation (/distill)",
		async handler(args, ctx) {
			const result = await executeDistillSweep({
				stateRoot: resolveMimocodeStateRoot(),
				sessionId: ctx.sessionManager.getSessionId(),
				projectId: deriveMimocodeProjectSlug(ctx.cwd),
				worktree: ctx.cwd,
				extraInstructions: args?.trim() || undefined,
			});
			const skillSummary =
				result.publishedSkills.length > 0
					? result.publishedSkills.map(s => `${s.slug} (${s.tdaiCode})`).join(", ")
					: "0 skills";
			const summary = result.ok
				? `[MiMo-Code /distill] ${result.code} (sessions=${result.distinctSessionCount}, skills=${skillSummary})`
				: `[MiMo-Code /distill] ${result.code}: ${result.error || "unknown error"}`;
			if (ctx.hasUI) ctx.ui.notify(summary, result.ok ? "info" : "error");
			api.sendMessage({
				customType: "mimocode-distill",
				content: `${summary}\n\n${result.textOutput}`.trim(),
				display: true,
			});
		},
	});

	// Synchronous main-agent path guard covering write/edit/ast_edit/eval/bash/python/sqlite3
	api.on("tool_call", (event, ctx) => {
		const decision = checkMainAgentToolCallGuard({
			toolName: event.toolName,
			input: (event.input ?? {}) as Record<string, unknown>,
			stateRoot: resolveMimocodeStateRoot(),
			activeSessionId: ctx.sessionManager.getSessionId(),
			cwd: ctx.cwd,
		});
		if (decision.block) {
			return { block: true, reason: decision.reason };
		}
		return undefined;
	});

	// Direct `!` user_bash and `$` user_python guards targeting protected MiMo-Code state
	api.on("user_bash", (event, ctx) => {
		const decision = checkMainAgentToolCallGuard({
			toolName: "user_bash",
			input: { command: event.command },
			stateRoot: resolveMimocodeStateRoot(),
			activeSessionId: ctx.sessionManager.getSessionId(),
			cwd: event.cwd || ctx.cwd,
		});
		if (decision.block) {
			const msg = decision.reason || "PATH_GUARD_VIOLATION";
			const bytes = Buffer.byteLength(msg, "utf-8");
			return {
				result: {
					output: msg,
					exitCode: 2,
					cancelled: true,
					truncated: false,
					totalLines: 1,
					totalBytes: bytes,
					outputLines: 1,
					outputBytes: bytes,
				},
			};
		}
		return undefined;
	});

	api.on("user_python", (event, ctx) => {
		const decision = checkMainAgentToolCallGuard({
			toolName: "user_python",
			input: { code: event.code },
			stateRoot: resolveMimocodeStateRoot(),
			activeSessionId: ctx.sessionManager.getSessionId(),
			cwd: event.cwd || ctx.cwd,
		});
		if (decision.block) {
			const msg = decision.reason || "PATH_GUARD_VIOLATION";
			const bytes = Buffer.byteLength(msg, "utf-8");
			return {
				result: {
					output: msg,
					exitCode: 2,
					cancelled: true,
					truncated: false,
					totalLines: 1,
					totalBytes: bytes,
					outputLines: 1,
					outputBytes: bytes,
					displayOutputs: [],
					stdinRequested: false,
				},
			};
		}
		return undefined;
	});
};
