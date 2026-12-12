/**
 * omp-shim/path-guard.ts — State-root-anchored main-agent memory protection &
 * mechanical scoped subagent guard (`createScopedSubagentGuard`).
 *
 * Security invariants:
 *   1. Resolves symlinks via `fs.realpathSync` walking up to the nearest existing ancestor
 *      so symlink escapes (`/tmp/link -> ~/.omp/memory/mimocode/...`) and `../` traversals
 *      are caught even for non-existent leaf files.
 *   2. Main agent CANNOT directly mutate protected state inside `resolvedStateRoot` via
 *      `write`, `edit`, `ast_edit`, `apply_patch`, `eval`, `bash`, `user_bash`, `user_python`,
 *      shell redirections, `tee`, `cp`, `mv`, `rm`, `sed -i`, `perl -i`, `bash -c`, `sh -c`,
 *      `python -c`, `bun -e`, `node -e`, heredocs, `ln -s`, or mutating `sqlite3` SQL.
 *   3. Closes F-08: commands and edits strictly OUTSIDE `resolvedStateRoot` (such as
 *      `sha256sum /home/leviathan/omp-src/... > /tmp/out.txt`) are ALWAYS allowed.
 *   4. Child MiMo-Code subagents (`checkpoint-writer`, `dream`, `distill`) are mechanically
 *      confined by `createScopedSubagentGuard(allowedWriteRoots)`: writes/edits strictly
 *      inside `allowedWriteRoots` AND `bash` strictly matching single-command `^sqlite3\s+-readonly\b`.
 */
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { ExtensionFactory } from "../../extensibility/extensions";

export interface GuardDecision {
	block: boolean;
	code?: string;
	reason?: string;
}

const FILE_MUTATION_TOOLS = new Set([
	"write",
	"edit",
	"ast_edit",
	"apply_patch",
	"multi_edit",
	"delete_file",
	"write_file",
	"edit_file",
]);

const SHELL_OR_CODE_TOOLS = new Set(["bash", "user_bash", "user_python", "eval", "python", "run_command"]);

const ALLOWED_EPOCH_TOOLS = new Set([
	"epoch_memory_search",
	"epoch_history_query",
	"epoch_memory_status",
	"epoch_memory_note",
	"epoch_task_progress",
]);

const PROTECTED_STATE_FILENAMES = [
	"epoch_trajectory.sqlite",
	"epoch_continuity.sqlite",
	"durable-facts.md",
	"checkpoint.invalid.md",
	".acp-sessions.jsonl",
];

const SHELL_MUTATION_OR_WRAPPER_RE =
	/(>>?|<<|\btee\b|\bcp\b|\bmv\b|\brm\b|\btruncate\b|\btouch\b|\bchmod\b|\bln\b|\bsed\s+-[^\s]*i|\bperl\s+-[^\s]*i|\bbash\s+-c|\bsh\s+-c|\bzsh\s+-c|\beval\b|\bpython3?\b|\bnode\s+-e|\bbun\s+-e|\bdd\b|\binstall\b)/i;

const SQL_MUTATION_RE =
	/\b(INSERT|UPDATE|DELETE|DROP|ALTER|ATTACH|REPLACE|VACUUM|CREATE|REINDEX|PRAGMA\s+writable_schema)\b/i;

const SUBAGENT_UNQUOTED_SHELL_META_RE = /[;&|\n\r<>]/;
const SUBAGENT_EXPANSION_RE = /[`]|\$\(/;

function stripBalancedQuotes(cmd: string): string {
	return cmd.replace(/'[^']*'/g, "''").replace(/"(?:\\.|[^"\\])*"/g, '""');
}

function expandHome(raw: string): string {
	return raw.replace(/^~(?=\/|$)/, os.homedir()).replace(/^\$HOME(?=\/|$)/, os.homedir());
}

/**
 * Resolves `targetPath` to its canonical real path even when the leaf (or several
 * trailing directories) does not exist yet, catching symlink ancestors cleanly.
 */
export function resolveRealOrAncestor(targetPath: string, cwd = process.cwd()): string {
	const expanded = expandHome(targetPath.trim());
	const abs = path.isAbsolute(expanded) ? path.resolve(expanded) : path.resolve(cwd, expanded);
	const trailing: string[] = [];
	let cur = abs;
	while (true) {
		if (fs.existsSync(cur)) {
			const realBase = fs.realpathSync(cur);
			return trailing.length > 0 ? path.join(realBase, ...trailing.reverse()) : realBase;
		}
		const parent = path.dirname(cur);
		if (parent === cur) {
			return abs;
		}
		trailing.push(path.basename(cur));
		cur = parent;
	}
}

export function isPathInsideRoot(targetPath: string, rootPath: string, cwd = process.cwd()): boolean {
	const realRoot = resolveRealOrAncestor(rootPath, cwd);
	const realTarget = resolveRealOrAncestor(targetPath, cwd);
	const rel = path.relative(realRoot, realTarget);
	return rel === "" || (!rel.startsWith("..") && !path.isAbsolute(rel));
}

function extractPathsFromInput(input: Record<string, unknown>): string[] {
	const found: string[] = [];
	for (const key of ["path", "file_path", "filePath", "target", "dst", "dest", "file", "filename"]) {
		const v = input[key];
		if (typeof v === "string" && v.trim()) found.push(v.trim());
	}
	for (const arrKey of ["paths", "files", "targets"]) {
		const arr = input[arrKey];
		if (Array.isArray(arr)) {
			for (const item of arr) {
				if (typeof item === "string" && item.trim()) found.push(item.trim());
				else if (item && typeof item === "object") {
					const rec = item as Record<string, unknown>;
					for (const sub of ["path", "file_path", "target"]) {
						if (typeof rec[sub] === "string" && String(rec[sub]).trim()) found.push(String(rec[sub]).trim());
					}
				}
			}
		}
	}
	if (typeof input.patch === "string") {
		const re = /^\*\*\*\s+(?:Update|Add|Delete|Move to)\s+File:\s*(.+)$/gm;
		let m: RegExpExecArray | null;
		while ((m = re.exec(input.patch)) !== null) {
			if (m[1]?.trim()) found.push(m[1].trim());
		}
	}
	return found;
}

function extractPathTokensFromCommand(cmd: string): string[] {
	const tokens: string[] = [];
	const normalized = cmd
		.replace(/\$\{?OMP_MIMOCODE_ROOT\}?/g, process.env.OMP_MIMOCODE_ROOT || "")
		.replace(/\$\{?EPOCH_STATE_ROOT\}?/g, process.env.EPOCH_STATE_ROOT || "")
		.replace(/\$\{?AGY_EPOCH_MARKDOWN_ROOT\}?/g, process.env.AGY_EPOCH_MARKDOWN_ROOT || "")
		.replace(/\$\{?HOME\}?/g, os.homedir());
	// Pull quoted strings and whitespace-delimited tokens that look like paths
	const tokenRe = /"([^"]+)"|'([^']+)'|([^\s;|&><()]+)/g;
	let m: RegExpExecArray | null;
	while ((m = tokenRe.exec(normalized)) !== null) {
		const raw = (m[1] ?? m[2] ?? m[3] ?? "").trim();
		if (!raw) continue;
		const candidate = raw.replace(/^--?[a-zA-Z0-9_-]+=/, "");
		if (
			candidate.startsWith("/") ||
			candidate.startsWith("~/") ||
			candidate.startsWith("./") ||
			candidate.startsWith("../") ||
			candidate.includes("/")
		) {
			tokens.push(candidate);
		}
	}
	return tokens;
}

export function checkMainAgentToolCallGuard(opts: {
	toolName: string;
	input: Record<string, unknown>;
	stateRoot: string;
	activeSessionId: string;
	cwd: string;
}): GuardDecision {
	const tool = opts.toolName.trim();
	if (ALLOWED_EPOCH_TOOLS.has(tool)) {
		return { block: false };
	}

	const realRoot = resolveRealOrAncestor(opts.stateRoot, opts.cwd);

	// 1. Direct file-mutation tools (`write`, `edit`, `ast_edit`, `apply_patch`, etc.)
	if (FILE_MUTATION_TOOLS.has(tool)) {
		const paths = extractPathsFromInput(opts.input);
		for (const p of paths) {
			if (isPathInsideRoot(p, realRoot, opts.cwd)) {
				const realTarget = resolveRealOrAncestor(p, opts.cwd);
				const rel = path.relative(realRoot, realTarget).replace(/\\/g, "/");
				return {
					block: true,
					code: "PATH_GUARD_VIOLATION",
					reason: `PATH_GUARD_VIOLATION: Direct '${tool}' to protected MiMo-Code memory path '${rel || "."}' inside ${realRoot} is forbidden for the main agent. Use epoch_memory_note, epoch_task_progress, /dream, or /distill.`,
				};
			}
		}
		return { block: false };
	}

	// 2. Shell / Python / Eval tools (`bash`, `user_bash`, `user_python`, `eval`, `python`)
	if (SHELL_OR_CODE_TOOLS.has(tool)) {
		const cmdText = String(opts.input.command ?? opts.input.code ?? opts.input.script ?? opts.input.cmd ?? "");
		if (!cmdText.trim()) return { block: false };

		// Determine if command targets stateRoot via literal path, symlink, ancestor, env var, or protected DB name
		const tokens = extractPathTokensFromCommand(cmdText);
		let targetsStateRoot = false;
		let matchedTarget = "";
		for (const tok of tokens) {
			if (isPathInsideRoot(tok, realRoot, opts.cwd)) {
				targetsStateRoot = true;
				matchedTarget = tok;
				break;
			}
		}
		if (!targetsStateRoot && (cmdText.includes(realRoot) || cmdText.includes(opts.stateRoot))) {
			targetsStateRoot = true;
			matchedTarget = realRoot;
		}
		if (
			!targetsStateRoot &&
			/\$(?:\{)?(?:OMP_MIMOCODE_ROOT|EPOCH_STATE_ROOT|AGY_EPOCH_MARKDOWN_ROOT)(?:\})?/.test(cmdText)
		) {
			targetsStateRoot = true;
			matchedTarget = "$OMP_MIMOCODE_ROOT";
		}
		if (!targetsStateRoot) {
			for (const fname of PROTECTED_STATE_FILENAMES) {
				if (cmdText.includes(fname)) {
					targetsStateRoot = true;
					matchedTarget = fname;
					break;
				}
			}
		}

		// F-08 closure: commands completely outside resolvedStateRoot ALWAYS pass
		if (!targetsStateRoot) {
			return { block: false };
		}

		// Any `eval` / `user_python` / `python` execution referencing protected stateRoot is blocked
		if (tool === "eval" || tool === "user_python" || tool === "python") {
			return {
				block: true,
				code: "PATH_GUARD_VIOLATION",
				reason: `PATH_GUARD_VIOLATION: '${tool}' targeting protected MiMo-Code memory root (${matchedTarget}) is blocked.`,
			};
		}

		// `sqlite3` against stateRoot is ONLY allowed when `-readonly` is set AND zero SQL mutations appear
		if (/\bsqlite3\b/i.test(cmdText)) {
			const hasReadonly = /\bsqlite3\s+[^\n]*-readonly\b/i.test(cmdText);
			if (!hasReadonly || SQL_MUTATION_RE.test(cmdText)) {
				return {
					block: true,
					code: "PATH_GUARD_VIOLATION",
					reason: `PATH_GUARD_VIOLATION: Mutating or non-readonly sqlite3 command against MiMo-Code state (${matchedTarget}) is blocked.`,
				};
			}
		}

		// Block shell redirections, wrappers (`bash -c`, `sh -c`, `eval`, `python`, `perl -i`, `sed -i`, `tee`, `rm`, `mv`, `cp`, `ln`)
		if (SHELL_MUTATION_OR_WRAPPER_RE.test(cmdText) || SQL_MUTATION_RE.test(cmdText)) {
			return {
				block: true,
				code: "PATH_GUARD_VIOLATION",
				reason: `PATH_GUARD_VIOLATION: Shell mutation/wrapper targeting protected MiMo-Code state (${matchedTarget}) is blocked.`,
			};
		}
	}

	return { block: false };
}

/**
 * Pure helper evaluating a child MiMo-Code subagent's `tool_call` against `allowedWriteRoots`
 * and strict read-only single-command `sqlite3 -readonly` policy (unit-testable directly AND
 * enforced live by `createScopedSubagentGuard`).
 */
export function checkScopedSubagentToolCall(opts: {
	toolName: string;
	input: Record<string, unknown>;
	allowedWriteRoots: readonly string[];
	cwd: string;
}): GuardDecision {
	const tool = opts.toolName.trim();

	if (FILE_MUTATION_TOOLS.has(tool)) {
		const paths = extractPathsFromInput(opts.input);
		if (paths.length === 0) {
			return {
				block: true,
				code: "SUBAGENT_SCOPE_VIOLATION",
				reason: `SUBAGENT_SCOPE_VIOLATION: '${tool}' missing target path.`,
			};
		}
		for (const p of paths) {
			const allowed = opts.allowedWriteRoots.some(root => isPathInsideRoot(p, root, opts.cwd));
			if (!allowed) {
				const realTarget = resolveRealOrAncestor(p, opts.cwd);
				return {
					block: true,
					code: "SUBAGENT_SCOPE_VIOLATION",
					reason: `SUBAGENT_SCOPE_VIOLATION: MiMo-Code child subagent cannot write outside allowedWriteRoots (attempted: ${realTarget}).`,
				};
			}
		}
		return { block: false };
	}

	if (SHELL_OR_CODE_TOOLS.has(tool)) {
		const cmdText = String(opts.input.command ?? opts.input.code ?? opts.input.script ?? "").trim();
		const unquoted = stripBalancedQuotes(cmdText);
		const hasMultiSqlStmt = /;\s*[^"'\s]/.test(cmdText);
		const isReadonlySqlite = /^sqlite3\s+-readonly\s+/i.test(cmdText);
		const isReadonlyInspect =
			/^(?:ls|stat|wc|head|tail)\b/.test(cmdText) ||
			(/^find\b/.test(cmdText) && !/(?:^|\s)(?:-delete|-exec|-execdir|-ok|-okdir|-fprint|-fls)\b/.test(cmdText));
		if (
			tool !== "bash" ||
			(!isReadonlySqlite && !isReadonlyInspect) ||
			SUBAGENT_UNQUOTED_SHELL_META_RE.test(unquoted) ||
			SUBAGENT_EXPANSION_RE.test(cmdText) ||
			hasMultiSqlStmt ||
			SQL_MUTATION_RE.test(cmdText)
		) {
			return {
				block: true,
				code: "SUBAGENT_BASH_SCOPE_VIOLATION",
				reason:
					"SUBAGENT_BASH_SCOPE_VIOLATION: MiMo-Code child subagents may ONLY execute single read-only commands (`sqlite3 -readonly ...`, `ls`, `find`, `stat`, `wc`, `head`, `tail`) with zero shell chaining, redirections, or mutations.",
			};
		}
		return { block: false };
	}

	return { block: false };
}

/**
 * Inline `ExtensionFactory` passed into restricted in-process `createAgentSession()` calls
 * via `preloadedPreparedExtensions` so every child `tool_call` is mechanically enforced.
 */
export function createScopedSubagentGuard(allowedWriteRoots: readonly string[]): ExtensionFactory {
	const normalizedRoots = allowedWriteRoots.map(r => path.resolve(expandHome(r)));
	return api => {
		api.on("tool_call", (event, ctx) => {
			const decision = checkScopedSubagentToolCall({
				toolName: event.toolName,
				input: (event.input ?? {}) as Record<string, unknown>,
				allowedWriteRoots: normalizedRoots,
				cwd: ctx.cwd,
			});
			if (decision.block) {
				return { block: true, reason: decision.reason };
			}
			return undefined;
		});
	};
}
