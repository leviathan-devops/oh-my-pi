/**
 * commands.ts — Native `/dream` (7-day consolidation) and `/distill` (30-day workflow skill
 * distillation with strict zero-packaging rule + `~/.omp/agent/managed-skills/` single-writer
 * install + `:8420 /v3/skill/create` `SKILL_PUBLISHED_TDAI`) commands.
 *
 * Enforces the `>= 240s` maintenance timeout floor (`Config.resolveAcpMaintenanceTimeoutSec`, BUG-25)
 * and loads VERBATIM upstream `agent/prompt/dream.txt` and `agent/prompt/distill.txt` inside
 * OMP's native in-process `createAgentSession()` subagent runner (ZERO `omp -p` / `agy --print`).
 */
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import {
	AUTO_DISTILL_TITLE,
	AUTO_DREAM_TITLE,
	buildMemoryEventEnvelope,
	canonicalProjectSlug,
	computeSha16,
	Config,
	createProductionEventBus,
	DISTILL_TASK,
	DREAM_TASK,
	ensureSessionTemplatesSync,
	getCheckpointWatermark,
	getVerbatimSystemPrompt,
	memoryPath,
	openMemoryDb,
	openNativeSubagentSession,
	publishDistilledSkillToTdai,
	recordExternalAcpActorFinish,
	recordExternalAcpActorStart,
	resolveMimoDataDir,
	resolveTrajectoryDbPath,
	setActiveProject,
	setActiveSession,
	setMemoryRoot,
	type MemoryEventResult,
} from "./vendor/bridge.mjs";

export interface DreamCommandResult {
	ok: boolean;
	code: string;
	timeoutSec: number;
	memoryPath: string;
	toolCalls: string[];
	textOutput: string;
	busResults: MemoryEventResult[];
	error?: string;
}

export interface DistillCommandResult {
	ok: boolean;
	code: string;
	timeoutSec: number;
	distinctSessionCount: number;
	publishedSkills: Array<{
		slug: string;
		sourcePath: string;
		managedPath: string;
		tdaiCode: string;
		tdaiDetail: string;
	}>;
	toolCalls: string[];
	textOutput: string;
	busResults: MemoryEventResult[];
	error?: string;
}

export function resolveManagedSkillsDir(): string {
	if (process.env.OMP_MANAGED_SKILLS_DIR?.trim()) {
		return path.resolve(process.env.OMP_MANAGED_SKILLS_DIR.trim());
	}
	const agentDir = (process.env.OMP_AGENT_DIR || path.join(os.homedir(), ".omp", "agent")).trim();
	return path.join(agentDir, "managed-skills");
}

function listSkillMarkdownFiles(dirPath: string): Array<{ slug: string; filePath: string }> {
	if (!fs.existsSync(dirPath)) return [];
	const results: Array<{ slug: string; filePath: string }> = [];
	for (const entry of fs.readdirSync(dirPath, { withFileTypes: true })) {
		if (!entry.isDirectory()) continue;
		const candidate = path.join(dirPath, entry.name, "SKILL.md");
		if (fs.existsSync(candidate) && fs.statSync(candidate).size > 20) {
			results.push({ slug: entry.name, filePath: candidate });
		}
	}
	return results;
}

/**
 * Executes a native 7-day `/dream` project memory consolidation sweep using the verbatim
 * upstream `agent/prompt/dream.txt` prompt and `>= 240s` timeout floor.
 */
export async function executeDreamSweep(input: {
	stateRoot: string;
	sessionId: string;
	projectId: string;
	worktree: string;
	extraInstructions?: string;
	tdaiBaseUrl?: string;
	disableHttpMirror?: boolean;
}): Promise<DreamCommandResult> {
	const stateRoot = path.resolve(input.stateRoot);
	const projectSlug = canonicalProjectSlug(input.projectId);
	setMemoryRoot(stateRoot);
	setActiveProject(projectSlug, input.worktree);
	setActiveSession(input.sessionId);

	const trajDb = openMemoryDb();
	ensureSessionTemplatesSync(stateRoot, input.sessionId, projectSlug);
	const memFile = memoryPath(projectSlug);
	const dbPath = resolveTrajectoryDbPath();
	const cfg = Config.loadSync();
	const timeoutSec = Math.max(240, Config.resolveAcpMaintenanceTimeoutSec(cfg));
	const timeoutMs = timeoutSec * 1000;
	const sessionDir = path.join(stateRoot, "sessions", input.sessionId);

	const actorID = recordExternalAcpActorStart({
		sessionID: input.sessionId,
		parentSessionID: input.sessionId,
		agentName: "epochseal-dream",
		description: AUTO_DREAM_TITLE,
	});

	let child = null;
	try {
		const dataDir = resolveMimoDataDir();
		child = await openNativeSubagentSession({
			agentName: "epochseal-dream",
			cwd: sessionDir,
			allowedWriteRoots: [stateRoot, dataDir],
			systemPromptText: getVerbatimSystemPrompt("epochseal-dream"),
			modelRole: "task",
			timeoutMs,
		});

		const userPrompt = [
			"## OMP Native Runtime Overrides (Authoritative — Read First)",
			`- TRAJECTORY_SQLITE: \`${dbPath}\` (use this exact SQLite file, NOT \`<DATA>/mimocode.db\`; query read-only via \`sqlite3 -readonly "${dbPath}" "..."\`).`,
			"- SQLITE_TABLES: `session`, `message`, `part`, `actor` (NOT `actor_registry`), `task`, `task_event`, `history_fts`, `memory_fts`.",
			"- AVAILABLE_TOOLS: `read`, `edit`, `write`, `bash`, `grep`, `find` (use `find` instead of `glob`; use `grep`/`read`/`sqlite3 -readonly` instead of `memory`).",
			"- BASH_SANDBOX: single read-only commands (`sqlite3 -readonly`, `ls`, `find`, `stat`, `wc`, `head`, `tail`) with zero pipes, semicolons, redirections, or SQL mutations.",
			`- MEMORY_PATH: ${memFile}`,
			`- STATE_ROOT: ${stateRoot}`,
			`- WORKTREE: ${input.worktree}`,
			`- PROJECT_SLUG: ${projectSlug}`,
			"",
			DREAM_TASK,
			...(input.extraInstructions?.trim() ? ["", "## Operator Focus", input.extraInstructions.trim()] : []),
		].join("\n");

		const res = await child.prompt(userPrompt, timeoutMs);
		const sid = child.sessionId;
		await child.close();
		child = null;

		recordExternalAcpActorFinish({
			actorID,
			sessionDir,
			telemetry: {
				agentName: "epochseal-dream",
				acpSessionId: sid,
				turns: 1,
				cachedReadTokens: res.cachedReadTokens,
				toolCalls: res.toolCalls,
				splitoverTriggered: false,
				retryReasons: [],
				status: "success",
			},
		});

		const body = fs.existsSync(memFile) ? fs.readFileSync(memFile, "utf-8") : "";
		const bus = createProductionEventBus({
			memoryRoot: stateRoot,
			projectId: projectSlug,
			tdaiBaseUrl: input.tdaiBaseUrl,
			disableHttpMirror: input.disableHttpMirror,
		});
		const wm = getCheckpointWatermark(trajDb, input.sessionId);
		const busOut = await bus.emit(
			buildMemoryEventEnvelope({
				kind: "dream.completed",
				convId: input.sessionId,
				domainSlug: projectSlug,
				acpAgentName: "epochseal-dream",
				artifactPath: memFile,
				watermarkStep: wm?.last_checkpoint_step ?? 0,
				contentForHash: body,
				sha16: computeSha16(body || memFile),
				metadata: { timeoutSec, toolCalls: res.toolCalls.length },
			}),
		);

		return {
			ok: true,
			code: "DREAM_COMPLETED",
			timeoutSec,
			memoryPath: memFile,
			toolCalls: res.toolCalls,
			textOutput: res.textOutput,
			busResults: busOut.results,
		};
	} catch (err) {
		const msg = err instanceof Error ? err.message : String(err);
		if (child) await child.close();
		recordExternalAcpActorFinish({
			actorID,
			sessionDir,
			telemetry: {
				agentName: "epochseal-dream",
				acpSessionId: "",
				turns: 0,
				cachedReadTokens: 0,
				toolCalls: [],
				splitoverTriggered: false,
				retryReasons: [],
				status: "failure",
				error: msg,
			},
		});
		return {
			ok: false,
			code: "DREAM_FAILED",
			timeoutSec,
			memoryPath: memFile,
			toolCalls: [],
			textOutput: "",
			busResults: [],
			error: msg,
		};
	}
}

/**
 * Executes a native 30-day `/distill` workflow skill distillation sweep enforcing:
 *   - Strict ZERO-PACKAGING RULE: refuses to fabricate skills when `< 2` distinct non-maintenance
 *     sessions exist in `epoch_trajectory.sqlite` (returns `DISTILL_ZERO_PACKAGING_SKIP`, 0 skills).
 *   - `>= 240s` timeout floor (`Config.resolveAcpMaintenanceTimeoutSec`, BUG-25).
 *   - Verbatim `agent/prompt/distill.txt` inside in-process `createAgentSession()`.
 *   - Copies genuinely distilled skills to `~/.omp/agent/managed-skills/<slug>/SKILL.md` AND
 *     publishes them to `:8420/v3/skill/create` (`SKILL_PUBLISHED_TDAI`).
 */
export async function executeDistillSweep(input: {
	stateRoot: string;
	sessionId: string;
	projectId: string;
	worktree: string;
	extraInstructions?: string;
	tdaiBaseUrl?: string;
	disableHttpMirror?: boolean;
}): Promise<DistillCommandResult> {
	const stateRoot = path.resolve(input.stateRoot);
	const projectSlug = canonicalProjectSlug(input.projectId);
	setMemoryRoot(stateRoot);
	setActiveProject(projectSlug, input.worktree);
	setActiveSession(input.sessionId);

	const trajDb = openMemoryDb();
	ensureSessionTemplatesSync(stateRoot, input.sessionId, projectSlug);
	const cfg = Config.loadSync();
	const timeoutSec = Math.max(240, Config.resolveAcpMaintenanceTimeoutSec(cfg));
	const timeoutMs = timeoutSec * 1000;

	// Zero-packaging rule: single-session trajectories for THIS project MUST produce 0 fake skills
	// Exclude child actor rows (parent_id IS NOT NULL) and maintenance sessions
	const sessCountRow = trajDb
		.prepare(
			`SELECT COUNT(DISTINCT id) AS cnt
			 FROM session
			 WHERE project_id = ?
			   AND parent_id IS NULL
			   AND COALESCE(title, '') NOT IN ('Auto Dream', 'Auto Distill', 'Checkpoint', 'Checkpoint Update')`,
		)
		.get(projectSlug) as { cnt: number } | null;
	const distinctSessionCount = sessCountRow?.cnt ?? 0;

	if (distinctSessionCount < 2) {
		return {
			ok: true,
			code: "DISTILL_ZERO_PACKAGING_SKIP",
			timeoutSec,
			distinctSessionCount,
			publishedSkills: [],
			toolCalls: [],
			textOutput: `Zero-packaging rule enforced: only ${distinctSessionCount} distinct session(s) in trajectory DB (< 2 required for recurring workflow evidence). Produced 0 skills.`,
			busResults: [],
		};
	}

	const dbPath = resolveTrajectoryDbPath();
	const projectSkillsDir = path.join(stateRoot, "projects", projectSlug, "distilled-skills");
	const managedSkillsDir = resolveManagedSkillsDir();
	fs.mkdirSync(projectSkillsDir, { recursive: true });
	fs.mkdirSync(managedSkillsDir, { recursive: true });
	const beforeSlugs = new Map(
		listSkillMarkdownFiles(projectSkillsDir).map(s => [s.slug, fs.statSync(s.filePath).mtimeMs]),
	);
	const sessionDir = path.join(stateRoot, "sessions", input.sessionId);

	const actorID = recordExternalAcpActorStart({
		sessionID: input.sessionId,
		parentSessionID: input.sessionId,
		agentName: "epochseal-distill",
		description: AUTO_DISTILL_TITLE,
	});

	let child = null;
	try {
		const dataDir = resolveMimoDataDir();
		const distillCwd = input.worktree && fs.existsSync(input.worktree) ? input.worktree : sessionDir;
		child = await openNativeSubagentSession({
			agentName: "epochseal-distill",
			cwd: distillCwd,
			allowedWriteRoots: [stateRoot, dataDir, managedSkillsDir],
			systemPromptText: getVerbatimSystemPrompt("epochseal-distill"),
			modelRole: "task",
			timeoutMs,
		});

		const userPrompt = [
			"## OMP Native Runtime Overrides (Authoritative — Read First)",
			`- TRAJECTORY_SQLITE: \`${dbPath}\` (use this exact SQLite file, NOT \`<DATA>/mimocode.db\`; query read-only via \`sqlite3 -readonly "${dbPath}" "..."\`).`,
			"- SQLITE_TABLES: `session`, `message`, `part`, `actor` (NOT `actor_registry`), `task`, `task_event`, `history_fts`, `memory_fts`.",
			"- AVAILABLE_TOOLS: `read`, `edit`, `write`, `bash`, `grep`, `find` (use `find` instead of `glob`; use `grep`/`read`/`sqlite3 -readonly` instead of `memory`).",
			"- BASH_SANDBOX: single read-only commands (`sqlite3 -readonly`, `ls`, `find`, `stat`, `wc`, `head`, `tail`) with zero pipes, semicolons, redirections, or SQL mutations.",
			`- WORKTREE: ${input.worktree}`,
			`- PROJECT_SLUG: ${projectSlug}`,
			`- STATE_ROOT: ${stateRoot}`,
			`- DISTILLED_SKILLS_DIR: ${projectSkillsDir} (write each genuinely recurring multi-session skill to \`${projectSkillsDir}/<slug>/SKILL.md\` with YAML frontmatter \`name:\` and \`description:\`)`,
			`- DISTINCT_SESSIONS_IN_PROJECT: ${distinctSessionCount}`,
			"- ZERO-PACKAGING RULE: Only emit a skill when genuine repeated cross-session workflow evidence exists. If none meets the bar, emit zero files and explain why.",
			"",
			DISTILL_TASK,
			...(input.extraInstructions?.trim() ? ["", "## Operator Focus", input.extraInstructions.trim()] : []),
		].join("\n");

		const res = await child.prompt(userPrompt, timeoutMs);
		const sid = child.sessionId;
		await child.close();
		child = null;

		recordExternalAcpActorFinish({
			actorID,
			sessionDir,
			telemetry: {
				agentName: "epochseal-distill",
				acpSessionId: sid,
				turns: 1,
				cachedReadTokens: res.cachedReadTokens,
				toolCalls: res.toolCalls,
				splitoverTriggered: false,
				retryReasons: [],
				status: "success",
			},
		});

		// Promote any newly written / updated skills into ~/.omp/agent/managed-skills/<slug>/SKILL.md + :8420
		const publishedSkills: DistillCommandResult["publishedSkills"] = [];
		for (const item of listSkillMarkdownFiles(projectSkillsDir)) {
			const prevMtime = beforeSlugs.get(item.slug);
			const curMtime = fs.statSync(item.filePath).mtimeMs;
			if (prevMtime !== undefined && curMtime <= prevMtime) continue;
			const targetDir = path.join(managedSkillsDir, item.slug);
			const managedPath = path.join(targetDir, "SKILL.md");
			fs.mkdirSync(targetDir, { recursive: true });
			fs.copyFileSync(item.filePath, managedPath);
			const pub = input.disableHttpMirror
				? { ok: true, code: "TDAI_MIRROR_DISABLED_BY_ENV", detail: "disabled" }
				: await publishDistilledSkillToTdai({
						skillPath: managedPath,
						slug: item.slug,
						tdaiBaseUrl: input.tdaiBaseUrl,
					});
			publishedSkills.push({
				slug: item.slug,
				sourcePath: item.filePath,
				managedPath,
				tdaiCode: pub.code,
				tdaiDetail: pub.detail,
			});
		}

		const bus = createProductionEventBus({
			memoryRoot: stateRoot,
			projectId: projectSlug,
			tdaiBaseUrl: input.tdaiBaseUrl,
			disableHttpMirror: input.disableHttpMirror,
		});
		const wm = getCheckpointWatermark(trajDb, input.sessionId);
		const busOut = await bus.emit(
			buildMemoryEventEnvelope({
				kind: "distill.completed",
				convId: input.sessionId,
				domainSlug: projectSlug,
				acpAgentName: "epochseal-distill",
				artifactPath: publishedSkills[0]?.managedPath || projectSkillsDir,
				watermarkStep: wm?.last_checkpoint_step ?? 0,
				contentForHash: JSON.stringify(publishedSkills),
				sha16: computeSha16(JSON.stringify(publishedSkills)),
				metadata: { distinctSessionCount, skillCount: publishedSkills.length },
			}),
		);

		return {
			ok: true,
			code: publishedSkills.length > 0 ? "DISTILL_SKILLS_PUBLISHED" : "DISTILL_COMPLETED_NO_NEW_SKILLS",
			timeoutSec,
			distinctSessionCount,
			publishedSkills,
			toolCalls: res.toolCalls,
			textOutput: res.textOutput,
			busResults: busOut.results,
		};
	} catch (err) {
		const msg = err instanceof Error ? err.message : String(err);
		if (child) await child.close();
		recordExternalAcpActorFinish({
			actorID,
			sessionDir,
			telemetry: {
				agentName: "epochseal-distill",
				acpSessionId: "",
				turns: 0,
				cachedReadTokens: 0,
				toolCalls: [],
				splitoverTriggered: false,
				retryReasons: [],
				status: "failure",
				error: msg,
			},
		});
		return {
			ok: false,
			code: "DISTILL_FAILED",
			timeoutSec,
			distinctSessionCount,
			publishedSkills: [],
			toolCalls: [],
			textOutput: "",
			busResults: [],
			error: msg,
		};
	}
}
