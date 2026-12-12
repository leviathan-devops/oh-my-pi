/**
 * epochseal-kernel.ts — OMP Native EpochSeal v6.3 Runtime Kernel.
 *
 * Implements:
 *   - Silo A Continuity DB (`.db/epoch_continuity.sqlite`, SQLite WAL + `busy_timeout=8000`)
 *     storing `delta_staging_ring`, `active_pins`, `hot_fact_index` (L1_HOT GC cap = 24),
 *     and `epoch_seal_cards`.
 *   - 70/30 System One (`:8090`) micro-batch prefilter (`<= 4` deltas/batch, `minP=0.62`,
 *     strict loud `SYSTEMONE_UNAVAILABLE` on 5xx/timeout/network failure — zero silent fallback).
 *   - `9.5 KB` (`9,500 B`) water-filling `§1..§11` wakeup bundle preserving ALL spillover
 *     `- See <shard>.md` pointers, active P-pins, and session-scoped `# Active actors`.
 *   - Awaited pre-compaction seal (`runAwaitedPreCompactionSeal`) compiling a deterministic
 *     OMP reconstruction frame directly from verified `checkpoint.md` + `MEMORY.md` + P-pins,
 *     with strict `#2888` quarantine fallback on overflow/timeout/exhausted-retry and
 *     4-subscriber `MemoryEventBus` emission (`AUTO_FLUSHED` to `:8420`).
 */
import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import { Database as BunSqlite } from "bun:sqlite";
import {
	advanceCheckpointWatermark,
	buildMemoryEventEnvelope,
	buildUpstreamRebuildPrompt,
	canonicalProjectSlug,
	checkpointPath,
	computeSha16,
	createProductionEventBus,
	ensureSessionTemplatesSync,
	getCheckpointWatermark,
	memoryPath,
	openMemoryDb,
	resolveEpochMarkdownRoot,
	runUpstreamCheckpointStart,
	setActiveProject,
	setActiveSession,
	setMemoryRoot,
	syncAgentMessagesToTrajectoryDb,
	syncTranscriptToTrajectoryDb,
	validateSnapshot,
	writeGraceFallback2888,
	type MemoryEventResult,
} from "./vendor/bridge.mjs";

export const WAKEUP_MAX_BYTES = 9_500;
export const L1_HOT_FACT_CAP = 24;
export const DEFAULT_PREFILTER_BATCH_SIZE = 4;
export const DEFAULT_MAX_DRAIN_BATCHES = 3;
export const MIN_CALIBRATED_HOLDOUT_SEP = 0.25;
export const MIN_CALIBRATED_HOLDOUT_ACC = 0.95;

export const DELTA_WORTHINESS_PROMPT_TEMPLATE =
	"Is delta [{i}] a durable engineering mutation, verification result, or runtime error diagnosis worth preserving across context compaction?";

export const DELTA_WORTHINESS_CRITERIA = {
	true: "a file/code/config edit or write, a test/typecheck/lint/audit/container pass or fail result, a git commit or push, or a concrete crash/Fatal Error/bug root-cause discovery",
	false: "a routine read-only file view (read/cat), directory listing (ls/find), simple grep/search, git status/branch check, wc/pwd/date/which/echo ping, or routine heartbeat log tail",
} as const;

export const PIN_WORTHINESS_PROMPT_TEMPLATE =
	"Is utterance [{i}] an explicit or implicit standing rule, hard ban, architectural constraint, scope hold, or workflow requirement that the user is instructing the agent to obey across future turns?";

export const PIN_WORTHINESS_CRITERIA = {
	true: "an explicit or implicit standing constraint, prohibition, hard ban, file/config protection rule, scope hold/deferral, model/tool restriction, or workflow requirement for the agent to follow",
	false: "a casual observation or past-tense remark (even containing words like 'never' or 'always' such as 'I never saw that'), a factual question, a one-off read/status/diff lookup, or a conversational acknowledgement",
} as const;

export function computePromptSha256(template: string, criteria?: { true: string; false: string }): string {
	const raw = criteria ? `${template}\nTRUE:${criteria.true}\nFALSE:${criteria.false}` : template;
	return crypto.createHash("sha256").update(raw, "utf-8").digest("hex");
}

export function buildDeltaWorthinessQuestion(index: number): {
	type: "noul";
	instructions: string;
	criteria: { true: string; false: string };
} {
	return {
		type: "noul",
		instructions: DELTA_WORTHINESS_PROMPT_TEMPLATE.replace("{i}", String(index)),
		criteria: { ...DELTA_WORTHINESS_CRITERIA },
	};
}

export function buildPinWorthinessQuestion(index: number): {
	type: "noul";
	instructions: string;
	criteria: { true: string; false: string };
} {
	return {
		type: "noul",
		instructions: PIN_WORTHINESS_PROMPT_TEMPLATE.replace("{i}", String(index)),
		criteria: { ...PIN_WORTHINESS_CRITERIA },
	};
}

export interface CalibratedGateMetrics {
	prompt_sha256: string;
	train_n_pos: number;
	train_n_neg: number;
	holdout_n_pos: number;
	holdout_n_neg: number;
	train_min_pos: number;
	train_max_neg: number;
	train_sep: number;
	holdout_min_pos: number;
	holdout_max_neg: number;
	holdout_sep: number;
	train_accuracy: number;
	holdout_accuracy: number;
	actThreshold: number;
	armed: boolean;
}

export interface MimocodeCalibrationArtifact {
	schema: "OmpMimocodeCalibration.v1";
	status: "CALIBRATED_LIVE";
	model: string;
	calibrated_at: string;
	gates: {
		delta_worthiness: CalibratedGateMetrics;
		pin_worthiness: CalibratedGateMetrics;
	};
}

let cachedCalibrationPath = "";
let cachedCalibrationMtimeMs = -1;
let cachedCalibrationData: MimocodeCalibrationArtifact | null = null;

export function resolveCalibrationPath(): string {
	const envPath = process.env.OMP_MIMOCODE_CALIBRATION_PATH?.trim();
	if (envPath) return path.resolve(envPath);
	return path.join(import.meta.dir, "calibration", "mimocode_calibration.json");
}

export function loadMimocodeCalibration(): {
	ok: boolean;
	code: "CALIBRATION_OK" | "MIMOCODE_CALIBRATION_MISSING" | "MIMOCODE_CALIBRATION_INVALID" | "MIMOCODE_CALIBRATION_DRIFT";
	detail: string;
	artifact?: MimocodeCalibrationArtifact;
} {
	const calPath = resolveCalibrationPath();
	if (!fs.existsSync(calPath)) {
		return {
			ok: false,
			code: "MIMOCODE_CALIBRATION_MISSING",
			detail: `Calibration artifact not found at ${calPath}; run calibrate_mimocode_systemone.ts against live :8090`,
		};
	}
	try {
		const mtimeMs = fs.statSync(calPath).mtimeMs;
		if (cachedCalibrationData && cachedCalibrationPath === calPath && cachedCalibrationMtimeMs === mtimeMs) {
			return { ok: true, code: "CALIBRATION_OK", detail: calPath, artifact: cachedCalibrationData };
		}
		const raw = JSON.parse(fs.readFileSync(calPath, "utf-8")) as Partial<MimocodeCalibrationArtifact>;
		if (raw.schema !== "OmpMimocodeCalibration.v1" || raw.status !== "CALIBRATED_LIVE" || !raw.gates) {
			return {
				ok: false,
				code: "MIMOCODE_CALIBRATION_INVALID",
				detail: `Invalid calibration schema/status in ${calPath}`,
			};
		}
		const dg = raw.gates.delta_worthiness;
		const pg = raw.gates.pin_worthiness;
		if (!dg || !pg || !dg.armed || !pg.armed) {
			return {
				ok: false,
				code: "MIMOCODE_CALIBRATION_INVALID",
				detail: `Unarmed or incomplete gates in ${calPath}`,
			};
		}
		const expectedDeltaSha = computePromptSha256(DELTA_WORTHINESS_PROMPT_TEMPLATE, DELTA_WORTHINESS_CRITERIA);
		const expectedPinSha = computePromptSha256(PIN_WORTHINESS_PROMPT_TEMPLATE, PIN_WORTHINESS_CRITERIA);
		if (dg.prompt_sha256 !== expectedDeltaSha || pg.prompt_sha256 !== expectedPinSha) {
			return {
				ok: false,
				code: "MIMOCODE_CALIBRATION_DRIFT",
				detail: `Prompt SHA mismatch in ${calPath}; re-run calibrate_mimocode_systemone.ts`,
			};
		}
		if (
			!Number.isFinite(dg.actThreshold) ||
			!Number.isFinite(pg.actThreshold) ||
			dg.train_sep < 0.15 ||
			pg.train_sep < 0.15 ||
			dg.holdout_sep < MIN_CALIBRATED_HOLDOUT_SEP ||
			pg.holdout_sep < MIN_CALIBRATED_HOLDOUT_SEP ||
			dg.train_accuracy < MIN_CALIBRATED_HOLDOUT_ACC ||
			pg.train_accuracy < MIN_CALIBRATED_HOLDOUT_ACC ||
			dg.holdout_accuracy < MIN_CALIBRATED_HOLDOUT_ACC ||
			pg.holdout_accuracy < MIN_CALIBRATED_HOLDOUT_ACC
		) {
			return {
				ok: false,
				code: "MIMOCODE_CALIBRATION_INVALID",
				detail: `Calibration quality bar failed (delta sep=${dg.holdout_sep} acc=${dg.holdout_accuracy}; pin sep=${pg.holdout_sep} acc=${pg.holdout_accuracy})`,
			};
		}
		const valid = raw as MimocodeCalibrationArtifact;
		cachedCalibrationPath = calPath;
		cachedCalibrationMtimeMs = mtimeMs;
		cachedCalibrationData = valid;
		return { ok: true, code: "CALIBRATION_OK", detail: calPath, artifact: valid };
	} catch (err) {
		return {
			ok: false,
			code: "MIMOCODE_CALIBRATION_INVALID",
			detail: `Failed parsing ${calPath}: ${err instanceof Error ? err.message : String(err)}`,
		};
	}
}

export function resetCalibrationCache(): void {
	cachedCalibrationPath = "";
	cachedCalibrationMtimeMs = -1;
	cachedCalibrationData = null;
}

const SECRET_REDACTION_RE =
	/\b(?:Bearer\s+[A-Za-z0-9._-]{12,}|sk-[A-Za-z0-9_-]{16,}|cfat_[A-Za-z0-9_-]{16,}|ghp_[A-Za-z0-9]{20,}|AIza[0-9A-Za-z_-]{20,})\b/g;

function sanitizeDeltaSnippet(raw: string, maxChars: number): string {
	return raw
		.replace(/\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07/g, "")
		.replace(SECRET_REDACTION_RE, "[REDACTED]")
		.replace(/\s+/g, " ")
		.trim()
		.slice(0, maxChars);
}

function extractTargetFromToolArgs(args: unknown): string {
	if (!args || typeof args !== "object") return "";
	const rec = args as Record<string, unknown>;
	const primaryKeys = [
		"path",
		"file_path",
		"filePath",
		"Path",
		"command",
		"CommandLine",
		"cmd",
		"query",
		"pattern",
		"symbol",
		"url",
		"task_id",
		"title",
		"target",
	];
	for (const k of primaryKeys) {
		const v = rec[k];
		if (typeof v === "string" && v.trim()) {
			return sanitizeDeltaSnippet(v, 140);
		}
	}
	if (Array.isArray(rec.paths) && rec.paths.length > 0) {
		return sanitizeDeltaSnippet(rec.paths.slice(0, 3).map(String).join(", "), 140);
	}
	if (Array.isArray(rec.edits) && rec.edits.length > 0) {
		const first = rec.edits[0] as Record<string, unknown> | undefined;
		if (first && typeof first.path === "string") {
			return sanitizeDeltaSnippet(`${first.path} (+${rec.edits.length - 1} edits)`, 140);
		}
	}
	return "";
}

function extractOutcomeFromToolResult(result: unknown): string {
	if (result === null || result === undefined) return "";
	let text = "";
	if (typeof result === "string") {
		text = result;
	} else if (typeof result === "object") {
		const rec = result as Record<string, unknown>;
		if (Array.isArray(rec.content)) {
			text = rec.content
				.map(blk => (blk && typeof blk === "object" && typeof (blk as { text?: unknown }).text === "string" ? (blk as { text: string }).text : ""))
				.filter(Boolean)
				.join("\n");
		} else if (typeof rec.output === "string") {
			text = rec.output;
		} else if (typeof rec.error === "string") {
			text = rec.error;
		} else if (typeof rec.message === "string") {
			text = rec.message;
		} else {
			try {
				text = JSON.stringify(rec);
			} catch {
				text = String(rec);
			}
		}
	} else {
		text = String(result);
	}
	if (!text.trim()) return "";
	const lines = text
		.split(/\r?\n/)
		.map(l => sanitizeDeltaSnippet(l, 180))
		.filter(Boolean);
	if (lines.length === 0) return "";
	// Prefer a diagnostic/verdict/pass/fail/error/commit line if present in the first 25 lines
	const signalRe =
		/\b(?:PASS|FAIL|ERROR|Fatal|Exception|PASSING|ZERO_REJECTIONS|VERIFIED|COMMIT|CREATED|UPDATED|REPLACED|FIXED|assertions|expect\(\)|type errors|EXIT=|HTTP\s+[45]\d\d)\b/i;
	const hit = lines.slice(0, 25).find(l => signalRe.test(l));
	const chosen = hit ?? (lines.length > 1 ? `${lines[0]} | ${lines[lines.length - 1]}` : lines[0]);
	return sanitizeDeltaSnippet(chosen, 180);
}

/**
 * Formats a real `tool_execution_start` + `tool_execution_end` event pair into a dense,
 * secret-redacted semantic delta string (`<= 360` chars) so System One `:8090` can accurately
 * separate durable engineering work from routine `ls`/`read`/`grep` chatter (closes F-B4).
 */
export function formatToolExecutionDelta(input: {
	toolName: string;
	args?: unknown;
	result?: unknown;
	isError?: boolean;
	intent?: string;
}): string {
	const name = String(input.toolName || "tool").trim();
	const status = input.isError ? "error" : "ok";
	const target = extractTargetFromToolArgs(input.args);
	const intent = input.intent ? sanitizeDeltaSnippet(input.intent, 80) : "";
	const outcome = extractOutcomeFromToolResult(input.result);
	const head = target ? `${name} ${target}` : intent ? `${name} (${intent})` : name;
	const full = outcome ? `${head} [${status}] -> ${outcome}` : `${head} [${status}]`;
	return sanitizeDeltaSnippet(full, 360);
}

export interface PinExtractionResult {
	ok: boolean;
	code: "SYSTEMONE_PIN_OK" | "NO_PIN_CANDIDATES" | "SYSTEMONE_UNAVAILABLE" | "MIMOCODE_CALIBRATION_ERROR";
	detail: string;
	inserted: number;
	candidates: number;
	scores: number[];
	pinned: Array<{ pin_kind: string; sha8: string; text: string; p_score: number }>;
}

export interface DeltaStagingRow {
	id: number;
	session_id: string;
	seq: number;
	kind: string;
	payload: string;
	p_score: number | null;
	kept: number;
	curated: number;
	created_at: number;
}

export interface PrefilterBatchResult {
	ok: boolean;
	code: "SYSTEMONE_PREFILTER_OK" | "SYSTEMONE_UNAVAILABLE" | "NO_PENDING_DELTAS" | "MIMOCODE_CALIBRATION_ERROR";
	detail: string;
	kept: DeltaStagingRow[];
	dropped: DeltaStagingRow[];
	scores: number[];
}

export interface SealExecutionResult {
	ok: boolean;
	sealId: string;
	modeUsed: "native_subagent" | "grace_fallback_2888" | "no_delta";
	checkpointPath: string;
	checkpointSha16: string;
	tdaiStatus: string;
	busResults: MemoryEventResult[];
	prefilterCode: string;
	reconstructionFrame: string;
	wakeupBytes: number;
}

let cachedContinuityPath = "";
let cachedContinuityDb: BunSqlite | null = null;

export function resolveContinuityDbPath(stateRoot?: string): string {
	const root = path.resolve(stateRoot || resolveEpochMarkdownRoot());
	const dbDir = path.join(root, ".db");
	fs.mkdirSync(dbDir, { recursive: true });
	return path.join(dbDir, "epoch_continuity.sqlite");
}

export function openContinuityDb(stateRoot?: string): BunSqlite {
	const targetPath = resolveContinuityDbPath(stateRoot);
	if (cachedContinuityDb && cachedContinuityPath === targetPath) {
		return cachedContinuityDb;
	}
	if (cachedContinuityDb) {
		try {
			cachedContinuityDb.close();
		} catch (closeErr) {
			console.error("[omp.mimocode.continuity] failed closing rotated sqlite handle:", String(closeErr));
		}
		cachedContinuityDb = null;
	}
	const sqlite = new BunSqlite(targetPath, { create: true });
	sqlite.exec(`
		PRAGMA journal_mode = WAL;
		PRAGMA busy_timeout = 8000;

		CREATE TABLE IF NOT EXISTS delta_staging_ring (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			session_id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			kind TEXT NOT NULL,
			payload TEXT NOT NULL,
			p_score REAL,
			kept INTEGER NOT NULL DEFAULT 0,
			curated INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL
		);
		CREATE INDEX IF NOT EXISTS dsr_session_curated_idx ON delta_staging_ring(session_id, curated, id);

		CREATE TABLE IF NOT EXISTS active_pins (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			session_id TEXT NOT NULL,
			pin_kind TEXT NOT NULL,
			sha8 TEXT NOT NULL,
			text TEXT NOT NULL,
			p_score REAL,
			active INTEGER NOT NULL DEFAULT 1,
			created_at INTEGER NOT NULL,
			UNIQUE(session_id, sha8)
		);

		CREATE TABLE IF NOT EXISTS hot_fact_index (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			session_id TEXT NOT NULL,
			fact_key TEXT NOT NULL,
			fact_text TEXT NOT NULL,
			score REAL NOT NULL DEFAULT 1.0,
			created_at INTEGER NOT NULL,
			UNIQUE(session_id, fact_key)
		);
		CREATE INDEX IF NOT EXISTS hfi_session_score_idx ON hot_fact_index(session_id, score DESC, created_at DESC);

		CREATE TABLE IF NOT EXISTS epoch_seal_cards (
			seal_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			epoch_num INTEGER NOT NULL,
			checkpoint_sha16 TEXT NOT NULL,
			wakeup_bytes INTEGER NOT NULL,
			mode_used TEXT NOT NULL,
			tdai_status TEXT NOT NULL,
			created_at INTEGER NOT NULL
		);

		CREATE TABLE IF NOT EXISTS session_wakeup_state (
			session_id TEXT PRIMARY KEY,
			pending_wakeup INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL
		);
	`);
	// Additive schema migration for existing continuity DBs lacking `active_pins.p_score`
	const pinCols = sqlite.prepare("PRAGMA table_info(active_pins)").all() as Array<{ name: string }>;
	if (!pinCols.some(c => c.name === "p_score")) {
		sqlite.exec("ALTER TABLE active_pins ADD COLUMN p_score REAL;");
	}
	cachedContinuityPath = targetPath;
	cachedContinuityDb = sqlite;
	return sqlite;
}

export function markPendingPostCompactionWakeup(stateRoot: string, sessionId: string): void {
	const db = openContinuityDb(stateRoot);
	db.prepare(
		`INSERT INTO session_wakeup_state (session_id, pending_wakeup, updated_at)
		 VALUES (?, 1, ?)
		 ON CONFLICT(session_id) DO UPDATE SET pending_wakeup = 1, updated_at = excluded.updated_at`,
	).run(sessionId, Date.now());
}

export function hasPendingPostCompactionWakeup(stateRoot: string, sessionId: string): boolean {
	const db = openContinuityDb(stateRoot);
	const row = db.prepare("SELECT pending_wakeup FROM session_wakeup_state WHERE session_id = ?").get(sessionId) as {
		pending_wakeup: number;
	} | null;
	return (row?.pending_wakeup ?? 0) === 1;
}

export function clearPendingPostCompactionWakeup(stateRoot: string, sessionId: string): void {
	const db = openContinuityDb(stateRoot);
	db.prepare("DELETE FROM session_wakeup_state WHERE session_id = ?").run(sessionId);
}

export function resetContinuityDbCache(): void {
	if (cachedContinuityDb) {
		try {
			cachedContinuityDb.close();
		} catch (closeErr) {
			console.error("[omp.mimocode.continuity] failed closing cached sqlite handle:", String(closeErr));
		}
	}
	cachedContinuityDb = null;
	cachedContinuityPath = "";
}

export function appendDeltaToRing(input: {
	stateRoot?: string;
	sessionId: string;
	kind: string;
	payload: string;
}): number {
	const db = openContinuityDb(input.stateRoot);
	const cleanPayload = input.payload.trim().slice(0, 1800);
	if (!cleanPayload) return 0;
	const row = db
		.prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM delta_staging_ring WHERE session_id = ?")
		.get(input.sessionId) as { max_seq: number } | null;
	const nextSeq = (row?.max_seq ?? 0) + 1;
	db.prepare(
		`INSERT INTO delta_staging_ring (session_id, seq, kind, payload, p_score, kept, curated, created_at)
		 VALUES (?, ?, ?, ?, NULL, 0, 0, ?)`,
	).run(input.sessionId, nextSeq, input.kind, cleanPayload, Date.now());
	return nextSeq;
}

export function listPendingDeltas(stateRoot: string, sessionId: string, limit = 50): DeltaStagingRow[] {
	const db = openContinuityDb(stateRoot);
	return db
		.prepare(
			`SELECT id, session_id, seq, kind, payload, p_score, kept, curated, created_at
			 FROM delta_staging_ring
			 WHERE session_id = ? AND curated = 0
			 ORDER BY id ASC
			 LIMIT ?`,
		)
		.all(sessionId, limit) as DeltaStagingRow[];
}

// Stage-1 high-recall LASME cue bank (lexical pre-filter ONLY — NEVER pins on its own;
// every candidate sentence is judged semantically by calibrated System One `:8090` `imajev-4b`).
const PIN_CANDIDATE_LEXICON_RE =
	/\b(?:never|do\s+not|don't|must|ban|banned|forbid|forbidden|prohibit|keep|make\s+sure|stay|stays|strictly|out\s+of|preserve|hold\s+off|defer|leave|avoid|exclude|pin|pinned|treat|refuse|every|always|only|untouched|immutable|intact|locked|without|stop|no\s+[a-z]|limit|cap|minimum|mandatory|required|require)\b/i;

const PIN_HARDBAN_KIND_RE =
	/\b(?:never|do\s+not|don't|must\s+not|ban|banned|forbid|forbidden|prohibit|refuse|stop|out\s+of|avoid|exclude|no\s+(?:claude|regex|headless|mocks?|shortcuts?))\b/i;

/**
 * 2-stage LASME + calibrated live System One (`:8090` `imajev-4b`) semantic pin classifier.
 *   Stage 1 (0ms lexical candidate bank): high-recall filter capturing explicit AND implicit constraints.
 *   Stage 2 (batched live `:8090` `noul` with calibrated `pin_worthiness.actThreshold`): separates
 *   real operator directives/hard-bans from casual remarks ("I never saw that error before") and
 *   questions. Fails LOUD with `SYSTEMONE_UNAVAILABLE` on outage — ZERO silent regex fallback!
 */
export async function extractAndStorePinsFromPrompt(input: {
	stateRoot?: string;
	sessionId: string;
	promptText: string;
	systemOneUrl?: string;
	minP?: number;
	timeoutMs?: number;
}): Promise<PinExtractionResult> {
	const text = input.promptText.trim();
	if (!text) {
		return { ok: true, code: "NO_PIN_CANDIDATES", detail: "empty prompt", inserted: 0, candidates: 0, scores: [], pinned: [] };
	}

	const sentences = text
		.split(/\n+|(?<=[!?])\s+|(?<=\.)\s+/)
		.map(s => s.replace(/\s+/g, " ").trim())
		.filter(s => s.length >= 16);

	const candidates: string[] = [];
	const seen = new Set<string>();
	for (const sentence of sentences) {
		if (PIN_CANDIDATE_LEXICON_RE.test(sentence)) {
			const clean = sentence.slice(0, 260);
			if (!seen.has(clean)) {
				seen.add(clean);
				candidates.push(clean);
			}
		}
		if (candidates.length >= 8) break;
	}

	if (candidates.length === 0) {
		return { ok: true, code: "NO_PIN_CANDIDATES", detail: "0 lexical constraint candidates", inserted: 0, candidates: 0, scores: [], pinned: [] };
	}

	let minP = input.minP;
	if (minP === undefined) {
		const cal = loadMimocodeCalibration();
		if (!cal.ok || !cal.artifact) {
			return {
				ok: false,
				code: "MIMOCODE_CALIBRATION_ERROR",
				detail: `${cal.code}: ${cal.detail}`,
				inserted: 0,
				candidates: candidates.length,
				scores: [],
				pinned: [],
			};
		}
		minP = cal.artifact.gates.pin_worthiness.actThreshold;
	}

	const endpoint = resolveSystemOneEndpoint(input.systemOneUrl);
	const timeoutMs =
		input.timeoutMs ??
		(Number.isFinite(Number(process.env.OMP_SYSTEMONE_TIMEOUT_MS))
			? Number(process.env.OMP_SYSTEMONE_TIMEOUT_MS)
			: 4000);

	const allScores: number[] = [];
	const pinned: Array<{ pin_kind: string; sha8: string; text: string; p_score: number }> = [];
	const db = openContinuityDb(input.stateRoot);
	let inserted = 0;
	const now = Date.now();

	for (let offset = 0; offset < candidates.length; offset += DEFAULT_PREFILTER_BATCH_SIZE) {
		const batch = candidates.slice(offset, offset + DEFAULT_PREFILTER_BATCH_SIZE);
		const stateText = batch.map((s, i) => `[${i}] ${s}`).join("\n");
		const qids: string[] = [];
		const questions: Record<string, ReturnType<typeof buildPinWorthinessQuestion>> = {};
		for (let i = 0; i < batch.length; i++) {
			const qid = `p${i}`;
			qids.push(qid);
			questions[qid] = buildPinWorthinessQuestion(i);
		}

		const ctrl = new AbortController();
		const timer = setTimeout(() => ctrl.abort(), timeoutMs);
		try {
			const resp = await fetch(endpoint, {
				method: "POST",
				headers: { "Content-Type": "application/json" },
				body: JSON.stringify({
					model: process.env.OMP_SYSTEMONE_MODEL || process.env.PARAGON_SYSTEMONE_MODEL || "imajev-4b",
					state: stateText.slice(0, 8000),
					questions,
				}),
				signal: ctrl.signal,
			});
			if (!resp.ok) {
				return {
					ok: false,
					code: "SYSTEMONE_UNAVAILABLE",
					detail: `HTTP ${resp.status} from ${endpoint}`,
					inserted,
					candidates: candidates.length,
					scores: allScores,
					pinned,
				};
			}
			const json = (await resp.json()) as Record<string, unknown>;
			const batchScores = parseSystemOneBatchResponse(json, qids);
			if (!batchScores) {
				return {
					ok: false,
					code: "SYSTEMONE_UNAVAILABLE",
					detail: `MALFORMED_SYSTEMONE_JSON: ${JSON.stringify(json).slice(0, 180)}`,
					inserted,
					candidates: candidates.length,
					scores: allScores,
					pinned,
				};
			}

			for (let i = 0; i < batch.length; i++) {
				const score = batchScores[i] ?? 0;
				allScores.push(score);
				if (score >= minP) {
					const excerpt = batch[i].slice(0, 240);
					const kind = PIN_HARDBAN_KIND_RE.test(excerpt) ? "boundary.hard-ban" : "operator.directive";
					const sha8 = crypto.createHash("sha256").update(excerpt).digest("hex").slice(0, 8);
					const info = db
						.prepare(
							`INSERT OR IGNORE INTO active_pins (session_id, pin_kind, sha8, text, p_score, active, created_at)
							 VALUES (?, ?, ?, ?, ?, 1, ?)`,
						)
						.run(input.sessionId, kind, sha8, excerpt, score, now);
					if (info.changes > 0) inserted++;
					pinned.push({ pin_kind: kind, sha8, text: excerpt, p_score: score });
				}
			}
		} catch (err) {
			const msg = err instanceof Error ? err.message : String(err);
			return {
				ok: false,
				code: "SYSTEMONE_UNAVAILABLE",
				detail: `SYSTEMONE_CALL_FAILED (${endpoint}): ${msg}`,
				inserted,
				candidates: candidates.length,
				scores: allScores,
				pinned,
			};
		} finally {
			clearTimeout(timer);
		}
	}

	return {
		ok: true,
		code: "SYSTEMONE_PIN_OK",
		detail: `candidates=${candidates.length} pinned=${pinned.length} inserted=${inserted} minP=${minP.toFixed(4)}`,
		inserted,
		candidates: candidates.length,
		scores: allScores,
		pinned,
	};
}

export function listActivePins(
	stateRoot: string,
	sessionId: string,
	limit = 12,
): Array<{ pin_kind: string; sha8: string; text: string }> {
	const db = openContinuityDb(stateRoot);
	return db
		.prepare(
			`SELECT pin_kind, sha8, text
			 FROM active_pins
			 WHERE session_id = ? AND active = 1
			 ORDER BY created_at DESC
			 LIMIT ?`,
		)
		.all(sessionId, limit) as Array<{ pin_kind: string; sha8: string; text: string }>;
}

export function upsertHotFactAndPrune(input: {
	stateRoot?: string;
	sessionId: string;
	factKey: string;
	factText: string;
	score?: number;
	cap?: number;
}): { totalAfterGc: number } {
	const db = openContinuityDb(input.stateRoot);
	const cap = Math.max(1, input.cap ?? L1_HOT_FACT_CAP);
	const now = Date.now();
	db.prepare(
		`INSERT INTO hot_fact_index (session_id, fact_key, fact_text, score, created_at)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(session_id, fact_key) DO UPDATE SET
		   fact_text = excluded.fact_text,
		   score = excluded.score,
		   created_at = excluded.created_at`,
	).run(input.sessionId, input.factKey, input.factText.slice(0, 400), input.score ?? 1.0, now);

	return pruneHotFactsToCap(input.stateRoot || resolveEpochMarkdownRoot(), input.sessionId, cap);
}

export function pruneHotFactsToCap(
	stateRoot: string,
	sessionId: string,
	cap = L1_HOT_FACT_CAP,
): { totalAfterGc: number } {
	const db = openContinuityDb(stateRoot);
	db.prepare(
		`DELETE FROM hot_fact_index
		 WHERE session_id = ?
		   AND id NOT IN (
		     SELECT id FROM hot_fact_index
		     WHERE session_id = ?
		     ORDER BY score DESC, created_at DESC
		     LIMIT ?
		   )`,
	).run(sessionId, sessionId, cap);
	const row = db.prepare("SELECT COUNT(*) AS cnt FROM hot_fact_index WHERE session_id = ?").get(sessionId) as {
		cnt: number;
	} | null;
	return { totalAfterGc: row?.cnt ?? 0 };
}

export function resolveSystemOneEndpoint(explicitUrl?: string): string {
	const raw = (
		explicitUrl ||
		process.env.OMP_SYSTEMONE_URL ||
		process.env.SYSTEMONE_URL ||
		process.env.AGY_SYSTEMONE_URL ||
		"http://127.0.0.1:8090/v1/systemone"
	)
		.trim()
		.replace(/\/+$/, "");
	return raw.endsWith("/v1/systemone") ? raw : `${raw}/v1/systemone`;
}

function extractNoulProb(entry: unknown): number | null {
	if (typeof entry === "number" && Number.isFinite(entry)) {
		return Math.max(0, Math.min(1, entry));
	}
	if (!entry || typeof entry !== "object") return null;
	const rec = entry as Record<string, unknown>;
	if (typeof rec.noul === "number" && Number.isFinite(rec.noul)) {
		return Math.max(0, Math.min(1, rec.noul));
	}
	for (const pkey of ["probabilities", "probs"]) {
		const pmap = rec[pkey];
		if (pmap && typeof pmap === "object") {
			const pm = pmap as Record<string, unknown>;
			for (const k of ["true", "yes", "True", "YES"]) {
				if (typeof pm[k] === "number" && Number.isFinite(pm[k])) {
					return Math.max(0, Math.min(1, pm[k] as number));
				}
			}
		}
	}
	for (const skey of ["prob", "true_prob", "p_true", "score", "p"]) {
		if (typeof rec[skey] === "number" && Number.isFinite(rec[skey])) {
			return Math.max(0, Math.min(1, rec[skey] as number));
		}
	}
	return null;
}

function parseSystemOneBatchResponse(payload: Record<string, unknown>, qids: readonly string[]): number[] | null {
	const answers = (payload.answers || payload.results) as Record<string, unknown> | undefined;
	if (answers && typeof answers === "object" && !Array.isArray(answers)) {
		const scores: number[] = [];
		for (const qid of qids) {
			const p = extractNoulProb(answers[qid]);
			if (p === null) return null;
			scores.push(p);
		}
		return scores;
	}
	if (Array.isArray(payload.scores) && payload.scores.length >= qids.length) {
		const scores: number[] = [];
		for (let i = 0; i < qids.length; i++) {
			const p = extractNoulProb(payload.scores[i]);
			if (p === null) return null;
			scores.push(p);
		}
		return scores;
	}
	return null;
}

/**
 * 70/30 System One (`:8090/v1/systemone`) batched `noul` prefilter for pending `delta_staging_ring` rows.
 * Fails LOUD with `SYSTEMONE_UNAVAILABLE` on HTTP 5xx, timeout, or network outage — never
 * silently degrades or fakes scores.
 */
export async function prefilterDeltaBatchWithSystemOne(input: {
	stateRoot: string;
	sessionId: string;
	systemOneUrl?: string;
	minP?: number;
	batchSize?: number;
	timeoutMs?: number;
}): Promise<PrefilterBatchResult> {
	const db = openContinuityDb(input.stateRoot);
	const batchSize = Math.min(
		DEFAULT_PREFILTER_BATCH_SIZE,
		Math.max(1, input.batchSize ?? DEFAULT_PREFILTER_BATCH_SIZE),
	);
	let minP: number;
	if (input.minP !== undefined) {
		minP = input.minP;
	} else if (process.env.AGY_STAGE1_PREFILTER_MIN_P && Number.isFinite(Number(process.env.AGY_STAGE1_PREFILTER_MIN_P))) {
		minP = Number(process.env.AGY_STAGE1_PREFILTER_MIN_P);
	} else {
		const cal = loadMimocodeCalibration();
		if (!cal.ok || !cal.artifact) {
			return {
				ok: false,
				code: "MIMOCODE_CALIBRATION_ERROR",
				detail: `${cal.code}: ${cal.detail}`,
				kept: [],
				dropped: [],
				scores: [],
			};
		}
		minP = cal.artifact.gates.delta_worthiness.actThreshold;
	}
	const timeoutMs =
		input.timeoutMs ??
		(Number.isFinite(Number(process.env.OMP_SYSTEMONE_TIMEOUT_MS))
			? Number(process.env.OMP_SYSTEMONE_TIMEOUT_MS)
			: 4000);

	const rows = db
		.prepare(
			`SELECT id, session_id, seq, kind, payload, p_score, kept, curated, created_at
			 FROM delta_staging_ring
			 WHERE session_id = ? AND curated = 0 AND p_score IS NULL
			 ORDER BY id ASC
			 LIMIT ?`,
		)
		.all(input.sessionId, batchSize) as DeltaStagingRow[];

	if (rows.length === 0) {
		return { ok: true, code: "NO_PENDING_DELTAS", detail: "0 unscored deltas", kept: [], dropped: [], scores: [] };
	}

	const endpoint = resolveSystemOneEndpoint(input.systemOneUrl);
	const stateText = rows.map((r, i) => `[${i}] (${r.kind}) ${r.payload.slice(0, 420)}`).join("\n");
	const qids: string[] = [];
	const questions: Record<string, ReturnType<typeof buildDeltaWorthinessQuestion>> = {};
	for (let i = 0; i < rows.length; i++) {
		const qid = `d${i}`;
		qids.push(qid);
		questions[qid] = buildDeltaWorthinessQuestion(i);
	}

	const ctrl = new AbortController();
	const timer = setTimeout(() => ctrl.abort(), timeoutMs);

	try {
		const resp = await fetch(endpoint, {
			method: "POST",
			headers: { "Content-Type": "application/json" },
			body: JSON.stringify({
				model: process.env.OMP_SYSTEMONE_MODEL || process.env.PARAGON_SYSTEMONE_MODEL || "imajev-4b",
				state: stateText.slice(0, 8000),
				questions,
			}),
			signal: ctrl.signal,
		});

		if (!resp.ok) {
			return {
				ok: false,
				code: "SYSTEMONE_UNAVAILABLE",
				detail: `HTTP ${resp.status} from ${endpoint}`,
				kept: [],
				dropped: [],
				scores: [],
			};
		}

		const json = (await resp.json()) as Record<string, unknown>;
		const scores = parseSystemOneBatchResponse(json, qids);
		if (!scores) {
			return {
				ok: false,
				code: "SYSTEMONE_UNAVAILABLE",
				detail: `MALFORMED_SYSTEMONE_JSON: ${JSON.stringify(json).slice(0, 180)}`,
				kept: [],
				dropped: [],
				scores: [],
			};
		}

		const kept: DeltaStagingRow[] = [];
		const dropped: DeltaStagingRow[] = [];
		const upd = db.prepare("UPDATE delta_staging_ring SET p_score = ?, kept = ?, curated = ? WHERE id = ?");
		for (let i = 0; i < rows.length; i++) {
			const score = scores[i] ?? 0;
			const isKept = score >= minP ? 1 : 0;
			// Dropped rows are marked curated=1 immediately; kept rows stay curated=0 until checkpoint-writer seals them
			upd.run(score, isKept, isKept === 1 ? 0 : 1, rows[i].id);
			const updated = { ...rows[i], p_score: score, kept: isKept, curated: isKept === 1 ? 0 : 1 };
			if (isKept === 1) {
				kept.push(updated);
				upsertHotFactAndPrune({
					stateRoot: input.stateRoot,
					sessionId: input.sessionId,
					factKey: `delta:${rows[i].seq}`,
					factText: `[${rows[i].kind}] ${rows[i].payload}`,
					score,
					cap: L1_HOT_FACT_CAP,
				});
			} else {
				dropped.push(updated);
			}
		}

		return {
			ok: true,
			code: "SYSTEMONE_PREFILTER_OK",
			detail: `scored=${rows.length} kept=${kept.length} dropped=${dropped.length} minP=${minP}`,
			kept,
			dropped,
			scores,
		};
	} catch (err) {
		const msg = err instanceof Error ? err.message : String(err);
		return {
			ok: false,
			code: "SYSTEMONE_UNAVAILABLE",
			detail: `SYSTEMONE_CALL_FAILED (${endpoint}): ${msg}`,
			kept: [],
			dropped: [],
			scores: [],
		};
	} finally {
		clearTimeout(timer);
	}
}

/**
 * Drains up to `maxBatches` (default 3 -> 12 deltas) of unscored `delta_staging_ring` rows
 * through `prefilterDeltaBatchWithSystemOne` so multi-tool turns never strand rows unscored.
 */
export async function drainPendingDeltasWithSystemOne(input: {
	stateRoot: string;
	sessionId: string;
	systemOneUrl?: string;
	minP?: number;
	batchSize?: number;
	maxBatches?: number;
	timeoutMs?: number;
}): Promise<PrefilterBatchResult> {
	const maxBatches = Math.max(1, input.maxBatches ?? DEFAULT_MAX_DRAIN_BATCHES);
	const allKept: DeltaStagingRow[] = [];
	const allDropped: DeltaStagingRow[] = [];
	const allScores: number[] = [];
	let last: PrefilterBatchResult = {
		ok: true,
		code: "NO_PENDING_DELTAS",
		detail: "0 unscored deltas",
		kept: [],
		dropped: [],
		scores: [],
	};
	for (let b = 0; b < maxBatches; b++) {
		const res = await prefilterDeltaBatchWithSystemOne({
			stateRoot: input.stateRoot,
			sessionId: input.sessionId,
			systemOneUrl: input.systemOneUrl,
			minP: input.minP,
			batchSize: input.batchSize,
			timeoutMs: input.timeoutMs,
		});
		last = res;
		if (!res.ok) {
			return {
				ok: false,
				code: res.code,
				detail: res.detail,
				kept: allKept,
				dropped: allDropped,
				scores: allScores,
			};
		}
		if (res.code === "NO_PENDING_DELTAS") break;
		allKept.push(...res.kept);
		allDropped.push(...res.dropped);
		allScores.push(...res.scores);
	}
	if (allScores.length === 0) return last;
	return {
		ok: true,
		code: "SYSTEMONE_PREFILTER_OK",
		detail: `scored=${allScores.length} kept=${allKept.length} dropped=${allDropped.length}`,
		kept: allKept,
		dropped: allDropped,
		scores: allScores,
	};
}

/**
 * Water-filling `§1..§11` wakeup bundle builder strictly capped at `<= 9,500` UTF-8 bytes
 * while ALWAYS preserving:
 *   - Line 1 `Topic:` + all non-empty `## §1..§11` headings
 *   - Every `- See <shard>.md` spillover pointer line
 *   - Active standing P-pins
 *   - Session-scoped `# Active actors` (via upstream `buildUpstreamRebuildPrompt`)
 */
export async function buildWaterFillingWakeupBundle(input: {
	stateRoot: string;
	sessionId: string;
	projectId: string;
	worktree: string;
	maxBytes?: number;
}): Promise<{ text: string; bytes: number; shardPointersPreserved: number }> {
	const maxBytes = Math.min(WAKEUP_MAX_BYTES, Math.max(1024, input.maxBytes ?? WAKEUP_MAX_BYTES));
	setMemoryRoot(input.stateRoot);
	setActiveProject(input.projectId, input.worktree);
	setActiveSession(input.sessionId);
	openMemoryDb();
	ensureSessionTemplatesSync(input.stateRoot, input.sessionId, input.projectId);

	const ckptFile = checkpointPath(input.sessionId);
	const rawCkpt = fs.existsSync(ckptFile) ? fs.readFileSync(ckptFile, "utf-8") : "";
	const pins = listActivePins(input.stateRoot, input.sessionId, 8);
	const upstreamRebuild = await buildUpstreamRebuildPrompt({
		sessionId: input.sessionId,
		projectId: input.projectId,
		worktree: input.worktree,
		memoryRoot: input.stateRoot,
	});

	// Extract session-scoped `# Active actors` section from upstream rebuild if present
	const activeActorsMatch = upstreamRebuild.match(/(?:^|\n)(# Active actors[\s\S]*?)(?=\n# |$)/);
	const activeActorsBlock = activeActorsMatch ? activeActorsMatch[1].trim() : "";

	const pinsBlock =
		pins.length > 0
			? ["## Standing P-Pins", ...pins.map(p => `- [${p.pin_kind}|sha=${p.sha8}] ${p.text}`)].join("\n")
			: "";

	// Parse `checkpoint.md` into topic + `## §N` sections, preserving every `- See ...md` pointer verbatim
	const lines = rawCkpt.split(/\r?\n/);
	const topicLine =
		lines.find(l => l.startsWith("Topic:")) || `Topic: ${input.projectId} (${input.sessionId.slice(0, 8)})`;
	interface SectionBucket {
		header: string;
		pointers: string[];
		bodyLines: string[];
	}
	const sections: SectionBucket[] = [];
	let current: SectionBucket | null = null;
	for (const line of lines) {
		if (/^##\s+§\d+/.test(line)) {
			current = { header: line.trim(), pointers: [], bodyLines: [] };
			sections.push(current);
			continue;
		}
		if (!current) continue;
		const trimmed = line.trim();
		if (!trimmed || (trimmed.startsWith("_") && trimmed.endsWith("_"))) continue;
		if (/^-\s+See\s+\S+\.md\b/.test(trimmed)) {
			current.pointers.push(trimmed);
		} else {
			current.bodyLines.push(line);
		}
	}

	const headerPrefix = [
		`[OMP MIMOCODE WAKEUP | project=${input.projectId} | session=${input.sessionId.slice(0, 8)}]`,
		`File: ${ckptFile}`,
		topicLine,
	].join("\n");

	const fixedSuffixParts = [pinsBlock, activeActorsBlock].filter(Boolean);
	const fixedSuffix = fixedSuffixParts.length > 0 ? `\n\n${fixedSuffixParts.join("\n\n")}` : "";

	// Mandatory skeleton: headerPrefix + every section header + every `- See <shard>.md` pointer + fixedSuffix
	let shardPointersPreserved = 0;
	const mandatorySectionStrings = sections.map(s => {
		shardPointersPreserved += s.pointers.length;
		return s.pointers.length > 0 ? `${s.header}\n${s.pointers.join("\n")}` : s.header;
	});
	const fixedBytes =
		Buffer.byteLength(headerPrefix, "utf-8") +
		Buffer.byteLength(fixedSuffix, "utf-8") +
		mandatorySectionStrings.reduce((acc, s) => acc + Buffer.byteLength(s, "utf-8") + 2, 0);

	// Water-filling allocation across sections for remaining byte budget
	let remaining = Math.max(0, maxBytes - fixedBytes - 128);
	const filledBody: string[][] = sections.map(() => []);
	const sectionCount = Math.max(1, sections.length);
	const baseShare = Math.floor(remaining / sectionCount);

	// Pass 1: give each section up to baseShare
	const leftovers: number[] = [];
	for (let i = 0; i < sections.length; i++) {
		let used = 0;
		for (const ln of sections[i].bodyLines) {
			const b = Buffer.byteLength(ln, "utf-8") + 1;
			if (used + b <= baseShare && remaining >= b) {
				filledBody[i].push(ln);
				used += b;
				remaining -= b;
			} else {
				leftovers.push(i);
				break;
			}
		}
	}
	// Pass 2: distribute remaining budget water-filling style across sections that still have content
	for (const i of leftovers) {
		const already = filledBody[i].length;
		for (let j = already; j < sections[i].bodyLines.length; j++) {
			const ln = sections[i].bodyLines[j];
			const b = Buffer.byteLength(ln, "utf-8") + 1;
			if (remaining < b) break;
			filledBody[i].push(ln);
			remaining -= b;
		}
	}

	const renderedSections = sections.map((s, i) => {
		const parts = [s.header, ...filledBody[i], ...s.pointers];
		return parts.join("\n");
	});

	let assembled = [headerPrefix, ...renderedSections].join("\n\n") + fixedSuffix;
	// Hard UTF-8 byte ceiling guarantee (never exceeds `maxBytes`)
	if (Buffer.byteLength(assembled, "utf-8") > maxBytes) {
		const buf = Buffer.from(assembled, "utf-8").subarray(0, maxBytes - 4);
		assembled = buf.toString("utf-8").replace(/\uFFFD+$/, "") + "\n";
	}
	return {
		text: assembled,
		bytes: Buffer.byteLength(assembled, "utf-8"),
		shardPointersPreserved,
	};
}

/**
 * Compiles a deterministic OMP compaction reconstruction frame directly from verified
 * `checkpoint.md`, `MEMORY.md`, and active standing P-pins (zero pruned OpenCode `compaction.txt`).
 */
export function compileDeterministicReconstructionFrame(input: {
	stateRoot: string;
	sessionId: string;
	projectId: string;
	wakeupText: string;
}): string {
	const memFile = memoryPath(input.projectId);
	const memExcerpt = fs.existsSync(memFile) ? fs.readFileSync(memFile, "utf-8").trim().slice(0, 2200) : "";
	const parts = [
		"## Deterministic MiMo-Code Compaction Reconstruction Anchor",
		"Preserve ALL exact file paths, commit SHAs, standing P-pins, and next concrete actions from the verified §1..§11 checkpoint below verbatim:",
		"",
		input.wakeupText.trim(),
	];
	if (memExcerpt) {
		parts.push("", "## Project Durable Memory (MEMORY.md excerpt)", memExcerpt);
	}
	return parts.join("\n");
}

/**
 * Awaited pre-compaction / explicit checkpoint seal:
 *   1. Flushes transcript (file JSONL or in-memory `AgentMessage[]`) into `epoch_trajectory.sqlite`.
 *   2. Runs `:8090` 70/30 prefilter on pending deltas (recording loud `SYSTEMONE_UNAVAILABLE` on outage).
 *   3. Invokes real upstream `SessionCheckpoint.tryStartCheckpointWriter` (via in-process `createAgentSession`).
 *   4. On timeout/overflow/exhausted-retry -> quarantines invalid checkpoint and engages Grace Fallback `#2888`
 *      leaving `curated=0` and watermark untouched for clean retry!
 *   5. On success -> marks kept deltas `curated=1`, advances watermark, prunes `hot_fact_index` (<=24),
 *      emits `checkpoint.written` across all 4 production `MemoryEventBus` subscribers (`AUTO_FLUSHED` to `:8420`),
 *      records `epoch_seal_cards`, and returns deterministic OMP reconstruction frame!
 */
export async function runAwaitedPreCompactionSeal(input: {
	stateRoot: string;
	sessionId: string;
	projectId: string;
	worktree: string;
	transcriptPath?: string;
	messages?: ReadonlyArray<Record<string, unknown>>;
	activeIntentQuote?: string;
	systemOneUrl?: string;
	tdaiBaseUrl?: string;
	disableHttpMirror?: boolean;
	bumpCompaction?: boolean;
}): Promise<SealExecutionResult> {
	const stateRoot = path.resolve(input.stateRoot);
	const projectSlug = canonicalProjectSlug(input.projectId);
	setMemoryRoot(stateRoot);
	setActiveProject(projectSlug, input.worktree);
	setActiveSession(input.sessionId);

	const trajDb = openMemoryDb();
	const contDb = openContinuityDb(stateRoot);
	ensureSessionTemplatesSync(stateRoot, input.sessionId, projectSlug);

	// 1. Flush transcript to trajectory SQLite + history_fts
	if (input.transcriptPath && fs.existsSync(input.transcriptPath)) {
		syncTranscriptToTrajectoryDb({
			sessionId: input.sessionId,
			projectId: projectSlug,
			transcriptPath: input.transcriptPath,
			worktree: input.worktree,
		});
	} else if (input.messages && input.messages.length > 0) {
		syncAgentMessagesToTrajectoryDb({
			sessionId: input.sessionId,
			projectId: projectSlug,
			worktree: input.worktree,
			messages: input.messages,
		});
	}

	// 2. Run :8090 70/30 prefilter on pending deltas
	const prefilter = await prefilterDeltaBatchWithSystemOne({
		stateRoot,
		sessionId: input.sessionId,
		systemOneUrl: input.systemOneUrl,
	});
	const keptRows = contDb
		.prepare(
			`SELECT id, session_id, seq, kind, payload, p_score, kept, curated, created_at
			 FROM delta_staging_ring
			 WHERE session_id = ? AND curated = 0 AND kept = 1
			 ORDER BY id ASC
			 LIMIT 20`,
		)
		.all(input.sessionId) as DeltaStagingRow[];

	const stage1Context = keptRows.map(r => `- [${r.kind} | p=${(r.p_score ?? 0).toFixed(2)}] ${r.payload}`).join("\n");

	const ckptFile = checkpointPath(input.sessionId);
	const priorValidBody =
		fs.existsSync(ckptFile) &&
		validateSnapshot(fs.readFileSync(ckptFile, "utf-8"), "checkpoint.md").filter(v => v.severity === "error")
			.length === 0
			? fs.readFileSync(ckptFile, "utf-8")
			: undefined;

	// 3. Run real upstream checkpoint-writer via native in-process createAgentSession()
	let modeUsed: "native_subagent" | "grace_fallback_2888" | "no_delta" = "native_subagent";
	let writerSucceeded = false;
	let failureReason = "";

	try {
		const res = await runUpstreamCheckpointStart({
			sessionId: input.sessionId,
			projectId: projectSlug,
			worktree: input.worktree,
			memoryRoot: stateRoot,
			stage1Context,
		});
		if (res.ran && res.telemetry?.status === "success") {
			writerSucceeded = true;
		} else if (!res.ran) {
			modeUsed = "no_delta";
			writerSucceeded = true;
		} else {
			failureReason = res.telemetry?.error || res.detail || "SUBAGENT_FAILED";
		}
	} catch (err) {
		failureReason = err instanceof Error ? err.message : String(err);
	}

	// 4. Strict #2888 Grace Law Fallback on failure/timeout/overflow
	if (!writerSucceeded) {
		modeUsed = "grace_fallback_2888";
		await writeGraceFallback2888({
			convId: input.sessionId,
			projectId: projectSlug,
			memoryRoot: stateRoot,
			reason: failureReason || "SUBAGENT_ERROR",
			activeIntentQuote: input.activeIntentQuote,
			preservedPriorBody: priorValidBody,
		});
	} else {
		// Mark kept deltas curated=1 and advance watermark ONLY on genuine writer success
		if (keptRows.length > 0 && modeUsed === "native_subagent") {
			const ids = keptRows.map(r => r.id);
			const placeholders = ids.map(() => "?").join(",");
			contDb.prepare(`UPDATE delta_staging_ring SET curated = 1 WHERE id IN (${placeholders})`).run(...ids);
		}
		const wm = getCheckpointWatermark(trajDb, input.sessionId);
		const ckptAfter = fs.existsSync(ckptFile) ? fs.readFileSync(ckptFile, "utf-8") : "";
		advanceCheckpointWatermark(trajDb, {
			convId: input.sessionId,
			projectId: projectSlug,
			step: (wm?.last_checkpoint_step ?? 0) + 1,
			threshold: input.bumpCompaction ? 90 : 60,
			mode: modeUsed,
			sha16: computeSha16(ckptAfter || ckptFile),
		});
	}

	// 5. L1_HOT GC cap = 24
	pruneHotFactsToCap(stateRoot, input.sessionId, L1_HOT_FACT_CAP);

	// 6. Emit `checkpoint.written` across all 4 production subscribers (incl. :8420 AUTO_FLUSHED)
	const ckptBody = fs.existsSync(ckptFile) ? fs.readFileSync(ckptFile, "utf-8") : "";
	const ckptSha16 = computeSha16(ckptBody || ckptFile);
	const bus = createProductionEventBus({
		memoryRoot: stateRoot,
		projectId: projectSlug,
		tdaiBaseUrl: input.tdaiBaseUrl,
		disableHttpMirror: input.disableHttpMirror,
	});
	const wmNow = getCheckpointWatermark(trajDb, input.sessionId);
	const busOut = await bus.emit(
		buildMemoryEventEnvelope({
			kind: "checkpoint.written",
			convId: input.sessionId,
			domainSlug: projectSlug,
			acpAgentName: modeUsed === "native_subagent" ? "epochseal-checkpoint-writer" : undefined,
			artifactPath: ckptFile,
			watermarkStep: wmNow?.last_checkpoint_step ?? 0,
			contentForHash: ckptBody,
			sha16: ckptSha16,
			metadata: { modeUsed, prefilterCode: prefilter.code },
		}),
	);
	const tdaiSub = busOut.results.find(r => r.subscriberId === "tencentdb-tdai-mirror");
	const tdaiStatus = tdaiSub?.code ? `${tdaiSub.code}${tdaiSub.detail ? ` (${tdaiSub.detail})` : ""}` : "UNAVAILABLE";

	// 7. Build <= 9.5 KB water-filling wakeup + deterministic OMP reconstruction frame
	const wakeup = await buildWaterFillingWakeupBundle({
		stateRoot,
		sessionId: input.sessionId,
		projectId: projectSlug,
		worktree: input.worktree,
	});
	const reconstructionFrame = compileDeterministicReconstructionFrame({
		stateRoot,
		sessionId: input.sessionId,
		projectId: projectSlug,
		wakeupText: wakeup.text,
	});

	// 8. Record seal card in Silo A
	const countRow = contDb
		.prepare("SELECT COUNT(*) AS cnt FROM epoch_seal_cards WHERE session_id = ?")
		.get(input.sessionId) as { cnt: number } | null;
	const epochNum = (countRow?.cnt ?? 0) + 1;
	const sealId = `esc-${input.sessionId.slice(0, 8)}-${ckptSha16.slice(0, 6)}-ep${epochNum}`;
	contDb
		.prepare(
			`INSERT OR REPLACE INTO epoch_seal_cards
			 (seal_id, session_id, epoch_num, checkpoint_sha16, wakeup_bytes, mode_used, tdai_status, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		)
		.run(sealId, input.sessionId, epochNum, ckptSha16, wakeup.bytes, modeUsed, tdaiStatus, Date.now());

	return {
		ok: writerSucceeded,
		sealId,
		modeUsed,
		checkpointPath: ckptFile,
		checkpointSha16: ckptSha16,
		tdaiStatus,
		busResults: busOut.results,
		prefilterCode: prefilter.code,
		reconstructionFrame,
		wakeupBytes: wakeup.bytes,
	};
}
