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
export const DEFAULT_PREFILTER_MIN_P = 0.62;
export const DEFAULT_PREFILTER_BATCH_SIZE = 4;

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
	code: "SYSTEMONE_PREFILTER_OK" | "SYSTEMONE_UNAVAILABLE" | "NO_PENDING_DELTAS";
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

export function extractAndStorePinsFromPrompt(input: {
	stateRoot?: string;
	sessionId: string;
	promptText: string;
}): number {
	const text = input.promptText.trim();
	if (!text) return 0;
	const db = openContinuityDb(input.stateRoot);
	const matches: Array<{ kind: string; excerpt: string }> = [];
	// Split on newlines or sentence punctuation followed by whitespace (preserves filenames like models.yml)
	const sentences = text
		.split(/\n+|(?<=[!?])\s+|(?<=\.)\s+/)
		.map(s => s.replace(/\s+/g, " ").trim())
		.filter(s => s.length >= 16);
	const patterns: Array<[string, RegExp]> = [
		["boundary.hard-ban", /\b(?:NEVER|DO NOT|MUST NOT|HARD BAN|FORBIDDEN)\b/i],
		["operator.directive", /\b(?:MUST ALWAYS|KEEP UNTOUCHED|IMMUTABLE|DO NOT MESS WITH)\b/i],
	];
	for (const sentence of sentences) {
		for (const [kind, re] of patterns) {
			if (re.test(sentence)) {
				matches.push({ kind, excerpt: sentence.slice(0, 240) });
				break;
			}
		}
		if (matches.length >= 6) break;
	}
	let inserted = 0;
	const now = Date.now();
	for (const item of matches) {
		const sha8 = crypto.createHash("sha256").update(item.excerpt).digest("hex").slice(0, 8);
		const info = db
			.prepare(
				`INSERT OR IGNORE INTO active_pins (session_id, pin_kind, sha8, text, active, created_at)
				 VALUES (?, ?, ?, ?, 1, ?)`,
			)
			.run(input.sessionId, item.kind, sha8, item.excerpt, now);
		if (info.changes > 0) inserted++;
	}
	return inserted;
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
	const minP =
		input.minP ??
		(Number.isFinite(Number(process.env.AGY_STAGE1_PREFILTER_MIN_P))
			? Number(process.env.AGY_STAGE1_PREFILTER_MIN_P)
			: DEFAULT_PREFILTER_MIN_P);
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
	const questions: Record<string, { type: "noul"; instructions: string }> = {};
	for (let i = 0; i < rows.length; i++) {
		const qid = `d${i}`;
		qids.push(qid);
		questions[qid] = {
			type: "noul",
			instructions: `Is delta [${i}] a durable engineering decision, bug root-cause, verified file/config change, constraint, or milestone worth preserving across context compaction (as opposed to transient chatter or noisy directory listings)?`,
		};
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
