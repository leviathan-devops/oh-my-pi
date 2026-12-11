import type { Database as BunSqlite } from "bun:sqlite";

export type NativeEpochAgent = "epochseal-checkpoint-writer" | "epochseal-dream" | "epochseal-distill";

export interface NativePromptResult {
	stopReason: string;
	cachedReadTokens: number;
	textOutput: string;
	toolCalls: string[];
}

export interface NativeSubagentSession {
	readonly agentName: NativeEpochAgent;
	readonly modelId: string;
	readonly sessionId: string;
	prompt(text: string, timeoutMs: number): Promise<NativePromptResult>;
	close(): Promise<void>;
}

export interface NativeSessionOpenOptions {
	agentName: NativeEpochAgent;
	cwd: string;
	allowedWriteRoots: readonly string[];
	systemPromptText: string;
	modelRole: "smol" | "task";
	timeoutMs: number;
}

export type NativeSessionRunner = (opts: NativeSessionOpenOptions) => Promise<NativeSubagentSession>;

export interface LastAcpRunTelemetry {
	agentName: NativeEpochAgent;
	acpSessionId: string;
	turns: number;
	cachedReadTokens: number;
	toolCalls: string[];
	splitoverTriggered: boolean;
	retryReasons: string[];
	status: "success" | "failure";
	error?: string;
}

export interface TdaiIdentityConfig {
	baseUrl: string;
	teamId: string;
	agentId: string;
	userId: string;
	serviceId: string;
	authKey: string;
	sourcePath: string | null;
}

export interface TranscriptSyncResult {
	ok: boolean;
	sessionId: string;
	projectId: string;
	bytesRead: number;
	linesProcessed: number;
	lastStepIndex: number;
	messagesUpserted: number;
	partsUpserted: number;
	historyRowsUpserted: number;
	toolRowsTotal: number;
	toolRowsGeneric: number;
	genericRatioPct: number;
	error?: string;
}

export interface MemorySearchHit {
	path: string;
	snippet: string;
	score: number;
	scope: string;
	scope_id: string;
	type: string;
}

export interface CheckpointWatermark {
	conv_id: string;
	project_id: string;
	last_checkpoint_step: number;
	checkpoint_count: number;
	last_threshold: number;
	last_mode: string;
	last_sha16: string;
	last_written_at_ms: number;
}

export interface MemoryEventResult {
	subscriberId: string;
	allow: boolean;
	code?: string;
	detail?: string;
}

export interface EpochMemoryEventBus {
	listSubscribers(): readonly { id: string; priority: number; events: readonly string[] }[];
	emit(evt: Record<string, unknown>): Promise<{
		allowed: boolean;
		blockedBy?: MemoryEventResult;
		results: MemoryEventResult[];
	}>;
}

export interface GraceFallbackResult {
	ok: true;
	modeUsed: "grace_fallback_2888";
	fallbackReason: string;
	checkpointPath: string;
	quarantinedPath: string | null;
	curatedCommitted: false;
	watermarkAdvanced: false;
}

export declare const Token: { estimate(text: string): number };
export declare const NOTES_TEMPLATE: string;
export declare const AUTO_DREAM_TITLE: string;
export declare const AUTO_DISTILL_TITLE: string;
export declare const DREAM_TASK: string;
export declare const DISTILL_TASK: string;
export declare const PROMPT_CHECKPOINT_WRITER_VERBATIM: string;
export declare const PROMPT_DREAM_VERBATIM: string;
export declare const PROMPT_DISTILL_VERBATIM: string;

export declare function canonicalProjectSlug(raw: string): string;
export declare function verifyProvenanceShas(): { ok: boolean; checked: number; total: number; mismatches: string[] };
export declare function validateSnapshot(content: string, filename?: string): Array<{ severity: string; message: string }>;
export declare function validateProgress(content: string, filename?: string): Array<{ severity: string; message: string }>;
export declare function isMemoryWriteEnabled(cfg?: unknown): boolean;
export declare function checkpointPath(sessionId: string): string;
export declare function memoryPath(projectId: string): string;
export declare function notesPath(sessionId: string): string;
export declare function progressPath(sessionId: string, taskId: string): string;
export declare function openMemoryDb(dbPath?: string): BunSqlite;
export declare function openHistoryDb(dbPath?: string): BunSqlite;
export declare function reconcileMemoryDb(
	db: BunSqlite | null,
	roots: { mimo: string; cc?: string },
): Promise<{ indexed: number; pruned: number }>;
export declare function searchMemoryService(input: {
	root: string;
	query: string;
	scope?: string;
	scope_id?: string;
	project?: string;
	conv_id?: string;
	type?: string;
	limit?: number;
	cc?: string;
}): Promise<{ hits: MemorySearchHit[]; formattedOutput: string }>;
export declare function queryHistoryService(input: {
	root: string;
	mode: "search" | "around" | "get";
	query?: string;
	project_id?: string;
	session_id?: string;
	tool_name?: string;
	message_id?: string;
	part_id?: string;
	attachment?: string;
	before?: number;
	after?: number;
	offset?: number;
	length?: number;
	limit?: number;
}): Promise<{ ok: boolean; code?: string; data: Record<string, unknown>; formattedOutput?: string }>;
export declare function loadVerbatimToolDescriptions(): Promise<{ memory: string; history: string }>;
export declare function loadSubagentActorClause(): string;
export declare function ensureSessionTemplatesSync(
	root: string,
	convId: string,
	projectId: string,
): { checkpointFile: string; notesFile: string; memoryFile: string };
export declare function getCheckpointWatermark(db: BunSqlite, convId: string): CheckpointWatermark | null;
export declare function advanceCheckpointWatermark(
	db: BunSqlite,
	input: {
		convId: string;
		projectId: string;
		step: number;
		threshold: number;
		mode: string;
		sha16: string;
	},
): CheckpointWatermark;
export declare function atomicWriteFileSync(filePath: string, content: string): void;
export declare function resetDatabaseCache(): void;
export declare function setMemoryRoot(root: string | null): void;
export declare function resolveEpochMarkdownRoot(): string;
export declare function resolveMimoDataDir(): string;
export declare function setActiveProject(projectId: string, worktree?: string): void;
export declare function setActiveSession(sessionId: string | null): void;
export declare function loadTdaiIdentity(explicitBaseUrl?: string): TdaiIdentityConfig;
export declare function resolveTrajectoryDbPath(explicitPath?: string): string;
export declare function syncTranscriptToTrajectoryDb(input: {
	sessionId: string;
	projectId: string;
	transcriptPath: string;
	worktree?: string;
	fullReset?: boolean;
	deferHistoryToWriter?: boolean;
}): TranscriptSyncResult;
export declare function syncAgentMessagesToTrajectoryDb(input: {
	sessionId: string;
	projectId: string;
	worktree?: string;
	messages: ReadonlyArray<Record<string, unknown>>;
}): TranscriptSyncResult;
export declare function registerNativeSessionRunner(runner: NativeSessionRunner | null): void;
export declare function hasNativeSessionRunner(): boolean;
export declare function openNativeSubagentSession(opts: NativeSessionOpenOptions): Promise<NativeSubagentSession>;
export declare function getVerbatimSystemPrompt(agentName: NativeEpochAgent): string;
export declare function getLastAcpRunTelemetry(): LastAcpRunTelemetry | null;
export declare function setPendingStage1Context(summary: string): void;
export declare function recordExternalAcpActorStart(input: {
	sessionID: string;
	parentSessionID?: string;
	agentName: NativeEpochAgent;
	description: string;
	acpSessionId?: string;
}): string;
export declare function recordExternalAcpActorFinish(input: {
	actorID: string;
	sessionDir: string;
	telemetry: LastAcpRunTelemetry;
}): void;
export declare function sanitizeSingleLineSummary(raw: string, maxChars?: number): string;
export declare function createProductionEventBus(opts: {
	memoryRoot: string;
	projectId: string;
	tdaiBaseUrl?: string;
	cortexTelemetryPath?: string;
	disableHttpMirror?: boolean;
	journalPath?: string;
}): EpochMemoryEventBus;
export declare function buildMemoryEventEnvelope(input: {
	kind: string;
	convId: string;
	domainSlug?: string;
	agentId?: string;
	taskId?: string;
	acpAgentName?: string;
	artifactPath: string;
	watermarkStep: number;
	contentForHash?: string;
	sha16?: string;
	metadata?: Record<string, unknown>;
}): Record<string, unknown>;
export declare function computeSha16(content: string): string;
export declare function publishDistilledSkillToTdai(input: {
	skillPath: string;
	slug: string;
	tdaiBaseUrl?: string;
}): Promise<{ ok: boolean; code: string; detail: string }>;
export declare function writeGraceFallback2888(input: {
	convId: string;
	projectId: string;
	memoryRoot: string;
	reason: string;
	activeIntentQuote?: string;
	preservedPriorBody?: string;
}): Promise<GraceFallbackResult>;
export declare function runUpstreamCheckpointStart(input: {
	sessionId: string;
	projectId: string;
	worktree: string;
	memoryRoot: string;
	stage1Context?: string;
	providerId?: string;
	modelId?: string;
}): Promise<{ ok: boolean; ran: boolean; detail: string; telemetry: LastAcpRunTelemetry | null }>;
export declare function buildUpstreamRebuildPrompt(input: {
	sessionId: string;
	projectId: string;
	worktree: string;
	memoryRoot: string;
}): Promise<string>;
export declare function evaluateMaintenanceCadence(
	memoryRoot: string,
): Promise<{ dreamDue: boolean; distillDue: boolean }>;
export declare function runSubagentProgressCheck(input: {
	sessionId: string;
	taskId: string;
	actorId: string;
	memoryRoot: string;
	projectId: string;
	worktree: string;
}): Promise<{ continue: boolean; reason?: string }>;
export declare const Config: {
	loadSync(): {
		checkpoint?: { fork?: boolean; maxTokens?: number; retryMax?: number };
		memory?: { disable_write?: boolean; write?: boolean };
		dream?: { auto?: boolean; interval_days?: number };
		distill?: { auto?: boolean; interval_days?: number };
		acpSubagent?: { model?: string; timeoutSec?: number; maintenanceTimeoutSec?: number; banPrintFlag?: boolean };
		enableSemanticaV7?: boolean;
	};
	resolveAcpTimeoutSec(cfg?: unknown): number;
	resolveAcpMaintenanceTimeoutSec(cfg?: unknown): number;
};
export declare function defaultThresholdsFor(contextLimit: number): number[];
export declare function resolveThresholds(cfg: unknown, contextLimit: number): number[];
