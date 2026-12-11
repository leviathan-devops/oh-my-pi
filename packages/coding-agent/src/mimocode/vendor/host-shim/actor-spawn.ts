/**
 * host-shim/actor-spawn.ts — OMP Native In-Process Subagent Driver (`createAgentSession`),
 * `spawnRef`, `prefixCaptureRef`, `ActorRegistry`, `TaskRegistry`, `Session`, `WriterCachePerf`,
 * and `Tool.define`.
 *
 * ZERO CLI print-flag scripting anywhere in this file.
 * Every MiMo-Code writer (`checkpoint-writer`, `dream`, `distill`) runs inside an isolated
 * in-process OMP `AgentSession` loaded with the VERBATIM upstream prompt from
 * `agent/prompt/{checkpoint-writer,dream,distill}.txt`, scoped write/bash guardrails, and
 * prefix-cached Turn-2 retries inside the exact same live child session.
 */
import crypto from "node:crypto"
import fs from "node:fs"
import path from "node:path"
import { Context, Deferred, Effect, Layer } from "effect"
import {
  ActorTable,
  MessageTable,
  PartTable,
  SessionTable,
  TaskTable,
  MessageID,
  PartID,
  SessionID,
  type ModelID,
  type ProviderID,
  type MessageV2Types,
} from "./schemas"
import { Database, and, asc, desc, eq, gte, lt } from "./storage"
import { Config, Instance, getActiveSessionId } from "./config"
import { resolveEpochMarkdownRoot, resolveMimoDataDir } from "./global"
import { emitBusEventSync } from "./bus"
import { CheckpointSplitoverPlugin } from "../plugin/checkpoint-splitover"
import { serializeTrajectoryMessages, userQueryText, assistantFinalText, sessionErrorText } from "../session/trajectory"
import type { ActorStopOutput } from "./mimo-plugin"
import PROMPT_CHECKPOINT_WRITER_VERBATIM from "../agent/prompt/checkpoint-writer.txt"
import PROMPT_DREAM_VERBATIM from "../agent/prompt/dream.txt"
import PROMPT_DISTILL_VERBATIM from "../agent/prompt/distill.txt"

// ── Types matching upstream `@/actor/spawn` & `@/tool/actor` ────────────────

export interface FailureInfo {
  kind: "transient" | "deterministic" | "timeout" | "overflow"
  name: string
  message: string
  retryable: boolean
}

export type AgentOutcome =
  | { status: "success"; acpSessionId?: string; cachedReadTokens?: number; turns?: number }
  | { status: "failure"; failure: FailureInfo; acpSessionId?: string }
  | { status: "cancelled" }

export interface ForkContext {
  system?: string
  tools?: readonly string[]
  inheritedMessages: Array<{ role: string; content: string }>
  parentPermission?: Record<string, unknown>
  watermarkMsgID: MessageID
  model: { providerID: ProviderID; modelID: ModelID }
}

export interface ActorPromptOps {
  prompt?: (input: Record<string, unknown>) => Promise<unknown>
}

export interface SpawnInput {
  mode: "subagent"
  sessionID: SessionID
  parentSessionID?: SessionID
  agentType: string
  description: string
  task: string
  context?: string
  tools?: readonly string[]
  model?: { providerID: ProviderID; modelID: ModelID }
  background?: boolean
  forkContext?: ForkContext
}

export interface SpawnResult {
  actorID: string
  outcome: Deferred.Deferred<AgentOutcome>
}

export interface ActorSpawner {
  readonly spawn: (input: SpawnInput) => Effect.Effect<SpawnResult>
}

export const WriterCachePerf = {
  type: "actor.writer.cache_perf" as const,
}

export type NativeEpochAgent = "epochseal-checkpoint-writer" | "epochseal-dream" | "epochseal-distill"

export function mapAgentTypeToNativePluginAgent(agentType: string): NativeEpochAgent {
  const clean = agentType.trim().toLowerCase()
  if (clean === "dream" || clean === "epochseal-dream") return "epochseal-dream"
  if (clean === "distill" || clean === "epochseal-distill") return "epochseal-distill"
  return "epochseal-checkpoint-writer"
}

export function getVerbatimSystemPrompt(agentName: NativeEpochAgent): string {
  if (agentName === "epochseal-dream") return PROMPT_DREAM_VERBATIM
  if (agentName === "epochseal-distill") return PROMPT_DISTILL_VERBATIM
  return PROMPT_CHECKPOINT_WRITER_VERBATIM
}

export interface NativePromptResult {
  stopReason: string
  cachedReadTokens: number
  textOutput: string
  toolCalls: string[]
}

export interface NativeSubagentSession {
  readonly agentName: NativeEpochAgent
  readonly modelId: string
  readonly sessionId: string
  prompt(text: string, timeoutMs: number): Promise<NativePromptResult>
  close(): Promise<void>
}

export interface NativeSessionOpenOptions {
  agentName: NativeEpochAgent
  cwd: string
  allowedWriteRoots: readonly string[]
  systemPromptText: string
  modelRole: "smol" | "task"
  timeoutMs: number
}

export type NativeSessionRunner = (opts: NativeSessionOpenOptions) => Promise<NativeSubagentSession>

let registeredNativeRunner: NativeSessionRunner | null = null

export function registerNativeSessionRunner(runner: NativeSessionRunner | null): void {
  registeredNativeRunner = runner
}

export function hasNativeSessionRunner(): boolean {
  return registeredNativeRunner !== null
}

export async function openNativeSubagentSession(opts: NativeSessionOpenOptions): Promise<NativeSubagentSession> {
  if (!registeredNativeRunner) {
    throw new Error(
      "OMP_MIMOCODE_RUNNER_UNREGISTERED: native in-process createAgentSession runner is not registered. Call registerOmpNativeSessionRunner() before spawning MiMo-Code subagents.",
    )
  }
  return registeredNativeRunner(opts)
}

export function sanitizeSingleLineSummary(raw: string, maxChars = 120): string {
  const cleaned = String(raw || "")
    .replace(/\r?\n+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
  if (!cleaned) return "checkpoint-writer"
  return cleaned.length > maxChars ? cleaned.slice(0, maxChars - 1).trimEnd() + "…" : cleaned
}

export interface LastAcpRunTelemetry {
  agentName: NativeEpochAgent
  acpSessionId: string
  turns: number
  cachedReadTokens: number
  toolCalls: string[]
  splitoverTriggered: boolean
  retryReasons: string[]
  status: "success" | "failure"
  error?: string
}

let lastAcpRun: LastAcpRunTelemetry | null = null
let pendingStage1Context = ""

export function getLastAcpRunTelemetry(): LastAcpRunTelemetry | null {
  return lastAcpRun
}

export function setPendingStage1Context(summary: string): void {
  pendingStage1Context = summary.trim()
}

export function recordExternalAcpActorStart(input: {
  sessionID: SessionID
  parentSessionID?: SessionID
  agentName: NativeEpochAgent
  description: string
  acpSessionId?: string
}): string {
  const actorID = `act_${crypto.randomBytes(6).toString("hex")}`
  const now = Date.now()
  Database.use((db) =>
    db
      .insert(ActorTable)
      .values({
        actor_id: actorID,
        session_id: input.sessionID,
        parent_session_id: input.parentSessionID ?? input.sessionID,
        agent: input.agentName,
        description: sanitizeSingleLineSummary(input.description, 120),
        status: "running",
        acp_session_id: input.acpSessionId ?? null,
        time_created: now,
        time_updated: now,
      })
      .onConflictDoUpdate({
        target: ActorTable.actor_id,
        set: { status: "running", acp_session_id: input.acpSessionId ?? null, time_updated: now },
      })
      .run(),
  )
  return actorID
}

export function recordExternalAcpActorFinish(input: {
  actorID: string
  sessionDir: string
  telemetry: LastAcpRunTelemetry
}): void {
  Database.use((db) =>
    db
      .update(ActorTable)
      .set({
        status: input.telemetry.status === "success" ? "completed" : "failed",
        acp_session_id: input.telemetry.acpSessionId || null,
        time_updated: Date.now(),
      })
      .where(eq(ActorTable.actor_id, input.actorID))
      .run(),
  )
  lastAcpRun = input.telemetry
  appendAcpSessionAudit(input.sessionDir, input.telemetry)
}

function appendAcpSessionAudit(sessionDir: string, rec: LastAcpRunTelemetry): void {
  try {
    fs.mkdirSync(sessionDir, { recursive: true })
    fs.appendFileSync(
      path.join(sessionDir, ".acp-sessions.jsonl"),
      JSON.stringify({ ...rec, timestamp: new Date().toISOString() }) + "\n",
      "utf-8",
    )
  } catch (err) {
    console.error("[omp.mimocode.subagent] failed to persist .acp-sessions.jsonl:", err)
  }
}

function formatDeltaContextForPrompt(forkCtx?: ForkContext): string {
  if (!forkCtx || !forkCtx.inheritedMessages || forkCtx.inheritedMessages.length === 0) return ""
  const lines: string[] = [
    "",
    "## Session Delta Since Last Checkpoint (cold-start fork=false)",
    `Watermark messageID: ${forkCtx.watermarkMsgID}`,
  ]
  for (const m of forkCtx.inheritedMessages.slice(-40)) {
    const body = String(m.content || "").trim()
    if (!body) continue
    lines.push(`- [${m.role}] ${body.slice(0, 600)}`)
  }
  return lines.join("\n")
}

async function executeNativeSpawnLifecycle(input: SpawnInput, actorID: string): Promise<AgentOutcome> {
  const cfg = Config.loadSync()
  const agentName = mapAgentTypeToNativePluginAgent(input.agentType)
  const isMaintenance = agentName === "epochseal-dream" || agentName === "epochseal-distill"
  const timeoutMs = Math.max(
    10_000,
    (isMaintenance ? Config.resolveAcpMaintenanceTimeoutSec(cfg) : Config.resolveAcpTimeoutSec(cfg)) * 1000,
  )
  const retryMax = Math.max(1, cfg.checkpoint?.retryMax ?? 2)
  const parentSessionID = input.parentSessionID ?? input.sessionID

  const mdRoot = resolveEpochMarkdownRoot()
  const dataDir = resolveMimoDataDir()
  const sessionDir = path.join(mdRoot, "sessions", parentSessionID)
  fs.mkdirSync(sessionDir, { recursive: true })

  const now = Date.now()
  Database.use((db) =>
    db
      .insert(ActorTable)
      .values({
        actor_id: actorID,
        session_id: input.sessionID,
        parent_session_id: parentSessionID,
        agent: agentName,
        description: sanitizeSingleLineSummary(input.description, 120),
        status: "running",
        acp_session_id: null,
        time_created: now,
        time_updated: now,
      })
      .onConflictDoUpdate({
        target: ActorTable.actor_id,
        set: { status: "running", time_updated: now },
      })
      .run(),
  )

  let child: NativeSubagentSession | null = null
  const retryReasons: string[] = []
  let splitoverTriggered = false
  let totalCachedReadTokens = 0
  let turns = 0
  const allToolCalls: string[] = []

  try {
    const allowedWriteRoots = [mdRoot, dataDir]
    if (agentName === "epochseal-distill") {
      const ompAgentDir = process.env.OMP_AGENT_DIR || path.join(process.env.HOME || "", ".omp", "agent")
      if (ompAgentDir) allowedWriteRoots.push(path.join(ompAgentDir, "managed-skills"))
    }
    child = await openNativeSubagentSession({
      agentName,
      cwd: sessionDir,
      allowedWriteRoots,
      systemPromptText: getVerbatimSystemPrompt(agentName),
      modelRole: isMaintenance ? "task" : "smol",
      timeoutMs,
    })

    Database.use((db) =>
      db
        .update(ActorTable)
        .set({ acp_session_id: child!.sessionId, time_updated: Date.now() })
        .where(eq(ActorTable.actor_id, actorID))
        .run(),
    )

    const deltaSection = formatDeltaContextForPrompt(input.forkContext)
    const stage1Block = pendingStage1Context
      ? `\n\n## Stage-1 System One (:8090) Classified Durable Facts (Prefilter Kept)\n${pendingStage1Context}\n`
      : ""
    const validatorReminder =
      agentName === "epochseal-checkpoint-writer"
        ? "\n\n## Validator Format Requirement (session/checkpoint-validator.ts)\nEnsure line 1 of checkpoint.md is `Topic: <≤80-char summary>` (no leading `#`) and preserve the sub-sections `### Execution context`, `### Live resources`, `### Session metadata`, `### Discovered`, and `### Dead ends` in order under the 11 `## §1..§11` headings.\n"
        : ""
    const ckptFilePath = path.join(sessionDir, "checkpoint.md")
    const notesFilePath = path.join(sessionDir, "notes.md")
    const hashFile = (p: string): string =>
      fs.existsSync(p) ? crypto.createHash("sha256").update(fs.readFileSync(p)).digest("hex") : ""
    const ckptHashBefore = hashFile(ckptFilePath)
    const ckptBytesBefore = fs.existsSync(ckptFilePath) ? fs.statSync(ckptFilePath).size : 0
    const notesBefore = fs.existsSync(notesFilePath) ? fs.readFileSync(notesFilePath, "utf-8") : ""
    const notesHadEntries = /\n## \[/.test(notesBefore)
    const hasIncomingWork = Boolean(deltaSection || stage1Block || notesHadEntries)
    const ckptWriteHint =
      ckptBytesBefore >= 1800
        ? "Because `CHECKPOINT_PATH` already contains populated `§1..§11` sections, update ONLY the changed sections using targeted `edit` calls rather than rewriting the whole file from scratch"
        : "commit the full updated `CHECKPOINT_PATH` in ONE `write` call"

    const ompToolMapping =
      "\n\n## OMP Native Tool Mapping\n" +
      "- Use your built-in OMP tools `read`, `edit`, `write`, `grep`, `find`, and read-only `bash` (`sqlite3 -readonly ...`) directly.\n" +
      (agentName === "epochseal-checkpoint-writer"
        ? "- Populate `## §4 Task tree` strictly from any `SUBAGENT PROGRESS` block above (or `(none)` if absent). " +
          (notesHadEntries
            ? `Read \`CHECKPOINT_PATH\`, \`MEMORY_PATH\`, and \`NOTES_PATH\`, then ${ckptWriteHint} and reset \`NOTES_PATH\` to the exact 2-line template. `
            : `\`NOTES_PATH\` is currently the empty 2-line template (0 entries) — do NOT edit \`NOTES_PATH\`. Read \`CHECKPOINT_PATH\` and ${ckptWriteHint}. `) +
          "Once the edit/write succeeds, reply with a single short line `CHECKPOINT_UPDATED` and stop immediately.\n"
        : "- Use `bash` strictly with `sqlite3 -readonly <db>` for trajectory queries and `write`/`edit` inside the allowed memory/skills root.\n")

    const turn1Prompt = input.task + deltaSection + stage1Block + validatorReminder + ompToolMapping
    const r1 = await child.prompt(turn1Prompt, timeoutMs)
    turns += 1
    totalCachedReadTokens += r1.cachedReadTokens
    allToolCalls.push(...r1.toolCalls)

    // Real upstream CheckpointSplitoverPlugin `actor.preStop` validation + SAME-SESSION Turn-2 retry
    if (agentName === "epochseal-checkpoint-writer") {
      const hooks = await CheckpointSplitoverPlugin({
        project: { id: Instance.project.id, worktree: Instance.worktree },
        directory: Instance.directory,
        worktree: Instance.worktree,
        client: { config: { get: async () => ({ data: cfg as unknown as Record<string, unknown> }) } },
      })
      const preStop = hooks["actor.preStop"]
      if (preStop) {
        for (let attempt = 0; attempt <= retryMax; attempt++) {
          const out: ActorStopOutput = {}
          await preStop.run(
            {
              sessionID: input.sessionID,
              parentSessionID,
              actorID,
              agentType: "checkpoint-writer",
            },
            out,
          )
          if (!out.continue || !out.reason) {
            const ckptHashAfter = hashFile(ckptFilePath)
            const notesAfter = fs.existsSync(notesFilePath) ? fs.readFileSync(notesFilePath, "utf-8") : ""
            if (hasIncomingWork && ckptHashAfter === ckptHashBefore) {
              out.continue = true
              out.reason =
                "CHECKPOINT_NOT_UPDATED: CHECKPOINT_PATH on disk was not modified. Use native `edit` or `write` to update CHECKPOINT_PATH with the new session progress and Stage-1 facts now."
            } else if (notesHadEntries && /\n## \[/.test(notesAfter)) {
              out.continue = true
              out.reason =
                "NOTES_NOT_RECONCILED: NOTES_PATH still has unreconciled entries. Fold them into CHECKPOINT_PATH or MEMORY_PATH and overwrite NOTES_PATH with the exact 2-line NOTES_TEMPLATE using `write`."
            }
          }
          if (!out.continue || !out.reason) {
            break
          }
          retryReasons.push(out.reason)
          if (out.reason.includes("extract") || out.reason.includes("budget") || out.reason.includes("spill")) {
            splitoverTriggered = true
          }
          if (attempt >= retryMax) {
            throw new Error(`CHECKPOINT_VALIDATION_EXHAUSTED: ${out.reason.slice(0, 260)}`)
          }
          // Turn 2+ inside the EXACT SAME live in-process child session (prefix-cached!)
          const rNext = await child.prompt(out.reason, timeoutMs)
          turns += 1
          totalCachedReadTokens += rNext.cachedReadTokens
          allToolCalls.push(...rNext.toolCalls)
        }
      }
    }

    const sid = child.sessionId
    await child.close()
    child = null

    Database.use((db) =>
      db
        .update(ActorTable)
        .set({ status: "completed", time_updated: Date.now() })
        .where(eq(ActorTable.actor_id, actorID))
        .run(),
    )

    lastAcpRun = {
      agentName,
      acpSessionId: sid,
      turns,
      cachedReadTokens: totalCachedReadTokens,
      toolCalls: allToolCalls,
      splitoverTriggered,
      retryReasons,
      status: "success",
    }
    appendAcpSessionAudit(sessionDir, lastAcpRun)
    return { status: "success", acpSessionId: sid, cachedReadTokens: totalCachedReadTokens, turns }
  } catch (err) {
    const errMsg = err instanceof Error ? err.message : String(err)
    const sid = child?.sessionId ?? ""
    if (child) await child.close()

    Database.use((db) =>
      db
        .update(ActorTable)
        .set({ status: "failed", time_updated: Date.now() })
        .where(eq(ActorTable.actor_id, actorID))
        .run(),
    )

    const isTimeout = errMsg.includes("TIMEOUT") || errMsg.includes("AbortError")
    const isOverflow = errMsg.includes("OVERFLOW") || errMsg.includes("VALIDATION_EXHAUSTED")
    lastAcpRun = {
      agentName,
      acpSessionId: sid,
      turns,
      cachedReadTokens: totalCachedReadTokens,
      toolCalls: allToolCalls,
      splitoverTriggered,
      retryReasons,
      status: "failure",
      error: errMsg,
    }
    appendAcpSessionAudit(sessionDir, lastAcpRun)
    return {
      status: "failure",
      acpSessionId: sid,
      failure: {
        kind: isTimeout ? "timeout" : isOverflow ? "overflow" : "transient",
        name: isTimeout ? "SUBAGENT_TIMEOUT_2888" : "SUBAGENT_ERROR",
        message: errMsg,
        retryable: !isOverflow,
      },
    }
  }
}

export const defaultActorSpawner: ActorSpawner = {
  spawn(input: SpawnInput): Effect.Effect<SpawnResult> {
    return Effect.gen(function* () {
      const actorID = `act_${crypto.randomBytes(6).toString("hex")}`
      const outcome = yield* Deferred.make<AgentOutcome>()
      void executeNativeSpawnLifecycle(input, actorID)
        .then((res) => Effect.runPromise(Deferred.succeed(outcome, res)))
        .catch((err) =>
          Effect.runPromise(
            Deferred.succeed(outcome, {
              status: "failure",
              failure: {
                kind: "transient",
                name: "SUBAGENT_SPAWN_CRASH",
                message: String(err),
                retryable: true,
              },
            }),
          ),
        )
      return { actorID, outcome }
    })
  },
}

export const spawnRef: { current: ActorSpawner | undefined } = {
  current: defaultActorSpawner,
}

export type PrefixBuilder = (input: {
  sessionID: SessionID
  agentName: string
  providerID: ProviderID
  modelID: ModelID
  msgs: readonly MessageV2Types.WithParts[]
}) => Effect.Effect<{
  system: string
  tools: string[]
  inheritedMessages: Array<{ role: string; content: string }>
  parentPermission: Record<string, unknown>
}>

export const prefixCaptureRef: { current: PrefixBuilder | undefined } = {
  current: (input) =>
    Effect.sync(() => {
      const wireMsgs = serializeTrajectoryMessages([...input.msgs] as never)
      const inheritedMessages: Array<{ role: string; content: string }> = []
      for (let i = 0; i < input.msgs.length; i++) {
        const m = input.msgs[i]
        const wireParts = ((wireMsgs[i] as unknown as { parts?: MessageV2Types.Part[] })?.parts ?? m.parts) as MessageV2Types.Part[]
        const textBits: string[] = []
        if (m.info.role === "user") {
          const uq = userQueryText(wireParts as never).trim()
          if (uq) textBits.push(uq.slice(0, 600))
        } else {
          const af = assistantFinalText(m.info as never, wireParts as never)?.trim()
          if (af) textBits.push(af.slice(0, 600))
          const errTxt = sessionErrorText((m.info as { error?: unknown }).error as never)
          if (errTxt) textBits.push(`[error: ${errTxt.slice(0, 240)}]`)
        }
        for (const p of wireParts) {
          if (p.type === "tool") {
            const out = p.state.status === "completed" ? p.state.output.slice(0, 300) : p.state.status === "error" ? p.state.error.slice(0, 300) : ""
            textBits.push(`[tool:${p.tool}(${JSON.stringify(p.state.input ?? {}).slice(0, 180)}) -> ${out}]`)
          } else if (p.type === "file") {
            textBits.push(`[file:${(p as { url?: string }).url || "attachment"}]`)
          }
        }
        const joined = textBits.join("\n").trim()
        if (joined) inheritedMessages.push({ role: m.info.role, content: joined })
      }
      return {
        system: `agent=${input.agentName}`,
        tools: ["read", "edit", "write", "bash", "grep", "find"],
        inheritedMessages,
        parentPermission: { memoryWrite: true },
      }
    }),
}

// ── ActorRegistry, TaskRegistry, Session & Tool.define ──────────────────────

export namespace ActorRegistry {
  export interface ActiveActor {
    actorID: string
    status: string
    description: string
    agent: string
    sessionID: SessionID
  }

  export interface Interface {
    readonly listActive: () => Effect.Effect<ActiveActor[]>
    readonly renderForAgent: (sessionID: SessionID) => Effect.Effect<string>
    readonly isSystemSpawned: (sessionID: SessionID, actorID: string) => Effect.Effect<boolean>
    readonly servesCheckpoint: (sessionID: SessionID, agentID?: string) => Effect.Effect<boolean>
  }

  export class Service extends Context.Service<Service, Interface>()("@opencode/ActorRegistry") {}

  export const layer: Layer.Layer<Service> = Layer.succeed(
    Service,
    Service.of({
      listActive: () =>
        Effect.sync(() => {
          const activeSid = getActiveSessionId()
          const staleCutoff = Date.now() - 10 * 60_000
          return Database.use((db) => {
            db.update(ActorTable)
              .set({ status: "failed", time_updated: Date.now() })
              .where(and(eq(ActorTable.status, "running"), lt(ActorTable.time_updated, staleCutoff)))
              .run()
            const conds = [eq(ActorTable.status, "running"), gte(ActorTable.time_updated, staleCutoff)]
            if (activeSid) {
              conds.push(eq(ActorTable.parent_session_id, SessionID.make(activeSid)))
            }
            return db
              .select()
              .from(ActorTable)
              .where(and(...conds))
              .orderBy(desc(ActorTable.time_created))
              .all()
              .map((r) => ({
                actorID: r.actor_id,
                status: r.status,
                description: sanitizeSingleLineSummary(r.description, 120),
                agent: r.agent,
                sessionID: r.session_id,
              }))
          })
        }),
      renderForAgent: (sessionID) =>
        Effect.sync(() => {
          const rows = Database.use((db) =>
            db
              .select()
              .from(ActorTable)
              .where(eq(ActorTable.parent_session_id, sessionID))
              .orderBy(desc(ActorTable.time_created))
              .limit(10)
              .all(),
          )
          if (rows.length === 0) return ""
          return rows.map((r) => `- ${r.actor_id} (${r.agent}, ${r.status}): ${r.description}`).join("\n")
        }),
      isSystemSpawned: (sessionID, actorID) =>
        Effect.sync(() => {
          if (actorID === "checkpoint-writer" || actorID === "dream" || actorID === "distill") return true
          const row = Database.use((db) =>
            db.select({ title: SessionTable.title }).from(SessionTable).where(eq(SessionTable.id, sessionID)).get(),
          )
          return row?.title === "Auto Dream" || row?.title === "Auto Distill"
        }),
      servesCheckpoint: (_sessionID, agentID) =>
        Effect.sync(() => {
          if (!agentID || agentID === "main" || agentID === "peer") return true
          return false
        }),
    }),
  )

  export const defaultLayer = layer
}

export namespace TaskRegistry {
  export interface TaskRecord {
    id: string
    session_id: SessionID
    parent_task_id: string | null
    status: string
    summary: string
    owner_actor_id: string | null
    time_created: number
    time_updated: number
  }

  export interface Interface {
    readonly list: (input: { session_id: SessionID; include_terminal?: boolean }) => Effect.Effect<TaskRecord[]>
    readonly create: (input: {
      id: string
      session_id: SessionID
      summary: string
      parent_task_id?: string | null
      status?: string
      owner_actor_id?: string | null
    }) => Effect.Effect<TaskRecord>
    readonly updateStatus: (id: string, status: string) => Effect.Effect<void>
  }

  export class Service extends Context.Service<Service, Interface>()("@opencode/TaskRegistry") {}

  export const layer: Layer.Layer<Service> = Layer.succeed(
    Service,
    Service.of({
      list: ({ session_id, include_terminal }) =>
        Effect.sync(() => {
          const rows = Database.use((db) =>
            db
              .select()
              .from(TaskTable)
              .where(eq(TaskTable.session_id, session_id))
              .orderBy(asc(TaskTable.time_created))
              .all(),
          )
          return include_terminal ? rows : rows.filter((r) => r.status !== "done" && r.status !== "abandoned")
        }),
      create: (input) =>
        Effect.sync(() => {
          const now = Date.now()
          const rec: TaskRecord = {
            id: input.id,
            session_id: input.session_id,
            parent_task_id: input.parent_task_id ?? null,
            status: input.status ?? "in_progress",
            summary: input.summary,
            owner_actor_id: input.owner_actor_id ?? null,
            time_created: now,
            time_updated: now,
          }
          Database.use((db) =>
            db
              .insert(TaskTable)
              .values(rec)
              .onConflictDoUpdate({
                target: TaskTable.id,
                set: { status: rec.status, summary: rec.summary, time_updated: now },
              })
              .run(),
          )
          return rec
        }),
      updateStatus: (id, status) =>
        Effect.sync(() => {
          Database.use((db) =>
            db.update(TaskTable).set({ status, time_updated: Date.now() }).where(eq(TaskTable.id, id)).run(),
          )
        }),
    }),
  )

  export const defaultLayer = layer
}

export namespace Session {
  export interface SessionInfo {
    id: SessionID
    projectID: ProjectID
    parentID?: SessionID
    title: string
    directory: string
    contextFrom?: MessageID
    contextWatermark?: MessageID
    time: { created: number; updated: number }
  }

  export interface Interface {
    readonly create: (input: { parentID?: SessionID; title?: string; projectID?: ProjectID; id?: SessionID }) => Effect.Effect<SessionInfo>
    readonly get: (sessionID: SessionID) => Effect.Effect<SessionInfo>
    readonly messages: (input: { sessionID: SessionID; limit?: number; agentID?: string }) => Effect.Effect<MessageV2Types.WithParts[]>
    readonly updateMessage: (info: MessageV2Types.Info) => Effect.Effect<MessageV2Types.Info>
    readonly updatePart: (part: MessageV2Types.Part) => Effect.Effect<MessageV2Types.Part>
  }

  export class Service extends Context.Service<Service, Interface>()("@opencode/Session") {}

  export const layer: Layer.Layer<Service> = Layer.succeed(
    Service,
    Service.of({
      create: (input) =>
        Effect.sync(() => {
          const now = Date.now()
          const id = input.id ?? SessionID.ascending()
          const projectID = input.projectID ?? Instance.project.id
          const rawTitle = input.title ?? ""
          const title = rawTitle === "Auto Dream" || rawTitle === "Auto Distill" ? rawTitle : sanitizeSingleLineSummary(rawTitle, 120)
          const directory = Instance.directory
          Database.use((db) =>
            db
              .insert(SessionTable)
              .values({
                id,
                project_id: projectID,
                parent_id: input.parentID ?? null,
                title,
                directory,
                last_checkpoint_message_id: null,
                time_created: now,
                time_updated: now,
              })
              .onConflictDoUpdate({
                target: SessionTable.id,
                set: { title, time_updated: now },
              })
              .run(),
          )
          return { id, projectID, parentID: input.parentID, title, directory, time: { created: now, updated: now } }
        }),
      get: (sessionID) =>
        Effect.sync(() => {
          const r = Database.use((db) =>
            db.select().from(SessionTable).where(eq(SessionTable.id, sessionID)).get(),
          )
          if (!r) {
            const now = Date.now()
            return {
              id: sessionID,
              projectID: Instance.project.id,
              title: "",
              directory: Instance.directory,
              time: { created: now, updated: now },
            }
          }
          return {
            id: r.id,
            projectID: r.project_id,
            parentID: r.parent_id ?? undefined,
            title: r.title,
            directory: r.directory,
            contextWatermark: r.last_checkpoint_message_id ?? undefined,
            time: { created: r.time_created, updated: r.time_updated },
          }
        }),
      messages: ({ sessionID, limit }) =>
        Effect.sync(() => {
          const msgRows = Database.use((db) =>
            db
              .select()
              .from(MessageTable)
              .where(eq(MessageTable.session_id, sessionID))
              .orderBy(asc(MessageTable.time_created))
              .all(),
          )
          const sliced = limit && msgRows.length > limit ? msgRows.slice(msgRows.length - limit) : msgRows
          return sliced.map((m) => {
            const parts = Database.use((db) =>
              db.select().from(PartTable).where(eq(PartTable.message_id, m.id)).orderBy(asc(PartTable.time_created)).all(),
            )
            return {
              info: { ...(m.data ?? {}), id: m.id, sessionID: m.session_id, time: { created: m.time_created } } as MessageV2Types.Info,
              parts: parts.map((p) => ({ ...(p.data ?? {}), id: p.id, messageID: p.message_id, sessionID: p.session_id })) as MessageV2Types.Part[],
            }
          })
        }),
      updateMessage: (info) =>
        Effect.sync(() => {
          const now = info.time?.created ?? Date.now()
          const id = info.id ?? MessageID.ascending()
          const row = { ...info, id }
          Database.use((db) =>
            db
              .insert(MessageTable)
              .values({
                id,
                session_id: info.sessionID,
                agent_id: info.agentID ?? info.agent ?? "main",
                time_created: now,
                data: row as unknown as Record<string, unknown>,
              })
              .onConflictDoUpdate({
                target: MessageTable.id,
                set: { data: row as unknown as Record<string, unknown> },
              })
              .run(),
          )
          return row
        }),
      updatePart: (part) =>
        Effect.sync(() => {
          const now = Date.now()
          const id = part.id ?? PartID.ascending()
          const row = { ...part, id }
          Database.use((db) =>
            db
              .insert(PartTable)
              .values({
                id,
                message_id: part.messageID,
                session_id: part.sessionID,
                time_created: now,
                data: row as unknown as Record<string, unknown>,
              })
              .onConflictDoUpdate({
                target: PartTable.id,
                set: { data: row as unknown as Record<string, unknown> },
              })
              .run(),
          )
          emitBusEventSync("message.part.updated", { part: row, time: now })
          return row
        }),
    }),
  )

  export const defaultLayer = layer
}

// ── Upstream `Tool.define` adapter used by `tool/memory.ts` & `tool/history.ts` ─

export interface ToolDef<P = any, R = any> {
  readonly id: string
  readonly init: Effect.Effect<
    {
      description: string
      parameters: P
      execute: (args: any, ctx: any) => Effect.Effect<any, any, any>
    },
    any,
    R
  >
}

export function define<P, R>(
  id: string,
  init: Effect.Effect<
    {
      description: string
      parameters: P
      execute: (args: any, ctx: any) => Effect.Effect<any, any, any>
    },
    any,
    R
  >,
): ToolDef<P, R> {
  return { id, init }
}
