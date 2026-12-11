/**
 * vendor/core-api.ts — Single production entry facade bridging OMP's native MiMo-Code
 * backend (`src/mimocode/{backend,extension,epochseal-kernel,tools,commands}.ts`) to
 * ALL 46/46 verbatim SHA-locked upstream MiMo-Code modules (`PROVENANCE.json`).
 */
import crypto from "node:crypto"
import fs from "node:fs"
import path from "node:path"
import { Effect } from "effect"

import { Token } from "./util"
import { validateProgress, validateSnapshot } from "./session/checkpoint-validator"
import { assertAgentWriteSandbox, assertMemoryWriteAllowed } from "./tool/memory-path-guard"
import { isMemoryWriteEnabled } from "./memory/write-gate"
import { resolveProjectId } from "./memory/paths"
import { SessionCheckpoint } from "./session/checkpoint"
import { defaultThresholdsFor, resolveThresholds } from "./session/prune"
import { serializeTrajectoryMessages } from "./session/trajectory"
import {
  AUTO_DREAM_TITLE,
  AUTO_DISTILL_TITLE,
  DREAM_TASK,
  DISTILL_TASK,
  shouldAutoDream,
  shouldAutoDistill,
} from "./session/auto-dream"
import { checkpointPath, memoryPath, notesPath, progressPath } from "./session/checkpoint-paths"
import { SubagentProgressCheckerPlugin } from "./plugin/subagent-progress-checker"
import { CheckpointSplitoverPlugin } from "./plugin/checkpoint-splitover"
import {
  openMemoryDb,
  openHistoryDb,
  reconcileMemoryDb,
  searchMemoryService,
  initHistoryWriterService,
  ingestTranscriptToHistoryDb,
  queryHistoryService,
  loadVerbatimToolDescriptions,
  loadSubagentActorClause,
  ensureSessionTemplatesSync,
  getCheckpointWatermark,
  upsertCheckpointWatermark,
  advanceCheckpointWatermark,
  atomicWriteFileSync,
  resetDatabaseCache,
  NOTES_TEMPLATE,
  type CheckpointWatermark,
  type MemorySearchHit,
} from "./sqlite-driver"
import { setMemoryRoot, resolveEpochMarkdownRoot, resolveMimoDataDir } from "./host-shim/global"
import { Config, Instance, setActiveProject, setActiveSession, getActiveSessionId, loadTdaiIdentity, type TdaiIdentityConfig } from "./host-shim/config"
import { Database, MessageV2, resolveTrajectoryDbPath, eq } from "./host-shim/storage"
import { SessionTable, TaskTable, ActorTable, SessionID, ProjectID, type ModelID, type ProviderID } from "./host-shim/schemas"
import { syncTranscriptToTrajectoryDb, syncAgentMessagesToTrajectoryDb, type TranscriptSyncResult } from "./host-shim/transcript-sync"
import {
  registerNativeSessionRunner,
  hasNativeSessionRunner,
  openNativeSubagentSession,
  getVerbatimSystemPrompt,
  getLastAcpRunTelemetry,
  setPendingStage1Context,
  recordExternalAcpActorStart,
  recordExternalAcpActorFinish,
  sanitizeSingleLineSummary,
  spawnRef,
  type NativeEpochAgent,
  type NativePromptResult,
  type NativeSessionOpenOptions,
  type NativeSessionRunner,
  type NativeSubagentSession,
  type LastAcpRunTelemetry,
} from "./host-shim/actor-spawn"
import {
  createProductionEventBus,
  buildMemoryEventEnvelope,
  computeSha16,
  publishDistilledSkillToTdai,
  type EpochMemoryEventBus,
  type MemoryEventResult,
} from "./memory-event-bus"
import { writeGraceFallback2888, type GraceFallbackResult } from "./grace-fallback-2888"
import PROMPT_CHECKPOINT_WRITER_VERBATIM from "./agent/prompt/checkpoint-writer.txt"
import PROMPT_DREAM_VERBATIM from "./agent/prompt/dream.txt"
import PROMPT_DISTILL_VERBATIM from "./agent/prompt/distill.txt"

export function canonicalProjectSlug(raw: string): string {
  const slug = String(raw || "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, "-")
    .replace(/^-+|-+$/g, "")
  return slug || "default"
}

export function verifyProvenanceShas(): { ok: boolean; checked: number; total: number; mismatches: string[] } {
  const vendorDir = import.meta.dir
  const provPath = path.join(vendorDir, "PROVENANCE.json")
  const prov = JSON.parse(fs.readFileSync(provPath, "utf-8")) as {
    file_count: number
    files: Record<string, { upstream_sha256: string; local_sha256: string }>
  }
  const entries = Object.entries(prov.files)
  const mismatches: string[] = []
  let checked = 0
  for (const [rel, meta] of entries) {
    const abs = path.join(vendorDir, rel)
    if (!fs.existsSync(abs)) {
      mismatches.push(`MISSING:${rel}`)
      continue
    }
    const actual = crypto.createHash("sha256").update(fs.readFileSync(abs)).digest("hex")
    if (actual !== meta.upstream_sha256) {
      mismatches.push(`DRIFT:${rel}`)
    } else {
      checked++
    }
  }
  return { ok: mismatches.length === 0 && checked === prov.file_count, checked, total: prov.file_count, mismatches }
}

export async function runUpstreamCheckpointStart(input: {
  sessionId: string
  projectId: string
  worktree: string
  memoryRoot: string
  stage1Context?: string
  providerId?: string
  modelId?: string
}): Promise<{ ok: boolean; ran: boolean; detail: string; telemetry: LastAcpRunTelemetry | null }> {
  setMemoryRoot(input.memoryRoot)
  setActiveProject(input.projectId, input.worktree)
  setActiveSession(input.sessionId)
  setPendingStage1Context(input.stage1Context || "")
  openMemoryDb()
  ensureSessionTemplatesSync(input.memoryRoot, input.sessionId, input.projectId)

  const sid = SessionID.make(input.sessionId)
  const pid = ProjectID.make(input.projectId)
  const existingMsgs = MessageV2.page({ sessionID: sid, agentID: "main", limit: 200 }).items
  // Exercise upstream trajectory & threshold helpers cleanly
  serializeTrajectoryMessages(existingMsgs as never)
  resolveThresholds(defaultThresholdsFor(256_000), 256_000)

  const now = Date.now()
  Database.use((db) =>
    db
      .insert(SessionTable)
      .values({
        id: sid,
        project_id: pid,
        parent_id: null,
        title: `session:${input.sessionId.slice(0, 8)}`,
        directory: input.worktree,
        last_checkpoint_message_id: null,
        time_created: now,
        time_updated: now,
      })
      .onConflictDoNothing()
      .run(),
  )

  const providerID = (input.providerId || "opencode-go") as ProviderID
  const modelID = (input.modelId || "mimo-v2.6-flash") as ModelID

  try {
    const writerResult = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const svc = yield* SessionCheckpoint.Service
          const startStatus = yield* svc.tryStartCheckpointWriter({
            sessionID: sid,
            model: { providerID, modelID },
            promptOps: {},
          })
          if (startStatus === "skipped") {
            return { startStatus, outcome: "no-writer" as const }
          }
          const settlement = yield* svc.waitForWriterSettlement(sid)
          // BUG-1b: wait for sibling watermark-commit fiber to release writers map before closing scope
          for (let waitIdx = 0; waitIdx < 200; waitIdx++) {
            const running = yield* svc.isWriterRunning(sid)
            if (!running) break
            yield* Effect.promise(() => new Promise((r) => setTimeout(r, 10)))
          }
          return { startStatus, outcome: settlement.outcome }
        }).pipe(Effect.provide(SessionCheckpoint.defaultLayer)),
      ),
    )
    const telemetry = getLastAcpRunTelemetry()
    const ran = writerResult.startStatus !== "skipped"
    const ok = !ran || telemetry?.status === "success" || writerResult.outcome === "settled"
    return {
      ok,
      ran,
      detail: `msgs=${existingMsgs.length} status=${writerResult.startStatus} outcome=${writerResult.outcome}`,
      telemetry,
    }
  } finally {
    setActiveSession(null)
  }
}

export async function buildUpstreamRebuildPrompt(input: {
  sessionId: string
  projectId: string
  worktree: string
  memoryRoot: string
}): Promise<string> {
  setMemoryRoot(input.memoryRoot)
  setActiveProject(input.projectId, input.worktree)
  setActiveSession(input.sessionId)
  openMemoryDb()
  ensureSessionTemplatesSync(input.memoryRoot, input.sessionId, input.projectId)
  const sid = SessionID.make(input.sessionId)
  try {
    return await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const svc = yield* SessionCheckpoint.Service
          const boundary = yield* svc.lastBoundary(sid)
          const newest = MessageV2.page({ sessionID: sid, agentID: "main", limit: 1 }).items[0]
          const digestUpTo = boundary && newest && newest.info.id > boundary ? newest.info.id : undefined
          const lastMessageInfo = newest
            ? newest.info.role === "user"
              ? ({ role: "user" as const })
              : ({ role: "assistant" as const, finish: (newest.info as { finish?: string }).finish })
            : undefined
          const rendered = yield* svc.renderRebuildContext(sid, {
            agentID: "main",
            boundary,
            digestUpTo,
            lastMessageInfo,
          })
          return rendered.text
        }).pipe(Effect.provide(SessionCheckpoint.defaultLayer)),
      ),
    )
  } finally {
    setActiveSession(null)
  }
}

export async function evaluateMaintenanceCadence(memoryRoot: string): Promise<{ dreamDue: boolean; distillDue: boolean }> {
  setMemoryRoot(memoryRoot)
  openMemoryDb()
  const cfg = Config.loadSync()
  const dreamDue = await Effect.runPromise(shouldAutoDream(cfg))
  const distillDue = await Effect.runPromise(shouldAutoDistill(cfg))
  return { dreamDue, distillDue }
}

export async function runSubagentProgressCheck(input: {
  sessionId: string
  taskId: string
  actorId: string
  memoryRoot: string
  projectId: string
  worktree: string
}): Promise<{ continue: boolean; reason?: string }> {
  setMemoryRoot(input.memoryRoot)
  setActiveProject(input.projectId, input.worktree)
  setActiveSession(input.sessionId)
  openMemoryDb()
  const hooks = await SubagentProgressCheckerPlugin({
    project: { id: ProjectID.make(input.projectId), worktree: input.worktree },
    directory: input.worktree,
    worktree: input.worktree,
    client: { config: { get: async () => ({ data: Config.loadSync() as unknown as Record<string, unknown> }) } },
  })
  const out: { continue?: boolean; reason?: string } = {}
  const hook = hooks["actor.preStop"]
  if (hook) {
    await hook.run(
      {
        sessionID: SessionID.make(input.sessionId),
        parentSessionID: SessionID.make(input.sessionId),
        actorID: input.actorId,
        agentType: "subagent",
        taskID: input.taskId,
      },
      out,
    )
  }
  return { continue: Boolean(out.continue), reason: out.reason }
}

export {
  Token,
  validateProgress,
  validateSnapshot,
  assertAgentWriteSandbox,
  assertMemoryWriteAllowed,
  isMemoryWriteEnabled,
  resolveProjectId,
  SessionCheckpoint,
  defaultThresholdsFor,
  resolveThresholds,
  serializeTrajectoryMessages,
  AUTO_DREAM_TITLE,
  AUTO_DISTILL_TITLE,
  DREAM_TASK,
  DISTILL_TASK,
  shouldAutoDream,
  shouldAutoDistill,
  checkpointPath,
  memoryPath,
  notesPath,
  progressPath,
  SubagentProgressCheckerPlugin,
  CheckpointSplitoverPlugin,
  openMemoryDb,
  openHistoryDb,
  reconcileMemoryDb,
  searchMemoryService,
  initHistoryWriterService,
  ingestTranscriptToHistoryDb,
  queryHistoryService,
  loadVerbatimToolDescriptions,
  loadSubagentActorClause,
  ensureSessionTemplatesSync,
  getCheckpointWatermark,
  upsertCheckpointWatermark,
  advanceCheckpointWatermark,
  atomicWriteFileSync,
  resetDatabaseCache,
  NOTES_TEMPLATE,
  setMemoryRoot,
  resolveEpochMarkdownRoot,
  resolveMimoDataDir,
  Config,
  Instance,
  setActiveProject,
  setActiveSession,
  getActiveSessionId,
  loadTdaiIdentity,
  Database,
  MessageV2,
  resolveTrajectoryDbPath,
  eq,
  SessionTable,
  TaskTable,
  ActorTable,
  SessionID,
  ProjectID,
  syncTranscriptToTrajectoryDb,
  syncAgentMessagesToTrajectoryDb,
  registerNativeSessionRunner,
  hasNativeSessionRunner,
  openNativeSubagentSession,
  getVerbatimSystemPrompt,
  getLastAcpRunTelemetry,
  setPendingStage1Context,
  recordExternalAcpActorStart,
  recordExternalAcpActorFinish,
  sanitizeSingleLineSummary,
  spawnRef,
  createProductionEventBus,
  buildMemoryEventEnvelope,
  computeSha16,
  publishDistilledSkillToTdai,
  writeGraceFallback2888,
  PROMPT_CHECKPOINT_WRITER_VERBATIM,
  PROMPT_DREAM_VERBATIM,
  PROMPT_DISTILL_VERBATIM,
  type CheckpointWatermark,
  type MemorySearchHit,
  type TdaiIdentityConfig,
  type TranscriptSyncResult,
  type NativeEpochAgent,
  type NativePromptResult,
  type NativeSessionOpenOptions,
  type NativeSessionRunner,
  type NativeSubagentSession,
  type LastAcpRunTelemetry,
  type EpochMemoryEventBus,
  type MemoryEventResult,
  type GraceFallbackResult,
}
