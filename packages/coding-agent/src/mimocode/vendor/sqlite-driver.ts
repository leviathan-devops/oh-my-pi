/**
 * EpochSeal v6.3 — Real MiMo-Code Trajectory, Memory & History Service Facade (`sqlite-driver.ts`).
 *
 * Delegates directly to unmodified upstream `XiaomiMiMo/MiMo-Code @ a2ad358a` services:
 *   - `memory/index.ts` (`Memory.Service`, `memory/reconcile.ts`, `memory/service.ts`)
 *   - `history/index.ts` (`History.Service`, `history/service.ts`, `history/writer.ts`,
 *     `history/import.ts`, `history/extract.ts`, `history/chunk-write.ts`, `history/projection.ts`,
 *     `history/resolve.ts`)
 *   - `tool/memory.ts` (`MemoryTool`, `tool/memory.txt`, `tool/memory.checkpoint.txt`,
 *     `tool/checkpoint-description.ts`)
 *   - `tool/history.ts` (`HistoryTool`, `tool/history.txt`)
 *   - `host-shim/transcript-sync.ts` (`syncTranscriptToTrajectoryDb`, <5% generic tool rows)
 *
 * Backed by unified WAL SQLite (`epoch_trajectory.sqlite`) via `host-shim/storage.ts`.
 * Zero silent exception swallows.
 */
import { Database as BunSqlite } from "bun:sqlite"
import * as fs from "fs"
import * as path from "path"
import { Effect, Layer } from "effect"

import { setMemoryRoot, resolveEpochMarkdownRoot, resolveMimoDataDir } from "./host-shim/global"
import { Database, getTrajectoryDb, resetDatabaseCache, resolveTrajectoryDbPath } from "./host-shim/storage"
import { Config, Provider, setActiveProject } from "./host-shim/config"
import { Bus, emitBusEventSync } from "./host-shim/bus"
import { syncTranscriptToTrajectoryDb, sessionKeyPrefix, type TranscriptSyncResult } from "./host-shim/transcript-sync"

import { Memory } from "./memory"
import { reconcileMemory } from "./memory/reconcile"
import { History } from "./history"
import { extract as extractHistoryPart } from "./history/extract"
import { indexImportedParts } from "./history/import"
import * as HistoryWriter from "./history/writer"
import { MemoryTool } from "./tool/memory"
import { HistoryTool } from "./tool/history"
import { withCheckpointDescription } from "./tool/checkpoint-description"
import { NOTES_TEMPLATE, CHECKPOINT_TEMPLATE, MEMORY_TEMPLATE } from "./session/checkpoint-templates"
import { notesPath, checkpointPath, memoryPath, progressPath } from "./session/checkpoint-paths"
import { SessionID, ProjectID } from "./host-shim/schemas"

export interface CheckpointWatermark {
  conv_id: string
  project_id: string
  last_checkpoint_step: number
  checkpoint_count: number
  last_threshold: number
  last_mode: string
  last_sha16: string
  last_written_at_ms: number
}

export function atomicWriteFileSync(filePath: string, content: string): void {
  const dir = path.dirname(filePath)
  fs.mkdirSync(dir, { recursive: true })
  const tmpPath = `${filePath}.tmp.${process.pid}.${Date.now()}.${Math.random().toString(16).slice(2, 8)}`
  const fd = fs.openSync(tmpPath, "w", 0o644)
  try {
    fs.writeSync(fd, content, 0, "utf-8")
    fs.fsyncSync(fd)
  } finally {
    fs.closeSync(fd)
  }
  fs.renameSync(tmpPath, filePath)
}

function ensureWatermarkTable(sqlite: BunSqlite): void {
  sqlite.exec(`
    CREATE TABLE IF NOT EXISTS epoch_checkpoint_state (
      conv_id TEXT PRIMARY KEY,
      project_id TEXT NOT NULL DEFAULT '',
      last_checkpoint_step INTEGER NOT NULL DEFAULT -1,
      checkpoint_count INTEGER NOT NULL DEFAULT 0,
      last_threshold INTEGER NOT NULL DEFAULT 0,
      last_mode TEXT NOT NULL DEFAULT 'acp_70_30',
      last_sha16 TEXT NOT NULL DEFAULT '',
      last_written_at_ms INTEGER NOT NULL DEFAULT 0
    );
  `)
}

export function openMemoryDb(dbPath?: string): BunSqlite {
  if (dbPath) {
    const parent = path.dirname(path.dirname(path.resolve(dbPath)))
    setMemoryRoot(parent)
  }
  // Initialize unified trajectory schema first, then return an independent WAL connection
  // so caller `.close()` never tears down Drizzle's cached singleton handle.
  getTrajectoryDb()
  const trajPath = resolveTrajectoryDbPath()
  const conn = new BunSqlite(trajPath, { create: true })
  conn.exec("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 8000;")
  ensureWatermarkTable(conn)
  return conn
}

export function openHistoryDb(dbPath?: string): BunSqlite {
  return openMemoryDb(dbPath)
}

export function getCheckpointWatermark(db: BunSqlite, convId: string): CheckpointWatermark | null {
  ensureWatermarkTable(db)
  const row = db
    .prepare(
      `SELECT conv_id, project_id, last_checkpoint_step, checkpoint_count, last_threshold, last_mode, last_sha16, last_written_at_ms
       FROM epoch_checkpoint_state WHERE conv_id = ?`,
    )
    .get(convId) as CheckpointWatermark | null
  return row ?? null
}

export function upsertCheckpointWatermark(db: BunSqlite, wm: CheckpointWatermark): void {
  ensureWatermarkTable(db)
  db.prepare(
    `INSERT INTO epoch_checkpoint_state (conv_id, project_id, last_checkpoint_step, checkpoint_count, last_threshold, last_mode, last_sha16, last_written_at_ms)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(conv_id) DO UPDATE SET
       project_id = excluded.project_id,
       last_checkpoint_step = excluded.last_checkpoint_step,
       checkpoint_count = excluded.checkpoint_count,
       last_threshold = excluded.last_threshold,
       last_mode = excluded.last_mode,
       last_sha16 = excluded.last_sha16,
       last_written_at_ms = excluded.last_written_at_ms`,
  ).run(
    wm.conv_id,
    wm.project_id,
    wm.last_checkpoint_step,
    wm.checkpoint_count,
    wm.last_threshold,
    wm.last_mode,
    wm.last_sha16,
    wm.last_written_at_ms,
  )
}

export function advanceCheckpointWatermark(
  db: BunSqlite,
  input: {
    convId: string
    projectId: string
    step: number
    threshold: number
    mode: string
    sha16: string
  },
): CheckpointWatermark {
  const prev = getCheckpointWatermark(db, input.convId)
  const safeStep = Number.isFinite(input.step) ? Math.floor(input.step) : 0
  const wm: CheckpointWatermark = {
    conv_id: input.convId,
    project_id: input.projectId,
    last_checkpoint_step: Math.max(prev?.last_checkpoint_step ?? -1, safeStep),
    checkpoint_count: (prev?.checkpoint_count ?? 0) + 1,
    last_threshold: input.threshold,
    last_mode: input.mode,
    last_sha16: input.sha16,
    last_written_at_ms: Date.now(),
  }
  upsertCheckpointWatermark(db, wm)
  return wm
}

function normalizeScopeRoot(rootDir?: string): string {
  if (rootDir) setMemoryRoot(rootDir)
  const dataDir = resolveMimoDataDir()
  return path.join(dataDir, "memory")
}

export async function reconcileMemoryDb(
  _db: BunSqlite | null,
  roots: { mimo: string; cc?: string },
): Promise<{ indexed: number; pruned: number }> {
  const mimoLink = normalizeScopeRoot(roots.mimo)
  getTrajectoryDb()
  return await reconcileMemory({ mimo: mimoLink, cc: roots.cc })
}

export interface MemorySearchHit {
  path: string
  snippet: string
  score: number
  scope: string
  scope_id: string
  type: string
}

export async function searchMemoryService(input: {
  root: string
  query: string
  scope?: string
  scope_id?: string
  project?: string
  conv_id?: string
  type?: string
  limit?: number
  cc?: string
}): Promise<{ hits: MemorySearchHit[]; formattedOutput: string }> {
  const mimoLink = normalizeScopeRoot(input.root)
  if (input.project) setActiveProject(input.project)
  getTrajectoryDb()

  const effLimit = Math.max(1, Math.min(50, input.limit ?? 10))
  const effScope =
    input.scope ||
    (input.conv_id && !input.project ? "sessions" : input.project && !input.conv_id ? "projects" : undefined)
  const effScopeId =
    input.scope_id ||
    (effScope === "sessions" ? input.conv_id : effScope === "projects" ? input.project : undefined)

  // When an explicit `cc` root was already reconciled by caller, prevent Memory.Service's lazy
  // reconcile from pruning scope='cc' rows due to default cc_index=false.
  if (input.cc || effScope === "cc") {
    Config.setConfigOverride({ checkpoint: { memory_reconcile_on_search: false } })
  }

  let rawHits: MemorySearchHit[] = []
  let formattedOutput = ""
  try {
    const program = Effect.gen(function* () {
      const svc = yield* Memory.Service
      const hits = yield* svc.search({
        query: input.query,
        scope: effScope,
        scope_id: effScopeId,
        type: input.type,
        limit: Math.min(50, effLimit * 3),
      })
      const toolImpl = yield* MemoryTool.init
      const toolRes = yield* toolImpl.execute(
        {
          operation: "search",
          query: input.query,
          scope: effScope as "global" | "projects" | "sessions" | "cc" | undefined,
          scope_id: effScopeId,
          type: input.type,
          limit: effLimit,
        },
        { messages: [] },
      )
      return { rawHits: hits, formattedOutput: String(toolRes.output || "") }
    }).pipe(Effect.provide(Memory.defaultLayer))

    const res = await Effect.runPromise(program)
    rawHits = res.rawHits
    formattedOutput = res.formattedOutput
  } finally {
    if (input.cc || effScope === "cc") {
      Config.setConfigOverride(null)
    }
  }

  // Post-filter strictly: exclude invalid/wakeup-spill artifacts & enforce project/conv isolation
  const realRoot = resolveEpochMarkdownRoot()
  const filtered: MemorySearchHit[] = []
  for (const h of rawHits) {
    const base = path.basename(h.path)
    if (base.endsWith(".invalid.md") || base === "last-wakeup-full.md") continue
    if (input.conv_id && h.scope === "sessions" && h.scope_id !== input.conv_id) continue
    if (input.project && h.scope === "projects" && h.scope_id !== input.project) continue
    if (input.project && !input.conv_id && !input.scope && h.scope === "sessions") continue
    // Normalize symlink path `<data>/memory/...` back to canonical `<epoch-markdown>/...` for callers
    const displayPath = h.path.startsWith(mimoLink + path.sep)
      ? path.join(realRoot, h.path.slice(mimoLink.length + 1))
      : h.path
    filtered.push({ ...h, path: displayPath })
    if (filtered.length >= effLimit) break
  }

  return { hits: filtered, formattedOutput }
}

const HistoryWriterLayer = HistoryWriter.layer.pipe(Layer.provide(Bus.defaultLayer))

export async function initHistoryWriterService(): Promise<void> {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const writer = yield* HistoryWriter.Service
        yield* writer.init()
      }).pipe(Effect.provide(HistoryWriterLayer)),
    ),
  )
}

export async function ingestTranscriptToHistoryDb(
  _db: BunSqlite | null,
  input: { root?: string; convId: string; projectId: string; transcriptPath: string; worktree?: string; fullReset?: boolean },
): Promise<TranscriptSyncResult> {
  if (input.root) normalizeScopeRoot(input.root)
  setActiveProject(input.projectId, input.worktree)

  // BUG-9 fix: Keep upstream `history/writer.ts` (`History.Writer` + `history/resolve.ts::makeResolver`)
  // fiber ALIVE inside the same Effect.scoped block as transcript sync, emit real `PartUpdated` events
  // through `Bus`, and await queue convergence into `history_fts` before closing the scope.
  return await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const writer = yield* HistoryWriter.Service
        yield* writer.init()

        const syncRes = syncTranscriptToTrajectoryDb({
          sessionId: input.convId,
          projectId: input.projectId,
          transcriptPath: input.transcriptPath,
          worktree: input.worktree,
          fullReset: input.fullReset,
          deferHistoryToWriter: true,
        })

        const emitted = syncRes.emittedParts ?? []
        if (syncRes.ok && emitted.length > 0) {
          const expectedIds: string[] = []
          for (const item of emitted) {
            if (extractHistoryPart(item.part, item.role)) {
              expectedIds.push(item.part.id)
            }
            emitBusEventSync("message.part.updated", { part: item.part, time: item.time })
          }
          if (expectedIds.length > 0) {
            const rawDb = Database.Client().$client
            const placeholders = expectedIds.map(() => "?").join(",")
            const checkStmt = rawDb.prepare(`SELECT COUNT(*) AS cnt FROM history_fts WHERE part_id IN (${placeholders})`)
            for (let attempt = 0; attempt < 200; attempt++) {
              const row = checkStmt.get(...expectedIds) as { cnt: number } | null
              if ((row?.cnt ?? 0) >= expectedIds.length) break
              yield* Effect.sleep("5 millis")
            }
          }
          // Recompute accurate counts after live History.Writer fiber finishes indexing
          const rawDb = Database.Client().$client
          const counts = rawDb
            .prepare(
              "SELECT COUNT(*) AS tot, SUM(CASE WHEN tool_name = 'generic' THEN 1 ELSE 0 END) AS gen FROM history_fts WHERE session_id = ? AND tool_name IS NOT NULL",
            )
            .get(syncRes.sessionId) as { tot: number; gen: number | null }
          const tot = counts?.tot ?? 0
          const gen = counts?.gen ?? 0
          syncRes.historyRowsUpserted = Math.max(syncRes.historyRowsUpserted, expectedIds.length)
          syncRes.toolRowsTotal = tot
          syncRes.toolRowsGeneric = gen
          syncRes.genericRatioPct = tot > 0 ? Math.round((1000 * gen) / tot) / 10 : 0
        }

        // Also exercise upstream history/import.ts::indexImportedParts for any bulk imported parts
        if (syncRes.ok && syncRes.partsUpserted > 64) {
          const db = Database.Client()
          const recentIds = db.$client
            .prepare("SELECT id FROM part WHERE session_id = ? ORDER BY time_created DESC LIMIT 64")
            .all(input.convId) as Array<{ id: string }>
          if (recentIds.length > 0) {
            indexImportedParts(
              db,
              recentIds.map((r) => r.id),
            )
          }
        }
        // Never bloat CLI JSON payloads with raw emittedParts blobs once History.Writer has indexed them
        delete syncRes.emittedParts
        return syncRes
      }).pipe(Effect.provide(HistoryWriterLayer)),
    ),
  )
}

const HistoryToolsLayer = Layer.mergeAll(History.defaultLayer, Provider.defaultLayer, Bus.defaultLayer)

export async function queryHistoryService(input: {
  root: string
  mode: "search" | "around" | "get"
  query?: string
  project_id?: string
  session_id?: string
  tool_name?: string
  message_id?: string
  part_id?: string
  attachment?: string
  before?: number
  after?: number
  offset?: number
  length?: number
  limit?: number
}): Promise<{ ok: boolean; code?: string; data: Record<string, unknown>; formattedOutput?: string }> {
  normalizeScopeRoot(input.root)
  if (input.project_id) setActiveProject(input.project_id)
  getTrajectoryDb()

  const program = Effect.gen(function* () {
    const svc = yield* History.Service
    const toolImpl = yield* HistoryTool.init
    const ctx = { messages: [], extra: { model: Provider.defaultModel() } }

    if (input.mode === "search") {
      const scope: "project" | "global" = input.project_id ? "project" : "global"
      const rawQ = (input.query || "").trim()
      const branches = rawQ.includes(" OR ")
        ? rawQ.split(/\s+OR\s+/).map((b) => b.trim()).filter(Boolean)
        : [rawQ]
      const seenParts = new Set<string>()
      const mergedHits: Array<Record<string, unknown>> = []
      const lim = input.limit ?? 10
      for (const bq of branches) {
        if (!bq) continue
        const subHits = yield* svc.search({
          query: bq,
          scope,
          session_id: input.session_id || undefined,
          tool_name: input.tool_name || undefined,
          limit: lim,
        })
        for (const h of subHits) {
          const pid = String((h as Record<string, unknown>).part_id || "")
          if (pid && seenParts.has(pid)) continue
          if (pid) seenParts.add(pid)
          mergedHits.push(h as unknown as Record<string, unknown>)
        }
      }
      mergedHits.sort((a, b) => Number(b.score || 0) - Number(a.score || 0))
      const hits = mergedHits.slice(0, lim)
      const toolOut = yield* toolImpl.execute(
        {
          operation: "search",
          query: branches[0] || rawQ,
          scope,
          session_id: input.session_id || undefined,
          tool_name: input.tool_name || undefined,
          limit: lim,
        },
        ctx,
      )
      return { ok: true, data: { mode: "search", query: rawQ, count: hits.length, hits }, formattedOutput: String(toolOut.output || "") }
    }

    if (input.mode === "around") {
      let targetMsgId = input.message_id || ""
      let res = yield* svc.around({
        message_id: targetMsgId,
        before: input.before ?? 5,
        after: input.after ?? 5,
      })
      let aliasUsed = ""
      if ((!res.messages || res.messages.length === 0) && targetMsgId.includes(":msg:")) {
        const mAlias = targetMsgId.match(/^(.+):msg:(\d+)$/)
        if (mAlias) {
          const candId = `msg_${sessionKeyPrefix(mAlias[1])}_${String(Number(mAlias[2])).padStart(7, "0")}`
          const res2 = yield* svc.around({
            message_id: candId,
            before: input.before ?? 5,
            after: input.after ?? 5,
          })
          if (res2.messages && res2.messages.length > 0) {
            aliasUsed = targetMsgId
            targetMsgId = candId
            res = res2
          }
        }
      }
      const toolOut = yield* toolImpl.execute(
        {
          operation: "around",
          message_id: targetMsgId,
          before: input.before ?? 5,
          after: input.after ?? 5,
        },
        ctx,
      )
      const rawDb = Database.Client().$client
      const boundedMessages = (res.messages || []).map((m: Record<string, unknown>) => {
        const parts = Array.isArray(m.parts) ? (m.parts as Array<Record<string, unknown>>) : []
        const rawPieces: string[] = []
        let hadOmitted = false
        for (const p of parts) {
          const txt = typeof p.text === "string" ? p.text : ""
          const out = typeof p.output === "string" ? p.output : ""
          const body = typeof p.body === "string" ? p.body : ""
          const piece = txt || out || body
          if (piece.includes("[large field omitted") && typeof p.part_id === "string") {
            hadOmitted = true
            const row = rawDb.prepare("SELECT data FROM part WHERE id = ?").get(p.part_id) as { data?: string } | null
            if (row && typeof row.data === "string") {
              try {
                const parsed = JSON.parse(row.data) as Record<string, unknown>
                const full =
                  typeof parsed.text === "string"
                    ? parsed.text
                    : typeof (parsed.state as Record<string, unknown> | undefined)?.output === "string"
                      ? String((parsed.state as Record<string, unknown>).output)
                      : piece
                rawPieces.push(full)
                continue
              } catch (err) {
                console.error("[sqlite-driver] around part JSON parse error:", err)
              }
            }
          }
          if (piece) rawPieces.push(piece)
        }
        const rawBody = rawPieces.join("\n")
        const totalLength = rawBody.length
        const truncated = hadOmitted || totalLength > 1200
        const body =
          totalLength > 1200
            ? `${rawBody.slice(0, 560)}\n... [${totalLength - 1120} chars omitted — use mode=get] ...\n${rawBody.slice(-560)}`
            : rawBody
        const mid = String(m.id ?? m.message_id ?? "")
        const isMatched = mid === targetMsgId
        return {
          ...m,
          message_id: isMatched && aliasUsed ? aliasUsed : mid,
          canonical_message_id: mid,
          matched: isMatched,
          body,
          truncated,
          total_length: totalLength,
        }
      })
      return {
        ok: true,
        data: { mode: "around", session_id: res.session_id, messages: boundedMessages },
        formattedOutput: String(toolOut.output || ""),
      }
    }

    if (input.mode === "get") {
      const res = yield* svc.get({
        part_id: input.part_id || "",
        offset: input.offset ?? 0,
        length: input.length ?? 4000,
      })
      if (!res) {
        return { ok: false, code: "HISTORY_PART_NOT_FOUND", data: { mode: "get", part_id: input.part_id || "" } }
      }
      const toolOut = yield* toolImpl.execute(
        {
          operation: "get",
          part_id: input.part_id || "",
          attachment: input.attachment || undefined,
          offset: input.offset ?? 0,
          length: input.length ?? 4000,
        },
        ctx,
      )
      return {
        ok: true,
        data: { mode: "get", part_id: input.part_id, attachment: input.attachment || undefined, ...res },
        formattedOutput: String(toolOut.output || ""),
      }
    }

    return { ok: false, code: "UNKNOWN_HISTORY_MODE", data: { mode: input.mode } }
  }).pipe(Effect.provide(HistoryToolsLayer))

  return await Effect.runPromise(program)
}

export async function loadVerbatimToolDescriptions(): Promise<{
  memoryDescription: string
  historyDescription: string
  actorCheckpointClause: string
}> {
  const coreDir = import.meta.dir
  const memBase = fs.readFileSync(path.join(coreDir, "tool", "memory.txt"), "utf-8")
  const memCkpt = fs.readFileSync(path.join(coreDir, "tool", "memory.checkpoint.txt"), "utf-8")
  const histDesc = fs.readFileSync(path.join(coreDir, "tool", "history.txt"), "utf-8")
  const actorClause = fs.readFileSync(path.join(coreDir, "tool", "actor.checkpoint.txt"), "utf-8")
  return {
    memoryDescription: withCheckpointDescription(memBase, memCkpt),
    historyDescription: histDesc,
    actorCheckpointClause: actorClause,
  }
}

export function loadSubagentActorClause(): string {
  return fs.readFileSync(path.join(import.meta.dir, "tool", "actor.checkpoint.txt"), "utf-8").trim()
}

export function ensureSessionTemplatesSync(root: string, convId: string, projectId: string): {
  checkpointFile: string
  memoryFile: string
  notesFile: string
} {
  normalizeScopeRoot(root)
  const sid = SessionID.make(convId)
  const pid = ProjectID.make(projectId)
  const cp = checkpointPath(sid)
  const mp = memoryPath(pid)
  const np = notesPath(sid)
  for (const [p, tmpl] of [
    [cp, CHECKPOINT_TEMPLATE],
    [mp, MEMORY_TEMPLATE],
    [np, NOTES_TEMPLATE],
  ] as const) {
    if (!fs.existsSync(p)) {
      atomicWriteFileSync(p, tmpl)
    }
  }
  return { checkpointFile: cp, memoryFile: mp, notesFile: np }
}

export { resetDatabaseCache, progressPath, notesPath, checkpointPath, memoryPath, NOTES_TEMPLATE }
