/**
 * host-shim/transcript-sync.ts — Incremental OMP v3 & Antigravity JSONL Transcript Sync
 * bridging OMP SessionManager JSONL files (and live in-memory `AgentMessage[]`) into
 * MiMo-Code's `epoch_trajectory.sqlite` (`session`, `message`, `part`) AND real upstream
 * `history/extract.ts` + `history/chunk-write.ts`.
 *
 * Guarantees `0.0%` generic tool rows on OMP JSONL by reading:
 *   1. OMP `type === "message"` + `message.role === "assistant"` -> `content[].type === "toolCall"` (`id`, `name`, `arguments`)
 *   2. OMP `type === "message"` + `message.role === "toolResult"` -> `message.toolName`, `message.toolCallId`, `message.isError`
 *   3. Skipping OMP metadata/noise lines (`title`, `session`, `model_change`, `thinking_level_change`,
 *      `title_change`, `custom`, `custom_message`, `model_usage`, `branch_summary`, `compaction`, `label`).
 */
import crypto from "node:crypto"
import fs from "node:fs"
import { Database } from "./storage"
import { MessageTable, PartTable, SessionTable, MessageID, PartID, ProjectID, SessionID, type MessageV2Types } from "./schemas"
import { extract } from "../history/extract"
import { upsertHistoryBody } from "../history/chunk-write"

export function sessionKeyPrefix(sessionId: string): string {
  return crypto.createHash("sha256").update(sessionId).digest("hex").slice(0, 12)
}

interface PendingToolCall {
  toolName: string
  args: Record<string, unknown>
  messageId: string
  stepIndex: number
  timeCreated: number
}

interface PendingState {
  byId: Record<string, PendingToolCall>
  fifo: Array<PendingToolCall & { callId: string }>
}

export interface EmittedTranscriptPart {
  part: MessageV2Types.Part
  role: "user" | "assistant"
  time: number
}

export interface TranscriptSyncResult {
  ok: boolean
  sessionId: string
  projectId: string
  bytesRead: number
  linesProcessed: number
  lastStepIndex: number
  messagesUpserted: number
  partsUpserted: number
  historyRowsUpserted: number
  toolRowsTotal: number
  toolRowsGeneric: number
  genericRatioPct: number
  emittedParts?: EmittedTranscriptPart[]
  error?: string
}

const OMP_SKIP_RECORD_TYPES = new Set([
  "title",
  "session",
  "model_change",
  "thinking_level_change",
  "title_change",
  "custom",
  "custom_message",
  "model_usage",
  "branch_summary",
  "compaction",
  "label",
])

const TOOL_TYPE_MAP: Record<string, string> = {
  VIEW_FILE: "read",
  READ_FILE: "read",
  WRITE_TO_FILE: "write",
  WRITE_FILE: "write",
  REPLACE_FILE_CONTENT: "edit",
  MULTI_REPLACE_FILE_CONTENT: "edit",
  EDIT_FILE: "edit",
  RUN_COMMAND: "bash",
  GREP_SEARCH: "grep",
  FIND_BY_NAME: "find",
  LIST_DIR: "find",
  MCP_TOOL_CALL: "mcp_tool",
}

function parseTimestampMs(raw: unknown, fallbackMs: number): number {
  if (typeof raw === "number" && Number.isFinite(raw)) {
    return raw > 1e12 ? Math.floor(raw) : Math.floor(raw * 1000)
  }
  if (typeof raw === "string" && raw.trim()) {
    const parsed = Date.parse(raw)
    if (Number.isFinite(parsed)) return parsed
  }
  return fallbackMs
}

function extractOmpContentBlocks(rawContent: unknown): {
  texts: string[]
  thinkings: string[]
  toolCalls: Array<{ id: string; name: string; args: Record<string, unknown> }>
} {
  const texts: string[] = []
  const thinkings: string[] = []
  const toolCalls: Array<{ id: string; name: string; args: Record<string, unknown> }> = []
  if (typeof rawContent === "string") {
    if (rawContent.trim()) texts.push(rawContent)
    return { texts, thinkings, toolCalls }
  }
  if (!Array.isArray(rawContent)) return { texts, thinkings, toolCalls }
  for (let i = 0; i < rawContent.length; i++) {
    const blk = rawContent[i]
    if (!blk || typeof blk !== "object") continue
    const rec = blk as Record<string, unknown>
    const btype = String(rec.type || "")
    if (btype === "text" && typeof rec.text === "string" && rec.text.trim()) {
      texts.push(rec.text)
    } else if ((btype === "thinking" || btype === "reasoning") && typeof (rec.thinking ?? rec.text) === "string") {
      const th = String(rec.thinking ?? rec.text)
      if (th.trim()) thinkings.push(th)
    } else if (btype === "toolCall" || btype === "tool_use") {
      const name = String(rec.name || rec.toolName || "").trim()
      if (!name) continue
      const id = String(rec.id || rec.toolCallId || `call_${i}`).trim()
      const rawArgs = rec.arguments ?? rec.input ?? rec.args
      let args: Record<string, unknown> = {}
      if (rawArgs && typeof rawArgs === "object" && !Array.isArray(rawArgs)) {
        args = rawArgs as Record<string, unknown>
      } else if (typeof rawArgs === "string" && rawArgs.trim().startsWith("{")) {
        try {
          const parsed = JSON.parse(rawArgs)
          if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) args = parsed as Record<string, unknown>
        } catch (err) {
          args = { raw: rawArgs.slice(0, 400), parseError: String(err) }
        }
      }
      toolCalls.push({ id, name, args })
    }
  }
  return { texts, thinkings, toolCalls }
}

function inferToolNameFromLegacyEntry(obj: Record<string, unknown>, rawType: string): string | null {
  for (const key of ["tool_name", "toolName", "tool", "functionName", "commandName"]) {
    const v = obj[key]
    if (typeof v === "string" && v.trim() && v.trim().toLowerCase() !== "generic") {
      return v.trim()
    }
  }
  const nestedCall = (obj.toolCall || obj.tool_call || obj.call || obj.toolResponse || obj.tool_response) as Record<string, unknown> | undefined
  if (nestedCall && typeof nestedCall === "object") {
    const nv = nestedCall.name || nestedCall.tool_name || nestedCall.toolName
    if (typeof nv === "string" && nv.trim() && nv.trim().toLowerCase() !== "generic") return nv.trim()
  }
  const mapped = TOOL_TYPE_MAP[rawType.toUpperCase()]
  if (mapped) return mapped
  return null
}

function extractLegacyTextContent(obj: Record<string, unknown>): string {
  for (const key of ["content", "text", "output", "result", "message"]) {
    const v = obj[key]
    if (typeof v === "string" && v.trim()) return v
  }
  return ""
}

export function syncTranscriptToTrajectoryDb(input: {
  sessionId: string
  projectId: string
  transcriptPath: string
  worktree?: string
  fullReset?: boolean
  deferHistoryToWriter?: boolean
}): TranscriptSyncResult {
  const sessionId = SessionID.make(input.sessionId)
  const projectId = ProjectID.make(input.projectId || "global")
  const tpath = input.transcriptPath
  if (!tpath || !fs.existsSync(tpath)) {
    return {
      ok: false,
      sessionId,
      projectId,
      bytesRead: 0,
      linesProcessed: 0,
      lastStepIndex: 0,
      messagesUpserted: 0,
      partsUpserted: 0,
      historyRowsUpserted: 0,
      toolRowsTotal: 0,
      toolRowsGeneric: 0,
      genericRatioPct: 0,
      error: `TRANSCRIPT_SYNC_ERROR: transcript not found at ${tpath}`,
    }
  }

  const stat = fs.statSync(tpath)
  const db = Database.Client()
  const now = Date.now()

  db.insert(SessionTable)
    .values({
      id: sessionId,
      project_id: projectId,
      parent_id: null,
      title: `session:${sessionId.slice(0, 8)}`,
      directory: input.worktree || "",
      last_checkpoint_message_id: null,
      time_created: now,
      time_updated: now,
    })
    .onConflictDoUpdate({
      target: SessionTable.id,
      set: { project_id: projectId, time_updated: now },
    })
    .run()

  const curRow = db.$client
    .prepare("SELECT transcript_path, last_byte_offset, last_step_index, pending_calls_json FROM transcript_sync_cursor WHERE session_id = ?")
    .get(sessionId) as { transcript_path: string; last_byte_offset: number; last_step_index: number; pending_calls_json: string } | null

  let startOffset = 0
  let lastStepIdx = -1
  let pending: PendingState = { byId: {}, fifo: [] }
  if (!input.fullReset && curRow && curRow.transcript_path === tpath && curRow.last_byte_offset <= stat.size) {
    startOffset = curRow.last_byte_offset
    lastStepIdx = curRow.last_step_index
    try {
      const parsed = JSON.parse(curRow.pending_calls_json || "{}") as Partial<PendingState>
      pending = {
        byId: parsed.byId && typeof parsed.byId === "object" ? parsed.byId : {},
        fifo: Array.isArray(parsed.fifo) ? parsed.fifo : [],
      }
    } catch (err) {
      console.error("[omp.mimocode.transcript-sync] corrupt pending_calls_json reset:", err)
      pending = { byId: {}, fifo: [] }
    }
  }

  const bytesToRead = Math.max(0, stat.size - startOffset)
  if (bytesToRead === 0) {
    const counts = db.$client
      .prepare(
        "SELECT COUNT(*) AS tot, SUM(CASE WHEN tool_name = 'generic' THEN 1 ELSE 0 END) AS gen FROM history_fts WHERE session_id = ? AND tool_name IS NOT NULL",
      )
      .get(sessionId) as { tot: number; gen: number | null }
    const tot = counts?.tot ?? 0
    const gen = counts?.gen ?? 0
    return {
      ok: true,
      sessionId,
      projectId,
      bytesRead: 0,
      linesProcessed: 0,
      lastStepIndex: Math.max(0, lastStepIdx),
      messagesUpserted: 0,
      partsUpserted: 0,
      historyRowsUpserted: 0,
      toolRowsTotal: tot,
      toolRowsGeneric: gen,
      genericRatioPct: tot > 0 ? Math.round((1000 * gen) / tot) / 10 : 0,
      emittedParts: [],
    }
  }

  const fd = fs.openSync(tpath, "r")
  const rawBuf = Buffer.allocUnsafe(bytesToRead)
  let actualRead = 0
  try {
    actualRead = fs.readSync(fd, rawBuf, 0, bytesToRead, startOffset)
  } finally {
    fs.closeSync(fd)
  }

  const sliceBuf = rawBuf.subarray(0, actualRead)
  const lastNl = sliceBuf.lastIndexOf(0x0a)
  const consumedBytes = lastNl >= 0 ? lastNl + 1 : actualRead
  const chunkText = sliceBuf.subarray(0, consumedBytes).toString("utf-8")
  const lines = chunkText.split("\n")

  let linesProcessed = 0
  let messagesUpserted = 0
  let partsUpserted = 0
  let historyRowsUpserted = 0
  let earliestMsgTs = Number.POSITIVE_INFINITY
  const nonEmptyLineCount = lines.filter((l) => l.trim().startsWith("{")).length
  const useLiveWriterForAll = Boolean(input.deferHistoryToWriter) && nonEmptyLineCount <= 64
  const emittedParts: EmittedTranscriptPart[] = []

  const upsertMsg = (msgId: MessageID, role: "user" | "assistant", timeCreated: number, extra: Record<string, unknown> = {}) => {
    const data: Record<string, unknown> = {
      id: msgId,
      sessionID: sessionId,
      role,
      agentID: "main",
      time: { created: timeCreated },
      ...extra,
    }
    db.insert(MessageTable)
      .values({ id: msgId, session_id: sessionId, agent_id: "main", time_created: timeCreated, data })
      .onConflictDoUpdate({ target: MessageTable.id, set: { data } })
      .run()
    messagesUpserted++
  }

  const upsertPartAndHistory = (part: MessageV2Types.Part, role: "user" | "assistant", timeCreated: number) => {
    db.insert(PartTable)
      .values({
        id: part.id,
        message_id: part.messageID,
        session_id: sessionId,
        time_created: timeCreated,
        data: part as unknown as Record<string, unknown>,
      })
      .onConflictDoUpdate({
        target: PartTable.id,
        set: { data: part as unknown as Record<string, unknown> },
      })
      .run()
    partsUpserted++

    if (useLiveWriterForAll) {
      emittedParts.push({ part, role, time: timeCreated })
      return
    }

    const extracted = extract(part, role)
    if (extracted) {
      upsertHistoryBody(db, {
        part_id: part.id,
        session_id: sessionId,
        message_id: part.messageID,
        project_id: projectId,
        kind: extracted.kind,
        tool_name: extracted.tool_name,
        body: extracted.body,
        body_idx: extracted.body_idx,
        time_created: timeCreated,
      })
      historyRowsUpserted++
    }
    if (input.deferHistoryToWriter) {
      emittedParts.push({ part, role, time: timeCreated })
      if (emittedParts.length > 16) emittedParts.shift()
    }
  }

  const sKey = sessionKeyPrefix(sessionId)

  const runTx = db.$client.transaction(() => {
    let seq = Math.max(0, lastStepIdx + 1)
    for (const rawLine of lines) {
      const trimmed = rawLine.trim()
      if (!trimmed.startsWith("{")) continue
      let obj: Record<string, unknown>
      try {
        obj = JSON.parse(trimmed) as Record<string, unknown>
      } catch (err) {
        console.error("[omp.mimocode.transcript-sync] skipping malformed JSONL line:", String(err))
        continue
      }
      linesProcessed++

      const recType = String(obj.type || "").trim()
      if (OMP_SKIP_RECORD_TYPES.has(recType)) {
        if (recType === "title" || recType === "title_change") {
          const titleVal = typeof obj.title === "string" ? obj.title.trim().slice(0, 120) : ""
          if (titleVal) {
            db.$client.prepare("UPDATE session SET title = ?, time_updated = ? WHERE id = ?").run(titleVal, now, sessionId)
          }
        }
        continue
      }

      const stepIdx = typeof obj.step_index === "number" ? obj.step_index : typeof obj.stepIndex === "number" ? obj.stepIndex : seq
      seq = Math.max(seq + 1, stepIdx + 1)
      lastStepIdx = Math.max(lastStepIdx, stepIdx)

      const explicitRawTs = obj.timestamp ?? obj.createdAt ?? obj.created_at ?? obj.time
      const ts = parseTimestampMs(explicitRawTs, now)
      if (explicitRawTs !== undefined && explicitRawTs !== null && ts > 0 && ts < earliestMsgTs) {
        earliestMsgTs = ts
      }
      const msgId = MessageID.make(`msg_${sKey}_${String(stepIdx).padStart(7, "0")}`)

      // ── First-class OMP SessionManager v3 JSONL (`type === "message"`) ──────
      if (recType === "message" && obj.message && typeof obj.message === "object") {
        const m = obj.message as Record<string, unknown>
        const role = String(m.role || "")
        if (role === "user") {
          const { texts } = extractOmpContentBlocks(m.content)
          const joined = texts.join("\n").trim()
          if (!joined) continue
          const isSynthetic = m.attribution === "agent" || joined.includes("<system-notice>") || joined.includes("<SYSTEM_MESSAGE>")
          upsertMsg(msgId, "user", ts, { model: { providerID: "opencode-go", modelID: "omp-session" } })
          upsertPartAndHistory(
            {
              id: PartID.make(`prt_${sKey}_${String(stepIdx).padStart(7, "0")}_txt`),
              messageID: msgId,
              sessionID: sessionId,
              type: "text",
              text: joined,
              synthetic: isSynthetic,
            },
            "user",
            ts,
          )
          continue
        }

        if (role === "assistant") {
          const { texts, thinkings, toolCalls } = extractOmpContentBlocks(m.content)
          const modelId = String(m.model || "omp-assistant")
          const providerId = String(m.provider || "opencode-go")
          upsertMsg(msgId, "assistant", ts, {
            modelID: modelId,
            providerID: providerId,
            finish: toolCalls.length > 0 ? "tool-calls" : "stop",
            tokens: { input: 0, output: 0, cache: { read: 0, write: 0 } },
          })
          const respText = texts.join("\n").trim()
          if (respText) {
            upsertPartAndHistory(
              {
                id: PartID.make(`prt_${sKey}_${String(stepIdx).padStart(7, "0")}_resp`),
                messageID: msgId,
                sessionID: sessionId,
                type: "text",
                text: respText,
              },
              "assistant",
              ts,
            )
          }
          const thinkingText = thinkings.join("\n").trim()
          if (thinkingText) {
            upsertPartAndHistory(
              {
                id: PartID.make(`prt_${sKey}_${String(stepIdx).padStart(7, "0")}_reas`),
                messageID: msgId,
                sessionID: sessionId,
                type: "reasoning",
                text: thinkingText,
              },
              "assistant",
              ts,
            )
          }
          for (const tc of toolCalls) {
            const rec: PendingToolCall = {
              toolName: tc.name,
              args: tc.args,
              messageId: msgId,
              stepIndex: stepIdx,
              timeCreated: ts,
            }
            pending.byId[tc.id] = rec
            pending.fifo.push({ ...rec, callId: tc.id })
            if (pending.fifo.length > 256) pending.fifo.shift()
          }
          continue
        }

        if (role === "toolResult") {
          const callId = String(m.toolCallId || m.tool_call_id || "").trim()
          let matched: PendingToolCall | undefined
          if (callId && pending.byId[callId]) {
            matched = pending.byId[callId]
            delete pending.byId[callId]
            pending.fifo = pending.fifo.filter((x) => x.callId !== callId)
          }
          const explicitToolName = typeof m.toolName === "string" && m.toolName.trim() ? m.toolName.trim() : ""
          const effToolName = explicitToolName || matched?.toolName || "unknown_tool"
          const { texts } = extractOmpContentBlocks(m.content)
          const outputText = texts.join("\n").trim()
          const isErr = Boolean(m.isError)
          const parentMsgId = matched ? MessageID.make(matched.messageId) : msgId
          if (!matched) {
            upsertMsg(parentMsgId, "assistant", ts, {
              finish: "tool-calls",
              tokens: { input: 0, output: 0, cache: { read: 0, write: 0 } },
            })
          }
          const toolArgs = matched?.args ?? {}
          const part: MessageV2Types.ToolPart = {
            id: PartID.make(`prt_${sKey}_${String(stepIdx).padStart(7, "0")}_tool`),
            messageID: parentMsgId,
            sessionID: sessionId,
            type: "tool",
            callID: callId || `call_${stepIdx}`,
            tool: effToolName,
            state: isErr
              ? { status: "error", input: toolArgs, error: outputText || "tool error", time: { start: ts, end: ts } }
              : { status: "completed", input: toolArgs, output: outputText || "(ok)", time: { start: ts, end: ts } },
          }
          upsertPartAndHistory(part, "assistant", ts)
          continue
        }
        continue
      }

      // ── Legacy Antigravity JSONL fallback (for cross-harness fixture tests) ──
      const rawType = String(obj.type || obj.stepType || "").toUpperCase().replace(/^CORTEX_STEP_TYPE_/, "")
      if (rawType === "USER_INPUT") {
        const text = extractLegacyTextContent(obj)
        if (!text.trim()) continue
        upsertMsg(msgId, "user", ts, { model: { providerID: "opencode-go", modelID: "legacy" } })
        upsertPartAndHistory(
          {
            id: PartID.make(`prt_${sKey}_${String(stepIdx).padStart(7, "0")}_txt`),
            messageID: msgId,
            sessionID: sessionId,
            type: "text",
            text,
            synthetic: false,
          },
          "user",
          ts,
        )
        continue
      }

      const inferred = inferToolNameFromLegacyEntry(obj, rawType)
      const content = extractLegacyTextContent(obj)
      if (!inferred && !content.trim()) continue
      upsertMsg(msgId, "assistant", ts, {
        finish: inferred ? "tool-calls" : "stop",
        tokens: { input: 0, output: 0, cache: { read: 0, write: 0 } },
      })
      if (inferred) {
        const part: MessageV2Types.ToolPart = {
          id: PartID.make(`prt_${sKey}_${String(stepIdx).padStart(7, "0")}_tool`),
          messageID: msgId,
          sessionID: sessionId,
          type: "tool",
          callID: `call_${stepIdx}`,
          tool: inferred,
          state: { status: "completed", input: {}, output: content || "(ok)", time: { start: ts, end: ts } },
        }
        upsertPartAndHistory(part, "assistant", ts)
      } else {
        upsertPartAndHistory(
          {
            id: PartID.make(`prt_${sKey}_${String(stepIdx).padStart(7, "0")}_resp`),
            messageID: msgId,
            sessionID: sessionId,
            type: "text",
            text: content,
          },
          "assistant",
          ts,
        )
      }
    }

    const byIdKeys = Object.keys(pending.byId)
    if (byIdKeys.length > 256) {
      for (const k of byIdKeys.slice(0, byIdKeys.length - 256)) delete pending.byId[k]
    }
    if (Number.isFinite(earliestMsgTs) && earliestMsgTs > 0) {
      db.$client
        .prepare("UPDATE session SET time_created = MIN(time_created, ?) WHERE id = ?")
        .run(Math.floor(earliestMsgTs), sessionId)
    }
    const newOffset = startOffset + consumedBytes
    db.$client
      .prepare(
        `INSERT INTO transcript_sync_cursor (session_id, transcript_path, last_byte_offset, last_step_index, pending_calls_json, updated_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(session_id) DO UPDATE SET
           transcript_path = excluded.transcript_path,
           last_byte_offset = excluded.last_byte_offset,
           last_step_index = excluded.last_step_index,
           pending_calls_json = excluded.pending_calls_json,
           updated_at = excluded.updated_at`,
      )
      .run(sessionId, tpath, newOffset, lastStepIdx, JSON.stringify(pending), Date.now())
  })

  try {
    runTx()
  } catch (err) {
    return {
      ok: false,
      sessionId,
      projectId,
      bytesRead: consumedBytes,
      linesProcessed,
      lastStepIndex: Math.max(0, lastStepIdx),
      messagesUpserted,
      partsUpserted,
      historyRowsUpserted,
      toolRowsTotal: 0,
      toolRowsGeneric: 0,
      genericRatioPct: 0,
      error: `TRANSCRIPT_SYNC_ERROR: ${String(err)}`,
    }
  }

  const counts = db.$client
    .prepare(
      "SELECT COUNT(*) AS tot, SUM(CASE WHEN tool_name = 'generic' THEN 1 ELSE 0 END) AS gen FROM history_fts WHERE session_id = ? AND tool_name IS NOT NULL",
    )
    .get(sessionId) as { tot: number; gen: number | null }
  const tot = counts?.tot ?? 0
  const gen = counts?.gen ?? 0

  return {
    ok: true,
    sessionId,
    projectId,
    bytesRead: consumedBytes,
    linesProcessed,
    lastStepIndex: Math.max(0, lastStepIdx),
    messagesUpserted,
    partsUpserted,
    historyRowsUpserted,
    toolRowsTotal: tot,
    toolRowsGeneric: gen,
    genericRatioPct: tot > 0 ? Math.round((1000 * gen) / tot) / 10 : 0,
    emittedParts,
  }
}

/**
 * Syncs live OMP in-memory `AgentMessage[]` directly into `epoch_trajectory.sqlite` + `history_fts`
 * (used when a session has no disk file yet, e.g. in-memory sessions or awaited pre-compaction flush).
 */
export function syncAgentMessagesToTrajectoryDb(input: {
  sessionId: string
  projectId: string
  worktree?: string
  messages: ReadonlyArray<Record<string, unknown>>
}): TranscriptSyncResult {
  const sessionId = SessionID.make(input.sessionId)
  const projectId = ProjectID.make(input.projectId || "global")
  const db = Database.Client()
  const now = Date.now()
  const sKey = sessionKeyPrefix(sessionId)

  db.insert(SessionTable)
    .values({
      id: sessionId,
      project_id: projectId,
      parent_id: null,
      title: `session:${sessionId.slice(0, 8)}`,
      directory: input.worktree || "",
      last_checkpoint_message_id: null,
      time_created: now,
      time_updated: now,
    })
    .onConflictDoUpdate({
      target: SessionTable.id,
      set: { project_id: projectId, time_updated: now },
    })
    .run()

  let messagesUpserted = 0
  let partsUpserted = 0
  let historyRowsUpserted = 0
  const pendingById: Record<string, PendingToolCall> = {}

  const runTx = db.$client.transaction(() => {
    for (let idx = 0; idx < input.messages.length; idx++) {
      const m = input.messages[idx]
      if (!m || typeof m !== "object") continue
      const role = String(m.role || "")
      if (role !== "user" && role !== "assistant" && role !== "toolResult") continue
      const ts = parseTimestampMs(m.timestamp, now + idx)
      const msgId = MessageID.make(`msg_${sKey}_mem_${String(idx).padStart(7, "0")}`)

      const upsertMsg = (r: "user" | "assistant", extra: Record<string, unknown> = {}) => {
        const data: Record<string, unknown> = {
          id: msgId,
          sessionID: sessionId,
          role: r,
          agentID: "main",
          time: { created: ts },
          ...extra,
        }
        db.insert(MessageTable)
          .values({ id: msgId, session_id: sessionId, agent_id: "main", time_created: ts, data })
          .onConflictDoUpdate({ target: MessageTable.id, set: { data } })
          .run()
        messagesUpserted++
      }

      const upsertPart = (part: MessageV2Types.Part, r: "user" | "assistant") => {
        db.insert(PartTable)
          .values({
            id: part.id,
            message_id: part.messageID,
            session_id: sessionId,
            time_created: ts,
            data: part as unknown as Record<string, unknown>,
          })
          .onConflictDoUpdate({ target: PartTable.id, set: { data: part as unknown as Record<string, unknown> } })
          .run()
        partsUpserted++
        const extracted = extract(part, r)
        if (extracted) {
          upsertHistoryBody(db, {
            part_id: part.id,
            session_id: sessionId,
            message_id: part.messageID,
            project_id: projectId,
            kind: extracted.kind,
            tool_name: extracted.tool_name,
            body: extracted.body,
            body_idx: extracted.body_idx,
            time_created: ts,
          })
          historyRowsUpserted++
        }
      }

      if (role === "user") {
        const { texts } = extractOmpContentBlocks(m.content)
        const joined = texts.join("\n").trim()
        if (!joined) continue
        upsertMsg("user")
        upsertPart(
          {
            id: PartID.make(`prt_${sKey}_mem_${String(idx).padStart(7, "0")}_txt`),
            messageID: msgId,
            sessionID: sessionId,
            type: "text",
            text: joined,
            synthetic: m.attribution === "agent",
          },
          "user",
        )
      } else if (role === "assistant") {
        const { texts, thinkings, toolCalls } = extractOmpContentBlocks(m.content)
        upsertMsg("assistant", {
          finish: toolCalls.length > 0 ? "tool-calls" : "stop",
          tokens: { input: 0, output: 0, cache: { read: 0, write: 0 } },
        })
        const respText = texts.join("\n").trim()
        if (respText) {
          upsertPart(
            {
              id: PartID.make(`prt_${sKey}_mem_${String(idx).padStart(7, "0")}_resp`),
              messageID: msgId,
              sessionID: sessionId,
              type: "text",
              text: respText,
            },
            "assistant",
          )
        }
        const thText = thinkings.join("\n").trim()
        if (thText) {
          upsertPart(
            {
              id: PartID.make(`prt_${sKey}_mem_${String(idx).padStart(7, "0")}_reas`),
              messageID: msgId,
              sessionID: sessionId,
              type: "reasoning",
              text: thText,
            },
            "assistant",
          )
        }
        for (const tc of toolCalls) {
          pendingById[tc.id] = { toolName: tc.name, args: tc.args, messageId: msgId, stepIndex: idx, timeCreated: ts }
        }
      } else if (role === "toolResult") {
        const callId = String(m.toolCallId || "").trim()
        const matched = callId ? pendingById[callId] : undefined
        const toolName = (typeof m.toolName === "string" && m.toolName.trim()) || matched?.toolName || "unknown_tool"
        const { texts } = extractOmpContentBlocks(m.content)
        const parentMsgId = matched ? MessageID.make(matched.messageId) : msgId
        if (!matched) {
          upsertMsg("assistant", { finish: "tool-calls", tokens: { input: 0, output: 0, cache: { read: 0, write: 0 } } })
        }
        upsertPart(
          {
            id: PartID.make(`prt_${sKey}_mem_${String(idx).padStart(7, "0")}_tool`),
            messageID: parentMsgId,
            sessionID: sessionId,
            type: "tool",
            callID: callId || `call_${idx}`,
            tool: toolName,
            state: m.isError
              ? { status: "error", input: matched?.args ?? {}, error: texts.join("\n").trim() || "tool error", time: { start: ts, end: ts } }
              : { status: "completed", input: matched?.args ?? {}, output: texts.join("\n").trim() || "(ok)", time: { start: ts, end: ts } },
          },
          "assistant",
        )
      }
    }
  })

  try {
    runTx()
  } catch (err) {
    return {
      ok: false,
      sessionId,
      projectId,
      bytesRead: 0,
      linesProcessed: input.messages.length,
      lastStepIndex: input.messages.length,
      messagesUpserted,
      partsUpserted,
      historyRowsUpserted,
      toolRowsTotal: 0,
      toolRowsGeneric: 0,
      genericRatioPct: 0,
      error: `TRANSCRIPT_SYNC_ERROR: ${String(err)}`,
    }
  }

  const counts = db.$client
    .prepare(
      "SELECT COUNT(*) AS tot, SUM(CASE WHEN tool_name = 'generic' THEN 1 ELSE 0 END) AS gen FROM history_fts WHERE session_id = ? AND tool_name IS NOT NULL",
    )
    .get(sessionId) as { tot: number; gen: number | null }
  const tot = counts?.tot ?? 0
  const gen = counts?.gen ?? 0
  return {
    ok: true,
    sessionId,
    projectId,
    bytesRead: 0,
    linesProcessed: input.messages.length,
    lastStepIndex: input.messages.length,
    messagesUpserted,
    partsUpserted,
    historyRowsUpserted,
    toolRowsTotal: tot,
    toolRowsGeneric: gen,
    genericRatioPct: tot > 0 ? Math.round((1000 * gen) / tot) / 10 : 0,
  }
}
