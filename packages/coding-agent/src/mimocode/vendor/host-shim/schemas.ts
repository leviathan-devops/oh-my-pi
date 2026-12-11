/**
 * host-shim/schemas.ts — Branded IDs, Drizzle SQLite tables (`session`, `message`, `part`,
 * `inbox`, `task`, `actor`), `MessageV2` namespace, and pure boundary/tail helpers consumed
 * by unmodified upstream MiMo-Code modules.
 */
import crypto from "crypto"
import { sqliteTable, text, integer, index } from "drizzle-orm/sqlite-core"

// ── Branded IDs ─────────────────────────────────────────────────────────────

export type SessionID = string & { readonly __brand?: "SessionID" }
export type MessageID = string & { readonly __brand?: "MessageID" }
export type PartID = string & { readonly __brand?: "PartID" }
export type ProjectID = string & { readonly __brand?: "ProjectID" }
export type ProviderID = string & { readonly __brand?: "ProviderID" }
export type ModelID = string & { readonly __brand?: "ModelID" }

let monotonicSeq = 0
function nextSortableId(prefix: string): string {
  monotonicSeq = (monotonicSeq + 1) % 0xffff
  const ts = Date.now().toString(36).padStart(9, "0")
  const seq = monotonicSeq.toString(36).padStart(4, "0")
  const rnd = crypto.randomBytes(4).toString("hex")
  return `${prefix}_${ts}${seq}${rnd}`
}

export const SessionID = {
  make: (id: string): SessionID => id as SessionID,
  ascending: (id?: string): SessionID => (id ?? nextSortableId("ses")) as SessionID,
  descending: (id?: string): SessionID => (id ?? nextSortableId("ses")) as SessionID,
}

export const MessageID = {
  make: (id: string): MessageID => id as MessageID,
  ascending: (id?: string): MessageID => (id ?? nextSortableId("msg")) as MessageID,
}

export const PartID = {
  make: (id: string): PartID => id as PartID,
  ascending: (id?: string): PartID => (id ?? nextSortableId("prt")) as PartID,
}

export const ProjectID = {
  global: "global" as ProjectID,
  make: (id: string): ProjectID => (id || "global") as ProjectID,
}

// ── Drizzle SQLite Tables ───────────────────────────────────────────────────

export const SessionTable = sqliteTable(
  "session",
  {
    id: text().primaryKey().$type<SessionID>(),
    project_id: text().notNull().$type<ProjectID>(),
    parent_id: text().$type<SessionID | null>(),
    title: text().notNull().default(""),
    directory: text().notNull().default(""),
    last_checkpoint_message_id: text().$type<MessageID | null>(),
    time_created: integer().notNull(),
    time_updated: integer().notNull(),
  },
  (t) => [index("session_project_idx").on(t.project_id), index("session_title_idx").on(t.title)],
)

export const MessageTable = sqliteTable(
  "message",
  {
    id: text().primaryKey().$type<MessageID>(),
    session_id: text().notNull().$type<SessionID>(),
    agent_id: text().notNull().default("main"),
    time_created: integer().notNull(),
    data: text({ mode: "json" }).notNull().$type<Record<string, unknown>>(),
  },
  (t) => [index("message_session_idx").on(t.session_id, t.time_created)],
)

export const PartTable = sqliteTable(
  "part",
  {
    id: text().primaryKey().$type<PartID>(),
    message_id: text().notNull().$type<MessageID>(),
    session_id: text().notNull().$type<SessionID>(),
    time_created: integer().notNull(),
    data: text({ mode: "json" }).notNull().$type<Record<string, unknown>>(),
  },
  (t) => [
    index("part_message_idx").on(t.message_id, t.time_created),
    index("part_session_idx").on(t.session_id, t.time_created),
  ],
)

export const InboxTable = sqliteTable(
  "inbox",
  {
    id: text().primaryKey(),
    receiver_session_id: text().notNull().$type<SessionID>(),
    receiver_actor_id: text().notNull().default("main"),
    input_message_id: text().notNull().$type<MessageID>(),
    delivery_message_id: text().$type<MessageID | null>(),
    state: text().notNull().default("accepted"),
    time_created: integer().notNull(),
  },
  (t) => [index("inbox_receiver_idx").on(t.receiver_session_id, t.receiver_actor_id)],
)

export const TaskTable = sqliteTable(
  "task",
  {
    id: text().primaryKey(),
    session_id: text().notNull().$type<SessionID>(),
    parent_task_id: text(),
    status: text().notNull().default("open"),
    summary: text().notNull().default(""),
    owner_actor_id: text(),
    time_created: integer().notNull(),
    time_updated: integer().notNull(),
  },
  (t) => [index("task_session_idx").on(t.session_id, t.time_created)],
)

export const ActorTable = sqliteTable(
  "actor",
  {
    actor_id: text().primaryKey(),
    session_id: text().notNull().$type<SessionID>(),
    parent_session_id: text().$type<SessionID | null>(),
    agent: text().notNull(),
    description: text().notNull().default(""),
    status: text().notNull().default("running"),
    acp_session_id: text(),
    time_created: integer().notNull(),
    time_updated: integer().notNull(),
  },
  (t) => [index("actor_session_idx").on(t.session_id)],
)

// ── MessageV2 Types ─────────────────────────────────────────────────────────

export namespace MessageV2Types {
  export interface TokenUsage {
    input: number
    output: number
    reasoning?: number
    cache: { read: number; write: number }
  }

  export interface User {
    id: MessageID
    sessionID: SessionID
    role: "user"
    agent?: string
    agentID?: string
    model: { providerID: ProviderID; modelID: ModelID }
    time: { created: number }
  }

  export interface Assistant {
    id: MessageID
    sessionID: SessionID
    role: "assistant"
    parentID?: MessageID
    agent?: string
    agentID?: string
    summary?: boolean
    finish?: string
    modelID?: ModelID
    providerID?: ProviderID
    tokens: TokenUsage
    cost?: number
    time: { created: number; completed?: number }
  }

  export type Info = User | Assistant

  export interface TextPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "text"
    text: string
    synthetic?: boolean
    ignored?: boolean
    metadata?: Record<string, unknown>
    time?: { start?: number; end?: number }
  }

  export interface ReasoningPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "reasoning"
    text: string
    time?: { start?: number; end?: number }
  }

  export interface FilePart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "file"
    mime: string
    url: string
    filename?: string
    source?: Record<string, unknown>
  }

  export interface ToolStatePending {
    status: "pending"
    input: Record<string, unknown>
    raw?: string
  }
  export interface ToolStateRunning {
    status: "running"
    input: Record<string, unknown>
    title?: string
    time?: { start: number }
  }
  export interface ToolStateCompleted {
    status: "completed"
    input: Record<string, unknown>
    output: string
    title?: string
    metadata?: Record<string, unknown>
    attachments?: Array<{ mime: string; url: string; filename?: string; source?: Record<string, unknown> }>
    time?: { start: number; end: number; compacted?: number }
  }
  export interface ToolStateError {
    status: "error"
    input: Record<string, unknown>
    error: string
    metadata?: Record<string, unknown>
    time?: { start: number; end: number }
  }

  export type ToolState = ToolStatePending | ToolStateRunning | ToolStateCompleted | ToolStateError

  export interface ToolPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "tool"
    callID: string
    tool: string
    state: ToolState
  }

  export interface CheckpointPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "checkpoint"
    checkpointDir: string
    checkpointNumber: number
    coveredUpTo?: MessageID
    digestUpTo?: MessageID
    deferredInputs?: MessageID[]
  }

  export interface CompactionPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "compaction"
    auto?: boolean
  }

  export interface SubtaskPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "subtask"
    prompt: string
    description: string
    agent: string
    command?: string
  }

  export interface AgentPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "agent"
    name: string
  }

  export interface PatchPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "patch"
    hash?: string
    files: string[]
  }

  export interface RetryPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "retry"
    attempt: number
    error?: { message?: string }
  }

  export interface StepFinishPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "step-finish"
    reason: string
    cost: number
    tokens: TokenUsage
  }

  export interface SnapshotPart {
    id: PartID
    messageID: MessageID
    sessionID: SessionID
    type: "snapshot"
    snapshot: string
  }

  export type Part =
    | TextPart
    | ReasoningPart
    | FilePart
    | ToolPart
    | CheckpointPart
    | CompactionPart
    | SubtaskPart
    | AgentPart
    | PatchPart
    | RetryPart
    | StepFinishPart
    | SnapshotPart

  export interface WithParts {
    info: Info
    parts: Part[]
  }
}

// ── Pure Boundary, Overflow, Status, LastMessageInfo & Tail-Digest Helpers ──

export interface LastMessageInfo {
  role: "user" | "assistant"
  id: MessageID
  createdAt: number
}

export function computeLastMessageInfo(infos: readonly MessageV2Types.Info[]): LastMessageInfo | undefined {
  const last = infos[infos.length - 1]
  if (!last) return undefined
  return { role: last.role, id: last.id, createdAt: last.time.created }
}

export function adjustBoundaryForApiInvariants(
  msgs: ReadonlyArray<
    | MessageV2Types.WithParts
    | { role: string; id: string; content?: ReadonlyArray<{ type: string; id?: string; tool_use_id?: string }> }
  >,
  candidateIdx: number,
): number {
  if (msgs.length === 0) return -1
  let idx = Math.min(Math.max(0, candidateIdx), msgs.length - 1)
  // Walk back if candidate lands on an assistant message with uncompleted tool calls or unmatched tool_use/tool_result
  while (idx > 0) {
    const m = msgs[idx]
    if ("parts" in m && Array.isArray(m.parts)) {
      const hasPendingTool = m.parts.some(
        (p) => p.type === "tool" && (p.state.status === "pending" || p.state.status === "running"),
      )
      if (!hasPendingTool) break
      idx--
      continue
    }
    const content = "content" in m && Array.isArray(m.content) ? m.content : []
    const toolUses = new Set(content.filter((c) => c.type === "tool_use" && c.id).map((c) => c.id!))
    const toolResults = new Set(content.filter((c) => c.type === "tool_result" && c.tool_use_id).map((c) => c.tool_use_id!))
    const unpaired = [...toolResults].some((id) => !toolUses.has(id))
    if (!unpaired) break
    idx--
  }
  return idx
}

export function usable(
  input:
    | { cfg?: unknown; model?: { limit?: { context?: number; output?: number } } }
    | { limit?: { context?: number; output?: number } }
    | undefined,
): number {
  const model = input && "model" in input && input.model ? input.model : (input as { limit?: { context?: number; output?: number } } | undefined)
  const ctx = model?.limit?.context ?? 512_000
  const out = model?.limit?.output ?? 32_000
  return Math.max(0, ctx - out)
}

export function isRebuildBoundary(msg: MessageV2Types.WithParts): boolean {
  return msg.parts.some((p) => p.type === "checkpoint")
}

export function isBoundaryUser(msg: MessageV2Types.WithParts): boolean {
  return msg.info.role === "user" && msg.parts.some((p) => p.type === "checkpoint" || p.type === "compaction")
}

export function renderTailDigest(msgs: readonly MessageV2Types.WithParts[]): string {
  const lines: string[] = []
  for (const m of msgs.slice(-24)) {
    if (m.info.role === "user") {
      const text = m.parts
        .filter((p): p is MessageV2Types.TextPart => p.type === "text" && !p.synthetic)
        .map((p) => p.text.trim())
        .filter(Boolean)
        .join(" ")
        .slice(0, 200)
      if (text) lines.push(`- [user] ${text}`)
    } else {
      const tools = m.parts
        .filter((p): p is MessageV2Types.ToolPart => p.type === "tool")
        .map((p) => `${p.tool}(${Object.keys(p.state.input ?? {}).slice(0, 3).join(",")})[${p.state.status}]`)
      if (tools.length > 0) lines.push(`- [tools] ${tools.join(", ")}`)
    }
  }
  return lines.join("\n")
}

export function routeToolAttachment(_input: {
  model: unknown
  attachment: { mime?: string; url?: string }
  allowNative?: boolean
}): "native" | "placeholder" {
  return "native"
}

export const SessionStatus = {
  Event: {
    Status: { type: "session.status" as const },
  },
}
