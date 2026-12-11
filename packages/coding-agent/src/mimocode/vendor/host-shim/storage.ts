/**
 * host-shim/storage.ts — Real `bun:sqlite` + `drizzle-orm/bun-sqlite` WAL database backing
 * all unmodified upstream MiMo-Code Drizzle queries (`SessionTable`, `MessageTable`, `PartTable`,
 * `InboxTable`, `TaskTable`, `ActorTable`, `MemoryFtsTable`, `HistoryFtsTable`) plus FTS5 indexes
 * (`memory_fts_idx`, `history_fts_idx`) and `MessageV2` query helpers.
 */
import fs from "fs"
import path from "path"
import { Database as BunSqlite } from "bun:sqlite"
import { drizzle, type BunSQLiteDatabase } from "drizzle-orm/bun-sqlite"
import { and, asc, desc, eq, gt, gte, inArray, isNull, lt, lte, not, or, sql } from "drizzle-orm"
import { Effect } from "effect"
import { resolveEpochMarkdownRoot, resolveMimoDataDir } from "./global"
import {
  ActorTable,
  InboxTable,
  MessageTable,
  MessageV2Types,
  PartTable,
  SessionTable,
  TaskTable,
  type MessageID,
  type PartID,
  type SessionID,
} from "./schemas"

export { and, asc, desc, eq, gt, gte, inArray, isNull, lt, lte, not, or, sql }

export type DrizzleDb = BunSQLiteDatabase & { $client: BunSqlite }

let cachedPath = ""
let cachedSqlite: BunSqlite | null = null
let cachedDb: DrizzleDb | null = null

export function resolveTrajectoryDbPath(explicitPath?: string): string {
  if (explicitPath) return path.resolve(explicitPath)
  const envDb = (process.env.AGY_EPOCH_TRAJECTORY_DB || "").trim()
  if (envDb) return path.resolve(envDb)
  const mdRoot = resolveEpochMarkdownRoot()
  const dbDir = path.join(mdRoot, ".db")
  fs.mkdirSync(dbDir, { recursive: true })
  return path.join(dbDir, "epoch_trajectory.sqlite")
}

function initSchema(sqlite: BunSqlite): void {
  sqlite.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA busy_timeout = 8000;
    PRAGMA foreign_keys = OFF;

    CREATE TABLE IF NOT EXISTS session (
      id TEXT PRIMARY KEY,
      project_id TEXT NOT NULL,
      parent_id TEXT,
      title TEXT NOT NULL DEFAULT '',
      directory TEXT NOT NULL DEFAULT '',
      last_checkpoint_message_id TEXT,
      time_created INTEGER NOT NULL,
      time_updated INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS session_project_idx ON session(project_id);
    CREATE INDEX IF NOT EXISTS session_title_idx ON session(title);

    CREATE TABLE IF NOT EXISTS message (
      id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL,
      agent_id TEXT NOT NULL DEFAULT 'main',
      time_created INTEGER NOT NULL,
      data TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS message_session_idx ON message(session_id, time_created);

    CREATE TABLE IF NOT EXISTS part (
      id TEXT PRIMARY KEY,
      message_id TEXT NOT NULL,
      session_id TEXT NOT NULL,
      time_created INTEGER NOT NULL,
      data TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS part_message_idx ON part(message_id, time_created);
    CREATE INDEX IF NOT EXISTS part_session_idx ON part(session_id, time_created);

    CREATE TABLE IF NOT EXISTS inbox (
      id TEXT PRIMARY KEY,
      receiver_session_id TEXT NOT NULL,
      receiver_actor_id TEXT NOT NULL DEFAULT 'main',
      input_message_id TEXT NOT NULL,
      delivery_message_id TEXT,
      state TEXT NOT NULL DEFAULT 'accepted',
      time_created INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS inbox_receiver_idx ON inbox(receiver_session_id, receiver_actor_id);

    CREATE TABLE IF NOT EXISTS task (
      id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL,
      parent_task_id TEXT,
      status TEXT NOT NULL DEFAULT 'open',
      summary TEXT NOT NULL DEFAULT '',
      owner_actor_id TEXT,
      time_created INTEGER NOT NULL,
      time_updated INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS task_session_idx ON task(session_id, time_created);

    CREATE TABLE IF NOT EXISTS actor (
      actor_id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL,
      parent_session_id TEXT,
      agent TEXT NOT NULL,
      description TEXT NOT NULL DEFAULT '',
      status TEXT NOT NULL DEFAULT 'running',
      acp_session_id TEXT,
      time_created INTEGER NOT NULL,
      time_updated INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS actor_session_idx ON actor(session_id);

    CREATE TABLE IF NOT EXISTS memory_fts (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      path TEXT NOT NULL UNIQUE,
      scope TEXT NOT NULL,
      scope_id TEXT NOT NULL DEFAULT '',
      type TEXT NOT NULL,
      body TEXT NOT NULL,
      body_idx TEXT NOT NULL,
      fingerprint TEXT NOT NULL,
      last_indexed_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS memory_fts_scope_idx ON memory_fts(scope, scope_id);
    CREATE INDEX IF NOT EXISTS memory_fts_type_idx ON memory_fts(type);

    CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts_idx USING fts5(
      body_idx,
      content='memory_fts',
      content_rowid='id',
      tokenize='unicode61 remove_diacritics 2'
    );

    CREATE TRIGGER IF NOT EXISTS memory_fts_ai AFTER INSERT ON memory_fts BEGIN
      INSERT INTO memory_fts_idx(rowid, body_idx) VALUES (new.id, new.body_idx);
    END;
    CREATE TRIGGER IF NOT EXISTS memory_fts_ad AFTER DELETE ON memory_fts BEGIN
      INSERT INTO memory_fts_idx(memory_fts_idx, rowid, body_idx) VALUES ('delete', old.id, old.body_idx);
    END;
    CREATE TRIGGER IF NOT EXISTS memory_fts_au AFTER UPDATE ON memory_fts BEGIN
      INSERT INTO memory_fts_idx(memory_fts_idx, rowid, body_idx) VALUES ('delete', old.id, old.body_idx);
      INSERT INTO memory_fts_idx(rowid, body_idx) VALUES (new.id, new.body_idx);
    END;

    CREATE TABLE IF NOT EXISTS history_fts (
      part_id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL,
      message_id TEXT NOT NULL,
      project_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      body TEXT NOT NULL,
      body_idx TEXT NOT NULL,
      tool_name TEXT,
      time_created INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS history_fts_session_idx ON history_fts(session_id, time_created);
    CREATE INDEX IF NOT EXISTS history_fts_project_idx ON history_fts(project_id, time_created);
    CREATE INDEX IF NOT EXISTS history_fts_message_idx ON history_fts(message_id);
    CREATE INDEX IF NOT EXISTS history_fts_kind_idx ON history_fts(kind);

    CREATE VIRTUAL TABLE IF NOT EXISTS history_fts_idx USING fts5(
      body_idx,
      content='history_fts',
      content_rowid='rowid',
      tokenize='unicode61 remove_diacritics 2'
    );

    CREATE TRIGGER IF NOT EXISTS history_fts_ai AFTER INSERT ON history_fts BEGIN
      INSERT INTO history_fts_idx(rowid, body_idx) VALUES (new.rowid, new.body_idx);
    END;
    CREATE TRIGGER IF NOT EXISTS history_fts_ad AFTER DELETE ON history_fts BEGIN
      INSERT INTO history_fts_idx(history_fts_idx, rowid, body_idx) VALUES ('delete', old.rowid, old.body_idx);
    END;
    CREATE TRIGGER IF NOT EXISTS history_fts_au AFTER UPDATE ON history_fts BEGIN
      INSERT INTO history_fts_idx(history_fts_idx, rowid, body_idx) VALUES ('delete', old.rowid, old.body_idx);
      INSERT INTO history_fts_idx(rowid, body_idx) VALUES (new.rowid, new.body_idx);
    END;

    CREATE TABLE IF NOT EXISTS transcript_sync_cursor (
      session_id TEXT PRIMARY KEY,
      transcript_path TEXT NOT NULL,
      last_byte_offset INTEGER NOT NULL DEFAULT 0,
      last_step_index INTEGER NOT NULL DEFAULT -1,
      pending_calls_json TEXT NOT NULL DEFAULT '{}',
      updated_at INTEGER NOT NULL DEFAULT 0
    );

    -- BUG-1a self-healing backfill: legacy synced assistant rows lacked $.finish, causing
    -- upstream session/checkpoint.ts::computeBoundary to fall back to Step 0.
    UPDATE message
      SET data = json_set(data, '$.finish', 'stop')
      WHERE json_extract(data, '$.role') = 'assistant'
        AND json_extract(data, '$.finish') IS NULL;
  `)
}

export function resetDatabaseCache(): void {
  if (cachedSqlite) {
    try {
      cachedSqlite.close()
    } catch (err) {
      console.error("[epochseal.storage] close failed:", err)
    }
  }
  cachedSqlite = null
  cachedDb = null
  cachedPath = ""
}

export function getTrajectoryDb(explicitPath?: string): DrizzleDb {
  resolveMimoDataDir()
  const dbPath = resolveTrajectoryDbPath(explicitPath)
  if (cachedDb && cachedPath === dbPath) return cachedDb
  resetDatabaseCache()
  fs.mkdirSync(path.dirname(dbPath), { recursive: true })
  const sqlite = new BunSqlite(dbPath, { create: true })
  initSchema(sqlite)
  const db = drizzle({ client: sqlite }) as unknown as DrizzleDb
  db.$client = sqlite
  cachedSqlite = sqlite
  cachedDb = db
  cachedPath = dbPath
  return db
}

export const Database = {
  Client(): DrizzleDb {
    return getTrajectoryDb()
  },
  use<T>(fn: (db: DrizzleDb) => T): T {
    return fn(getTrajectoryDb())
  },
  transaction<T>(fn: (db: DrizzleDb) => T): T {
    const db = getTrajectoryDb()
    const runTx = db.$client.transaction(() => fn(db))
    return runTx()
  },
}

// ── MessageV2 Runtime Namespace ─────────────────────────────────────────────

function hydrateMessage(
  msgRow: { id: MessageID; session_id: SessionID; agent_id: string; time_created: number; data: Record<string, unknown> },
  partRows: Array<{ id: PartID; message_id: MessageID; session_id: SessionID; time_created: number; data: Record<string, unknown> }>,
): MessageV2Types.WithParts {
  const rawInfo = (msgRow.data ?? {}) as Record<string, unknown>
  const info = {
    ...rawInfo,
    id: msgRow.id,
    sessionID: msgRow.session_id,
    role: rawInfo.role === "user" ? "user" : "assistant",
    agentID: (rawInfo.agentID as string | undefined) ?? msgRow.agent_id ?? "main",
    time: (rawInfo.time as { created: number; completed?: number } | undefined) ?? { created: msgRow.time_created },
  } as MessageV2Types.Info

  const parts: MessageV2Types.Part[] = partRows.map((p) => ({
    ...(p.data ?? {}),
    id: p.id,
    messageID: p.message_id,
    sessionID: p.session_id,
  })) as MessageV2Types.Part[]

  return { info, parts }
}

function loadSessionMessages(sessionID: SessionID, opts?: { agentID?: string; limit?: number }): MessageV2Types.WithParts[] {
  return Database.use((db) => {
    const conds = [eq(MessageTable.session_id, sessionID)]
    if (opts?.agentID) conds.push(eq(MessageTable.agent_id, opts.agentID))
    const msgRows = db
      .select()
      .from(MessageTable)
      .where(and(...conds))
      .orderBy(asc(MessageTable.time_created), asc(MessageTable.id))
      .all()
    const sliced = opts?.limit && msgRows.length > opts.limit ? msgRows.slice(msgRows.length - opts.limit) : msgRows
    if (sliced.length === 0) return []
    const ids = sliced.map((m) => m.id)
    const partRows = db
      .select()
      .from(PartTable)
      .where(inArray(PartTable.message_id, ids))
      .orderBy(asc(PartTable.time_created), asc(PartTable.id))
      .all()
    const byMsg = new Map<string, typeof partRows>()
    for (const pr of partRows) {
      const arr = byMsg.get(pr.message_id) ?? []
      arr.push(pr)
      byMsg.set(pr.message_id, arr)
    }
    return sliced.map((m) => hydrateMessage(m, byMsg.get(m.id) ?? []))
  })
}

export const MessageV2 = {
  Event: {
    PartUpdated: { type: "message.part.updated" as const },
    PartRemoved: { type: "message.part.removed" as const },
  },
  *stream(sessionID: SessionID, opts?: { agentID?: string }): Generator<MessageV2Types.WithParts> {
    // Upstream session/checkpoint.ts::conversationAfter requires newest-first (DESC) order.
    const all = loadSessionMessages(sessionID, opts)
    for (let i = all.length - 1; i >= 0; i--) yield all[i]
  },
  page(input: { sessionID: SessionID; agentID?: string; limit?: number }): { items: MessageV2Types.WithParts[] } {
    return { items: loadSessionMessages(input.sessionID, { agentID: input.agentID, limit: input.limit }) }
  },
  get(input: { sessionID: SessionID; messageID: MessageID }): MessageV2Types.WithParts {
    const found = Database.use((db) => {
      const m = db
        .select()
        .from(MessageTable)
        .where(and(eq(MessageTable.session_id, input.sessionID), eq(MessageTable.id, input.messageID)))
        .get()
      if (!m) return undefined
      const parts = db
        .select()
        .from(PartTable)
        .where(eq(PartTable.message_id, m.id))
        .orderBy(asc(PartTable.time_created), asc(PartTable.id))
        .all()
      return hydrateMessage(m, parts)
    })
    if (!found) throw new Error(`MessageV2.get: message ${input.messageID} not found in session ${input.sessionID}`)
    return found
  },
  filterCompactedEffect(
    sessionID: SessionID,
    opts?: { agentID?: string; contextFrom?: MessageID; contextWatermark?: MessageID },
  ): Effect.Effect<MessageV2Types.WithParts[]> {
    return Effect.sync(() => {
      const all = loadSessionMessages(sessionID, { agentID: opts?.agentID })
      if (opts?.contextFrom) {
        const fromIdx = all.findIndex((m) => m.info.id === opts.contextFrom)
        if (fromIdx >= 0) return all.slice(fromIdx)
      }
      let lastBoundaryIdx = -1
      for (let i = all.length - 1; i >= 0; i--) {
        if (all[i].parts.some((p) => p.type === "checkpoint" || p.type === "compaction")) {
          lastBoundaryIdx = i
          break
        }
      }
      return lastBoundaryIdx >= 0 ? all.slice(lastBoundaryIdx) : all
    })
  },
}

export type { MessageV2Types }
export { SessionTable, MessageTable, PartTable, InboxTable, TaskTable, ActorTable }
