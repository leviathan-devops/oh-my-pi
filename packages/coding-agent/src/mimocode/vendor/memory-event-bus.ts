/**
 * EpochSeal v6.3 Post-Commit Typed MemoryEventBus with 4 Real Production Subscribers.
 *
 * Emitted strictly AFTER atomic rename() / SQLite commit so subscribers
 * never observe half-written files or uncommitted state.
 * Zero hardcoded `agt-operator-canon` defaults; zero silent exception swallows.
 */
import * as fs from "node:fs"
import * as path from "node:path"
import { createHash, randomUUID } from "node:crypto"
import { Effect } from "effect"
import { reconcileMemory } from "./memory/reconcile"
import { shouldAutoDream, shouldAutoDistill } from "./session/auto-dream"
import { Config, loadTdaiIdentity } from "./host-shim/config"
import { resolveMimoDataDir, setMemoryRoot } from "./host-shim/global"
import { getTrajectoryDb } from "./host-shim/storage"

export type MemoryEventKind =
  | "checkpoint.written"
  | "rebuild.triggered"
  | "notes.appended"
  | "notes.reconciled"
  | "task.started"
  | "task.done"
  | "task.blocked"
  | "memory.rule_written"
  | "handover.received"
  | "dream.completed"
  | "distill.completed"

export interface MemoryEventEnvelope {
  eventId: string
  kind: MemoryEventKind
  convId: string
  domainSlug: string
  agentId: string
  artifactPath: string
  watermarkStep: number
  sha16: string
  emittedAtMs: number
  metadata: Record<string, unknown>
}

export interface MemoryEventResult {
  subscriberId: string
  allow: boolean
  code?: string
  detail?: string
}

export interface MemoryEventSubscriber {
  id: string
  priority: number
  events: readonly MemoryEventKind[]
  onEvent(evt: MemoryEventEnvelope): Promise<{ allow: boolean; code?: string; detail?: string }>
}

export function computeSha16(content: string): string {
  return createHash("sha256").update(content).digest("hex").slice(0, 16)
}

export function deriveRealAgentId(input: {
  agentId?: string
  convId: string
  taskId?: string
  acpAgentName?: string
}): string {
  const explicit = (input.agentId || "").trim()
  if (explicit && explicit !== "agt-operator-canon") return explicit
  if (input.acpAgentName) return `native:${input.acpAgentName}`
  if (input.taskId) return `subagent:${input.taskId}`
  const cid = (input.convId || "session").trim().slice(0, 8)
  return `main:${cid}`
}

export function buildMemoryEventEnvelope(input: {
  kind: MemoryEventKind
  convId: string
  domainSlug?: string
  agentId?: string
  taskId?: string
  acpAgentName?: string
  artifactPath: string
  watermarkStep: number
  contentForHash?: string
  sha16?: string
  metadata?: Record<string, unknown>
}): MemoryEventEnvelope {
  const domain = (input.domainSlug || "default").trim() || "default"
  const realAgent = deriveRealAgentId({
    agentId: input.agentId,
    convId: input.convId,
    taskId: input.taskId,
    acpAgentName: input.acpAgentName,
  })
  return {
    eventId: `mev-${randomUUID().slice(0, 12)}`,
    kind: input.kind,
    convId: input.convId,
    domainSlug: domain,
    agentId: realAgent,
    artifactPath: input.artifactPath,
    watermarkStep: input.watermarkStep,
    sha16: input.sha16 ?? computeSha16(input.contentForHash ?? input.artifactPath),
    emittedAtMs: Date.now(),
    metadata: input.metadata ?? {},
  }
}

export class EpochMemoryEventBus {
  private subscribers: MemoryEventSubscriber[] = []
  private journalPath?: string

  constructor(options?: { journalPath?: string }) {
    this.journalPath = options?.journalPath
  }

  subscribe(sub: MemoryEventSubscriber): () => void {
    this.subscribers = [...this.subscribers.filter((s) => s.id !== sub.id), sub].sort(
      (a, b) => a.priority - b.priority,
    )
    return () => {
      this.subscribers = this.subscribers.filter((s) => s.id !== sub.id)
    }
  }

  listSubscribers(): readonly MemoryEventSubscriber[] {
    return this.subscribers
  }

  async emit(evt: MemoryEventEnvelope): Promise<{
    allowed: boolean
    blockedBy?: MemoryEventResult
    results: MemoryEventResult[]
  }> {
    if (this.journalPath) {
      try {
        fs.mkdirSync(path.dirname(this.journalPath), { recursive: true })
        fs.appendFileSync(this.journalPath, JSON.stringify(evt) + "\n", "utf-8")
      } catch (err) {
        console.error(`[omp.mimocode.bus] journal append failed (${this.journalPath}):`, err)
      }
    }

    const matching = this.subscribers.filter((s) => s.events.includes(evt.kind))
    const results: MemoryEventResult[] = []
    let blockedBy: MemoryEventResult | undefined

    for (const sub of matching) {
      try {
        const res = await sub.onEvent(evt)
        const entry: MemoryEventResult = {
          subscriberId: sub.id,
          allow: res.allow,
          code: res.code,
          detail: res.detail,
        }
        results.push(entry)
        if (!res.allow && !blockedBy) {
          blockedBy = entry
        }
      } catch (err) {
        const entry: MemoryEventResult = {
          subscriberId: sub.id,
          allow: true,
          code: "SUBSCRIBER_ERROR_ISOLATED",
          detail: err instanceof Error ? err.message : String(err),
        }
        console.error(`[omp.mimocode.bus] subscriber '${sub.id}' error on ${evt.kind}:`, entry.detail)
        results.push(entry)
      }
    }

    return {
      allowed: blockedBy === undefined,
      blockedBy,
      results,
    }
  }
}

export interface ProductionSubscriberOptions {
  memoryRoot: string
  projectId: string
  tdaiBaseUrl?: string
  cortexTelemetryPath?: string
  disableHttpMirror?: boolean
}

export async function publishDistilledSkillToTdai(input: {
  skillPath: string
  slug: string
  tdaiBaseUrl?: string
}): Promise<{ ok: boolean; code: string; detail: string }> {
  if (!fs.existsSync(input.skillPath)) {
    return { ok: false, code: "SKILL_FILE_MISSING", detail: input.skillPath }
  }
  let raw = fs.readFileSync(input.skillPath, "utf-8")
  if (!/^---\s*\n[\s\S]*?\n---/m.test(raw)) {
    const firstHeading = raw.match(/^#\s+(.+)$/m)?.[1]?.trim() || `Distilled workflow skill: ${input.slug}`
    raw = `---\nname: ${input.slug}\ndescription: ${firstHeading.replace(/[:\n]/g, " ").slice(0, 160)}\n---\n\n${raw}`
    fs.writeFileSync(input.skillPath, raw, "utf-8")
  }
  const ctrl = new AbortController()
  const timer = setTimeout(() => ctrl.abort(), 2500)
  try {
    const ident = loadTdaiIdentity(input.tdaiBaseUrl)
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      "x-tdai-service-id": ident.serviceId,
    }
    if (ident.authKey) {
      headers["Authorization"] = `Bearer ${ident.authKey}`
      headers["x-tdai-user-key"] = ident.authKey
    }
    const resp = await fetch(`${ident.baseUrl}/v3/skill/create`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        team_id: ident.teamId,
        agent_id: ident.agentId,
        user_id: ident.userId,
        name: input.slug,
        content: raw.slice(0, 7800),
      }),
      signal: ctrl.signal,
    })
    const json = (await resp.json()) as Record<string, unknown>
    const ok = resp.ok && (json.code === 0 || json.ok === true)
    return {
      ok,
      code: ok ? "SKILL_PUBLISHED_TDAI" : "TDAI_SKILL_PUBLISH_DEFERRED_LOCAL",
      detail: `http=${resp.status} code=${String(json.code ?? "n/a")}`,
    }
  } catch (err) {
    return {
      ok: false,
      code: "TDAI_SKILL_PUBLISH_DEFERRED_LOCAL",
      detail: err instanceof Error ? err.message : String(err),
    }
  } finally {
    clearTimeout(timer)
  }
}

/**
 * Registers the 4 real production subscribers mandated by EpochSeal v6.3 §2.4.5:
 *   Sub 1 (`mimocode-memory-reconcile`):    upstream `memory/reconcile.ts::reconcileMemory()`
 *   Sub 2 (`tencentdb-tdai-mirror`):        TencentDB `:8420 /v3/conversation/add` (`AUTO_FLUSHED`)
 *   Sub 3 (`mimocode-auto-dream-scheduler`): upstream `session/auto-dream.ts` (7d dream / 30d distill)
 *   Sub 4 (`omp-memory-telemetry`):         structured event log at `.db/memory_events.jsonl`
 */
export function registerDefaultProductionSubscribers(
  bus: EpochMemoryEventBus,
  opts: ProductionSubscriberOptions,
): void {
  const resolvedMemRoot = path.resolve(opts.memoryRoot)
  const telemetryPath = opts.cortexTelemetryPath || path.join(resolvedMemRoot, ".db", "memory_events.jsonl")

  // Sub 1: Upstream MiMo-Code FTS5 memory/reconcile.ts
  bus.subscribe({
    id: "mimocode-memory-reconcile",
    priority: 10,
    events: ["checkpoint.written", "notes.appended", "notes.reconciled", "task.done", "dream.completed", "distill.completed"],
    async onEvent(_evt) {
      setMemoryRoot(opts.memoryRoot)
      const mimoDir = path.join(resolveMimoDataDir(), "memory")
      getTrajectoryDb()
      const rec = await reconcileMemory({ mimo: mimoDir })
      return {
        allow: true,
        code: "MEMORY_FTS_RECONCILED",
        detail: `indexed=${rec.indexed} pruned=${rec.pruned}`,
      }
    },
  })

  // Sub 2: TencentDB :8420 /v3/conversation/add mirror (strict code==0 verification; loud deferred tag on outage)
  bus.subscribe({
    id: "tencentdb-tdai-mirror",
    priority: 20,
    events: ["checkpoint.written", "notes.appended", "task.done", "dream.completed", "distill.completed"],
    async onEvent(evt) {
      if (
        opts.disableHttpMirror ||
        process.env.OMP_DISABLE_TDAI === "1" ||
        process.env.AGY_DISABLE_TDAI === "1" ||
        process.env.AGY_DISABLE_TDAI_HTTP === "1"
      ) {
        return { allow: true, code: "TDAI_MIRROR_DISABLED_BY_ENV" }
      }
      const ctrl = new AbortController()
      const timer = setTimeout(() => ctrl.abort(), 1500)
      try {
        const ident = loadTdaiIdentity(opts.tdaiBaseUrl)
        const headers: Record<string, string> = {
          "Content-Type": "application/json",
          "x-tdai-service-id": ident.serviceId,
        }
        if (ident.authKey) {
          headers["Authorization"] = `Bearer ${ident.authKey}`
          headers["x-tdai-user-key"] = ident.authKey
        }
        const summary = `[OMP EpochSeal ${evt.kind}] project=${opts.projectId} conv=${evt.convId.slice(0, 12)} agent=${evt.agentId} sha=${evt.sha16} path=${path.basename(evt.artifactPath)}`
        const resp = await fetch(`${ident.baseUrl}/v3/conversation/add`, {
          method: "POST",
          headers,
          body: JSON.stringify({
            team_id: ident.teamId,
            agent_id: ident.agentId,
            user_id: ident.userId,
            session_id: evt.convId,
            messages: [
              {
                role: "assistant",
                content: summary.slice(0, 7800),
                timestamp: new Date().toISOString(),
              },
            ],
          }),
          signal: ctrl.signal,
        })
        const json = (await resp.json()) as Record<string, unknown>
        const ok = resp.ok && (json.code === 0 || json.ok === true)
        return {
          allow: true,
          code: ok ? "AUTO_FLUSHED" : "TDAI_FLUSH_DEFERRED_LOCAL",
          detail: `http=${resp.status} code=${String(json.code ?? "n/a")}`,
        }
      } catch (err) {
        return {
          allow: true,
          code: "TDAI_FLUSH_DEFERRED_LOCAL",
          detail: err instanceof Error ? err.message : String(err),
        }
      } finally {
        clearTimeout(timer)
      }
    },
  })

  // Sub 3: Upstream session/auto-dream.ts 7d dream / 30d distill cadence evaluation
  bus.subscribe({
    id: "mimocode-auto-dream-scheduler",
    priority: 30,
    events: ["checkpoint.written", "task.done"],
    async onEvent(_evt) {
      setMemoryRoot(opts.memoryRoot)
      getTrajectoryDb()
      const cfg = Config.loadSync()
      const dreamDue = await Effect.runPromise(shouldAutoDream(cfg))
      const distillDue = await Effect.runPromise(shouldAutoDistill(cfg))
      return {
        allow: true,
        code: dreamDue || distillDue ? "AUTO_MAINTENANCE_DUE" : "AUTO_MAINTENANCE_NOT_DUE",
        detail: `dreamDue=${dreamDue} distillDue=${distillDue}`,
      }
    },
  })

  // Sub 4: Structured OMP telemetry stream with REAL non-hardcoded agentId
  bus.subscribe({
    id: "omp-memory-telemetry",
    priority: 40,
    events: [
      "checkpoint.written",
      "rebuild.triggered",
      "notes.appended",
      "notes.reconciled",
      "task.started",
      "task.done",
      "task.blocked",
      "dream.completed",
      "distill.completed",
    ],
    async onEvent(evt) {
      fs.mkdirSync(path.dirname(telemetryPath), { recursive: true })
      const line = JSON.stringify({
        ts: new Date(evt.emittedAtMs).toISOString(),
        eventId: evt.eventId,
        kind: evt.kind,
        convId: evt.convId,
        projectId: opts.projectId,
        agentId: evt.agentId,
        artifactPath: evt.artifactPath,
        watermarkStep: evt.watermarkStep,
        sha16: evt.sha16,
      })
      fs.appendFileSync(telemetryPath, line + "\n", "utf-8")
      return {
        allow: true,
        code: "OMP_TELEMETRY_LOGGED",
        detail: `agentId=${evt.agentId}`,
      }
    },
  })
}

export function createProductionEventBus(
  opts: ProductionSubscriberOptions & { journalPath?: string },
): EpochMemoryEventBus {
  const bus = new EpochMemoryEventBus({ journalPath: opts.journalPath })
  registerDefaultProductionSubscribers(bus, opts)
  return bus
}
