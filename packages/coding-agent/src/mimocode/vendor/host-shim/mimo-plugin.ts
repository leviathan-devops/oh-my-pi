/**
 * host-shim/mimo-plugin.ts — Exact `@mimo-ai/plugin` TypeScript interface facade
 * consumed by verbatim upstream `plugin/checkpoint-splitover.ts`,
 * `plugin/subagent-progress-checker.ts`, and `session/trajectory.ts`.
 */

export interface PluginClient {
  config: {
    get: () => Promise<{ data?: Record<string, unknown> } | undefined>
  }
}

export interface PluginInput {
  project: { id: string; worktree?: string }
  directory?: string
  worktree?: string
  client: PluginClient
}

export interface ActorHookMatcher {
  agentType?: {
    include?: readonly string[]
    excludeOnly?: readonly string[]
  }
}

export interface ActorStopInput {
  sessionID: string
  parentSessionID?: string
  actorID: string
  agentType: string
  task_id?: string
  canWrite?: boolean
}

export interface ActorStopOutput {
  continue?: boolean
  reason?: string
}

export interface Hooks {
  "actor.preStop"?: {
    matcher?: ActorHookMatcher
    run: (input: ActorStopInput, output: ActorStopOutput) => Promise<void>
  }
  "actor.postStop"?: {
    matcher?: ActorHookMatcher
    run: (input: ActorStopInput, output: ActorStopOutput) => Promise<void>
  }
}

export type TrajectoryPart =
  | { type: "text"; text: string; synthetic?: boolean }
  | { type: "reasoning"; text: string }
  | {
      type: "tool"
      callID: string
      tool: string
      status: "pending" | "running" | "completed" | "error"
      input?: Record<string, unknown>
      output?: string
      error?: string
    }
  | { type: "file"; mime: string; url: string; filename?: string }

export interface TrajectoryMessage {
  id: string
  role: "user" | "assistant"
  time: { created: number; completed?: number }
  parts: TrajectoryPart[]
}
