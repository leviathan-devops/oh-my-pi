/**
 * grace-fallback-2888.ts — Strict #2888 Grace Law Fallback (<120 LOC).
 *
 * Invoked EXCLUSIVELY when the real multi-turn ACP `epochseal-checkpoint-writer`
 * subagent fails due to genuine timeout, context overflow, or exhausted validation retries.
 *
 * Guarantees:
 *   - Quarantines any invalid partial checkpoint.md via upstream `quarantineCheckpoint()`
 *   - Preserves an intact, validator-clean `§1..§11` safety checkpoint on disk
 *   - Labels telemetry explicitly as `modeUsed = "grace_fallback_2888"` (NEVER impersonates ACP/Hydrogen)
 *   - Leaves SQLite `curated=0` and `last_checkpoint_message_id` UNTOUCHED so next turn retries cleanly
 */
import * as fs from "fs"
import * as path from "path"
import { SessionID } from "./host-shim/schemas"
import { setMemoryRoot } from "./host-shim/global"
import { checkpointPath } from "./session/checkpoint-paths"
import { quarantineCheckpoint } from "./session/checkpoint-retry"
import { CHECKPOINT_TEMPLATE } from "./session/checkpoint-templates"
import { validateSnapshot } from "./session/checkpoint-validator"
import { atomicWriteFileSync } from "./sqlite-driver"

export interface GraceFallbackInput {
  convId: string
  projectId: string
  memoryRoot: string
  reason: string
  activeIntentQuote?: string
  preservedPriorBody?: string
}

export interface GraceFallbackResult {
  ok: true
  modeUsed: "grace_fallback_2888"
  fallbackReason: string
  checkpointPath: string
  quarantinedPath: string | null
  curatedCommitted: false
  watermarkAdvanced: false
}

function buildMinimalSafeCheckpoint(input: GraceFallbackInput): string {
  const quote = (input.activeIntentQuote || "Resume active session task cleanly.").replace(/\s+/g, " ").trim().slice(0, 320)
  const reasonClean = input.reason.replace(/\s+/g, " ").trim().slice(0, 240)
  const topic = `Grace fallback checkpoint for ${input.projectId}`.slice(0, 78)
  const sections: Array<[string, string]> = [
    ["## §1 Active intent", `> "${quote}"`],
    ["## §2 Next concrete action", "Retry checkpoint synthesis on next threshold crossing after transient ACP failure."],
    ["## §3 Directives (this session)", "(none)"],
    ["## §4 Task tree", "(none)"],
    ["## §5 Current work", `### Execution context\n- Grace fallback #2888 preserved continuity for project \`${input.projectId}\` (watermark held for retry).`],
    ["## §6 Files and code sections", "(none)"],
    ["## §7 Discovered knowledge (cross-task)", "### Discovered\n(none)"],
    ["## §8 Errors and fixes", `### Dead ends\n- ACP checkpoint writer fault (${reasonClean}); quarantined invalid output and engaged Grace Fallback #2888.`],
    ["## §9 Live resources", `### Live resources\n- modeUsed: grace_fallback_2888\n### Session metadata\n- session: ${input.convId}`],
    ["## §10 Design decisions and discussion outcomes", "(none)"],
    ["## §11 Open notes", "(none)"],
  ]
  const lines = CHECKPOINT_TEMPLATE.split("\n")
  const out: string[] = [`Topic: ${topic}`, ""]
  let activeBody: string | null = null
  for (const ln of lines) {
    out.push(ln)
    const match = sections.find(([h]) => ln.trim().startsWith(h))
    if (match) {
      activeBody = match[1]
    } else if (activeBody && ln.trim().startsWith("_") && ln.trim().endsWith("_")) {
      out.push(activeBody)
      activeBody = null
    }
  }
  return out.join("\n").trimEnd() + "\n"
}

export async function writeGraceFallback2888(input: GraceFallbackInput): Promise<GraceFallbackResult> {
  setMemoryRoot(input.memoryRoot)
  const sid = SessionID.make(input.convId)
  const ckptFile = checkpointPath(sid)
  const invalidFile = path.join(path.dirname(ckptFile), "checkpoint.invalid.md")

  let quarantinedPath: string | null = null
  if (fs.existsSync(ckptFile)) {
    const existing = fs.readFileSync(ckptFile, "utf-8")
    const errs = validateSnapshot(existing, "checkpoint.md").filter((v) => v.severity === "error")
    if (errs.length > 0 || !existing.trim()) {
      await quarantineCheckpoint(sid)
      if (fs.existsSync(invalidFile)) quarantinedPath = invalidFile
    }
  }

  // If a prior valid checkpoint survived on disk, restore it; otherwise write a minimal validator-clean §1..§11 body
  if (!fs.existsSync(ckptFile)) {
    const priorOk =
      input.preservedPriorBody &&
      validateSnapshot(input.preservedPriorBody, "checkpoint.md").filter((v) => v.severity === "error").length === 0
    const body = priorOk ? input.preservedPriorBody! : buildMinimalSafeCheckpoint(input)
    atomicWriteFileSync(ckptFile, body)
  }

  return {
    ok: true,
    modeUsed: "grace_fallback_2888",
    fallbackReason: `SUMMARY_OVERFLOW_2888_FALLBACK: ${input.reason}`,
    checkpointPath: ckptFile,
    quarantinedPath,
    curatedCommitted: false,
    watermarkAdvanced: false,
  }
}
