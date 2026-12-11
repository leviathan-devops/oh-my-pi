/**
 * Thin Bun utility shim for verbatim XiaomiMiMo/MiMo-Code (@ a2ad358a) modules.
 * Mirrors upstream packages/cli/src/util/token.ts and provides a quiet Log shim
 * so session/budgeted-read.ts and session/checkpoint-validator.ts import cleanly
 * without modifying any of the 51 verbatim upstream files.
 */

const CHARS_PER_TOKEN = 4

export const Token = {
  estimate(input: string): number {
    return Math.max(0, Math.round((input || "").length / CHARS_PER_TOKEN))
  },

  parseQuantity(input: number | string, relativeTo?: number): number | undefined {
    if (typeof input === "number") return Number.isFinite(input) && input >= 0 ? Math.floor(input) : undefined
    const trimmed = input.trim()
    if (trimmed.endsWith("%")) {
      if (relativeTo === undefined) return undefined
      const pct = parseFloat(trimmed.slice(0, -1))
      if (!Number.isFinite(pct) || pct <= 0 || pct > 100) return undefined
      return Math.floor((relativeTo * pct) / 100)
    }
    const match = trimmed.match(/^(\d+(?:\.\d+)?)([KkMm]?)$/)
    if (!match) return undefined
    const scale = match[2] === "" ? 1 : match[2].toLowerCase() === "k" ? 1_000 : 1_000_000
    return Math.floor(parseFloat(match[1]) * scale)
  },

  format(value: number): string {
    if (value >= 1_000_000) return `${Number((value / 1_000_000).toFixed(2))}M`
    if (value >= 1_000) return `${Math.round(value / 1_000)}K`
    return `${value}`
  },
}

export interface Logger {
  debug(msg: string, meta?: Record<string, unknown>): void
  info(msg: string, meta?: Record<string, unknown>): void
  warn(msg: string, meta?: Record<string, unknown>): void
  error(msg: string, meta?: Record<string, unknown>): void
}

export const Log = {
  create(_opts: { service: string }): Logger {
    return {
      debug: () => {},
      info: () => {},
      warn: () => {},
      error: () => {},
    }
  },
}
