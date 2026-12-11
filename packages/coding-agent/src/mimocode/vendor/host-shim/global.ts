/**
 * host-shim/global.ts — Resolves `Global.Path.data` so unmodified upstream MiMo-Code
 * (`<data>/memory/{sessions,projects,global}/...`) maps seamlessly onto OMP's
 * native MiMo-Code state root (`~/.omp/memory/mimocode`, overridden by `OMP_MIMOCODE_ROOT`,
 * `EPOCH_STATE_ROOT`, or `AGY_EPOCH_MARKDOWN_ROOT`) with zero symlink loops.
 */
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

let customMemoryRoot: string | null = null

function expandHome(raw: string): string {
  return raw.replace(/^~(?=\/|$)/, os.homedir())
}

export function resolveEpochMarkdownRoot(): string {
  if (customMemoryRoot) return path.resolve(customMemoryRoot)
  for (const key of ["OMP_MIMOCODE_ROOT", "EPOCH_STATE_ROOT", "AGY_EPOCH_MARKDOWN_ROOT"]) {
    const val = (process.env[key] || "").trim()
    if (val) return path.resolve(expandHome(val))
  }
  const ompHome = (process.env.OMP_HOME || path.join(os.homedir(), ".omp")).trim()
  return path.resolve(expandHome(ompHome), "memory", "mimocode")
}

export function resolveMimoDataDir(): string {
  const mdRoot = resolveEpochMarkdownRoot()
  fs.mkdirSync(mdRoot, { recursive: true })
  const parent = path.dirname(mdRoot)
  const base = path.basename(mdRoot)
  // If caller already named the leaf dir `memory`, use its parent directly.
  if (base === "memory") return parent

  const h8 = crypto.createHash("sha256").update(mdRoot).digest("hex").slice(0, 8)
  const dataDir =
    base === "mimocode"
      ? path.join(parent, ".mimocode-data")
      : base === "epoch-markdown"
        ? path.join(parent, "epoch-mimo-data")
        : path.join(parent, `.mimo-data-${h8}`)
  fs.mkdirSync(dataDir, { recursive: true })

  const linkPath = path.join(dataDir, "memory")
  try {
    const lst = fs.lstatSync(linkPath)
    if (lst.isSymbolicLink()) {
      const target = path.resolve(path.dirname(linkPath), fs.readlinkSync(linkPath))
      if (target !== mdRoot) {
        fs.unlinkSync(linkPath)
        fs.symlinkSync(mdRoot, linkPath, "dir")
      }
    }
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code
    if (code === "ENOENT") {
      fs.symlinkSync(mdRoot, linkPath, "dir")
    } else {
      throw new Error(`GLOBAL_PATH_INVALID: failed ensuring memory bridge at ${linkPath}: ${String(err)}`)
    }
  }
  return dataDir
}

export function setMemoryRoot(root: string | null): void {
  customMemoryRoot = root ? path.resolve(expandHome(root)) : null
}

export const Global = {
  Path: {
    get data(): string {
      return resolveMimoDataDir()
    },
    get config(): string {
      const ompAgent = (process.env.OMP_AGENT_DIR || path.join(os.homedir(), ".omp", "agent")).trim()
      return path.resolve(expandHome(ompAgent))
    },
    get cache(): string {
      return path.join(resolveMimoDataDir(), "cache")
    },
    get log(): string {
      return path.join(resolveMimoDataDir(), "logs")
    },
  },
}
