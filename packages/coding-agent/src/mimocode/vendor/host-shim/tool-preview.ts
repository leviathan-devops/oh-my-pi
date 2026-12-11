/**
 * host-shim/tool-preview.ts — UTF-8 byte & line bounded preview matching upstream `tool/preview.ts`
 * consumed by verbatim `history/index-preview.ts` and `history/extract.ts`.
 */

export const MAX_BYTES = 16 * 1024
export const MAX_LINES = 400

export interface PreviewOptions {
  maxBytes?: number
  maxLines?: number
  direction?: "head" | "tail"
}

export interface PreviewResult {
  content: string
  truncated: boolean
}

function sliceUtf8Head(text: string, maxBytes: number): string {
  if (maxBytes <= 0) return ""
  const buf = Buffer.from(text, "utf-8")
  if (buf.length <= maxBytes) return text
  let end = maxBytes
  while (end > 0 && (buf[end] & 0xc0) === 0x80) end--
  return buf.subarray(0, end).toString("utf-8")
}

function sliceUtf8Tail(text: string, maxBytes: number): string {
  if (maxBytes <= 0) return ""
  const buf = Buffer.from(text, "utf-8")
  if (buf.length <= maxBytes) return text
  let start = buf.length - maxBytes
  while (start < buf.length && (buf[start] & 0xc0) === 0x80) start++
  return buf.subarray(start).toString("utf-8")
}

export function previewToolOutput(text: string, opts: PreviewOptions = {}): PreviewResult {
  const src = String(text ?? "")
  const maxBytes = opts.maxBytes ?? 16 * 1024
  const maxLines = opts.maxLines ?? 400
  const direction = opts.direction ?? "head"

  const lines = src.split("\n")
  let truncated = false
  let candidate = src
  if (lines.length > maxLines) {
    truncated = true
    candidate =
      direction === "tail"
        ? lines.slice(lines.length - maxLines).join("\n")
        : lines.slice(0, maxLines).join("\n")
  }
  if (Buffer.byteLength(candidate, "utf-8") > maxBytes) {
    truncated = true
    candidate = direction === "tail" ? sliceUtf8Tail(candidate, maxBytes) : sliceUtf8Head(candidate, maxBytes)
  }
  return { content: candidate, truncated }
}
