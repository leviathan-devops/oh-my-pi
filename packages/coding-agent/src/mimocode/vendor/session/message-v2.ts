import { MessageV2 as _MV2 } from "../host-shim/storage"
import type { MessageV2Types } from "../host-shim/schemas"
export namespace MessageV2 {
  export type TokenUsage = MessageV2Types.TokenUsage
  export type User = MessageV2Types.User
  export type Assistant = MessageV2Types.Assistant
  export type Info = MessageV2Types.Info
  export type TextPart = MessageV2Types.TextPart
  export type ReasoningPart = MessageV2Types.ReasoningPart
  export type FilePart = MessageV2Types.FilePart
  export type ToolPart = MessageV2Types.ToolPart
  export type ToolState = MessageV2Types.ToolState
  export type CheckpointPart = MessageV2Types.CheckpointPart
  export type CompactionPart = MessageV2Types.CompactionPart
  export type SubtaskPart = MessageV2Types.SubtaskPart
  export type AgentPart = MessageV2Types.AgentPart
  export type PatchPart = MessageV2Types.PatchPart
  export type RetryPart = MessageV2Types.RetryPart
  export type StepFinishPart = MessageV2Types.StepFinishPart
  export type SnapshotPart = MessageV2Types.SnapshotPart
  export type Part = MessageV2Types.Part
  export type WithParts = MessageV2Types.WithParts
  export const Event = _MV2.Event
  export const stream = _MV2.stream
  export const page = _MV2.page
  export const get = _MV2.get
  export const filterCompactedEffect = _MV2.filterCompactedEffect
}
