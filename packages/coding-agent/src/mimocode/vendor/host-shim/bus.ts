/**
 * host-shim/bus.ts — Effect `Bus.Service` bridging upstream MiMo-Code events
 * (`MessageV2.Event.PartUpdated`, `SessionStatus.Event.Status`, `WriterCachePerf`, etc.)
 * directly to EpochSeal's persistent `EpochMemoryEventBus`.
 */
import { Context, Effect, Layer } from "effect"

export interface BusEventDef<T = Record<string, unknown>> {
  readonly type: string
  readonly _phantom?: T
}

export type BusPayload<T = Record<string, unknown>> = {
  type: string
  properties: T
}

type Listener = (evt: BusPayload<any>) => void

const listeners = new Map<string, Set<Listener>>()
const wildcardListeners = new Set<Listener>()

export function onBusEvent(eventType: string, cb: Listener): () => void {
  if (eventType === "*") {
    wildcardListeners.add(cb)
    return () => {
      wildcardListeners.delete(cb)
    }
  }
  const set = listeners.get(eventType) ?? new Set<Listener>()
  set.add(cb)
  listeners.set(eventType, set)
  return () => {
    set.delete(cb)
  }
}

export function emitBusEventSync(defOrType: BusEventDef | string, properties: Record<string, unknown>): void {
  const type = typeof defOrType === "string" ? defOrType : defOrType.type
  const payload: BusPayload = { type, properties }
  const set = listeners.get(type)
  if (set) {
    for (const cb of [...set]) {
      try {
        cb(payload)
      } catch (err) {
        console.error(`[epochseal.bus] subscriber error on ${type}:`, err)
      }
    }
  }
  for (const cb of [...wildcardListeners]) {
    try {
      cb(payload)
    } catch (err) {
      console.error(`[epochseal.bus] wildcard subscriber error on ${type}:`, err)
    }
  }
}

export namespace Bus {
  export interface Interface {
    readonly publish: <T extends Record<string, unknown>>(
      def: BusEventDef<T> | string,
      properties: T,
    ) => Effect.Effect<void>
    readonly subscribeCallback: <T = Record<string, unknown>>(
      def: BusEventDef<T> | string,
      cb: (evt: BusPayload<T>) => void,
    ) => Effect.Effect<() => void>
  }

  export class Service extends Context.Service<Service, Interface>()("@opencode/Bus") {}

  export const layer: Layer.Layer<Service> = Layer.succeed(
    Service,
    Service.of({
      publish: (def, properties) => Effect.sync(() => emitBusEventSync(def, properties)),
      subscribeCallback: (def, cb) =>
        Effect.sync(() => onBusEvent(typeof def === "string" ? def : def.type, cb as Listener)),
    }),
  )

  export const defaultLayer = layer
}
