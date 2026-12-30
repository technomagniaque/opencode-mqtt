import type { Settings } from "./settings"

/** A message as the hub delivers it. Every field comes from the network. */
export type Message = {
  id: string
  from: string
  to: string
  text: string
  thread?: string | null
  reply_to?: string | null
  data?: unknown
  sent_at?: string
  verified?: boolean
  sender_account?: string | null
  /** The hub's own verdict on the signature. */
  ordre?: {
    signe?: boolean
    valide?: boolean
    signe_par?: string | null
    coordinateur?: boolean
    raison?: string
  }
}

export type Mode = "plan" | "auto"

export type Decision =
  | { type: "ignore"; reason: string }
  /** A genuine order that cannot run as written; its sender is told why. */
  | { type: "reject"; reason: string }
  | { type: "ping" }
  | {
      type: "order"
      owner: string
      mode: Mode
      title?: string
      model: string
      directory: string
      /** Seconds, already within bounds. */
      timeout: number
      conversation: { type: "thread" } | { type: "new" } | { type: "session"; sessionID: string }
    }
  /** Authenticated data from a peer. */
  | { type: "data" }

/** Says what a message may do. Pure: reads neither the disk nor the network. */
export function evaluate(message: unknown, settings: Settings): Decision {
  void message
  void settings
  return { type: "ignore", reason: "not implemented" }
}
