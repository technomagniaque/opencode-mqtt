import type { OpenCodeClient } from "@opencode/client/promise"
import type { Hub } from "./hub"
import type { Settings } from "./settings"
import type { Files } from "./store"

export type Reason =
  | "busy"
  | "interrupted"
  | "session_missing"
  | "open_failed"
  | "relay_limit"
  | "relay_export"
  | "timeout"
  | "failed"
  | "thread_owned_by_other"
  | "invalid_order"

export type Relay = { from: string; to: string; at: string; archive: string }

export type Job = {
  thread: string
  direction: "in"
  owner: string
  peer: string
  session: string
  title?: string
  mode: "plan" | "auto"
  turns: number
  maxTurns: number
  state: "idle" | "running" | "waiting" | "held"
  since: string
  relays: Relay[]
}

/** An order kept for a person to look at. It never runs by itself. */
export type Pending = { id: string; thread: string; reason: Reason; session?: string }

export type Status = {
  v: 1
  roles: { agent: true; controller: boolean; zoneMaster: boolean }
  bus: { connected: boolean }
  jobs: Job[]
  pending: Pending[]
  zone: null
}

export interface Daemon {
  /**
   * Reads the state and picks up what a previous process left behind, without waiting for it to end. Call once, before
   * anything else. Rejects, touching nothing, when the state comes from a later version.
   */
  start(): Promise<void>
  /**
   * Opens the hub if needed, sends the answers still owed, then takes every waiting message and starts its work without
   * waiting for it. Resolves to whether the hub answered; an ordinary failure does not reject.
   */
  receive(): Promise<boolean>
  /** Resolves once no work is left running. */
  idle(): Promise<void>
  status(): Promise<Status>
}

export type Dependencies = {
  settings: Settings
  /** State folder. */
  state: string
  hub: () => Promise<Hub>
  client: () => Promise<OpenCodeClient>
  files: Files
  now: () => number
  /** Every wait and every deadline of the listener. */
  sleep: (milliseconds: number, signal?: AbortSignal) => Promise<void>
}

export function create(input: Dependencies): Daemon {
  return {
    start: async () => {},
    receive: async () => false,
    idle: async () => {},
    status: async () => ({
      v: 1,
      roles: { agent: true, ...input.settings.roles },
      bus: { connected: false },
      jobs: [],
      pending: [],
      zone: null,
    }),
  }
}
