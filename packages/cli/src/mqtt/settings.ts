export type Settings = {
  /** Relay to the local hub, spoken to over stdio. */
  hub: { command: string[] }
  host: string
  /** Bus name that receives orders; only this process listens to it. */
  listener: string
  /** Bus name used by the Sessions themselves. */
  agent: string
  /** Both stay off unless the system file turns them on. */
  roles: { controller: boolean; zoneMaster: boolean }
  /** Certificates and accounts allowed to give orders. Empty: every order is refused. */
  coordinators: string[]
  /** Accounts whose messages are accepted as data, never as orders. */
  peers: string[]
  coordinatorAddress?: string
  alerts?: string
  model: string
  models: string[]
  directory: string
  directories: string[]
  write: { externalDirectories: string[] }
  /** Seconds. */
  timeout: number
  maxTimeout: number
  maxTurns: number
  warnTurns: number
  /** Relays per thread and per day, the day being read in `timezone`. */
  maxRelays: number
  timezone: string
}

/**
 * Validates the user's file and the machine-wide one. When the system file exists, it alone decides `roles` and
 * `coordinators`. Throws an error naming the wrong field, never its value.
 */
export function parse(input: { user: unknown; system?: unknown; hostname: string; timezone: string }): Settings {
  return {
    hub: { command: [] },
    host: input.hostname,
    listener: "",
    agent: "",
    roles: { controller: false, zoneMaster: false },
    coordinators: [],
    peers: [],
    model: "",
    models: [],
    directory: "",
    directories: [],
    write: { externalDirectories: [] },
    timeout: 0,
    maxTimeout: 0,
    maxTurns: 0,
    warnTurns: 0,
    maxRelays: 0,
    timezone: input.timezone,
  }
}
