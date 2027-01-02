import path from "node:path"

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

const USER_KEYS = new Set([
  "hub",
  "host",
  "listener",
  "agent",
  "roles",
  "coordinators",
  "peers",
  "coordinatorAddress",
  "alerts",
  "model",
  "models",
  "directory",
  "directories",
  "write",
  "timeout",
  "maxTimeout",
  "maxTurns",
  "warnTurns",
  "maxRelays",
  "timezone",
])

const SYSTEM_KEYS = new Set(["roles", "coordinators"])
const HUB_KEYS = new Set(["command"])
const ROLE_KEYS = new Set(["controller", "zoneMaster"])
const WRITE_KEYS = new Set(["externalDirectories"])

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

function rejectUnknownKeys(obj: Record<string, unknown>, allowed: Set<string>, prefix = ""): void {
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) throw new Error(`Unknown setting: ${prefix}${key}`)
  }
}

function readString(obj: Record<string, unknown>, key: string, prefix = ""): string | undefined {
  const value = obj[key]
  if (value === undefined) return undefined
  if (typeof value !== "string" || value.length === 0 || value.includes("\0")) {
    throw new Error(`Invalid setting: ${prefix}${key}`)
  }
  return value
}

function readStringArray(obj: Record<string, unknown>, key: string, prefix = ""): string[] | undefined {
  const value = obj[key]
  if (value === undefined) return undefined
  if (
    !Array.isArray(value) ||
    value.some((item) => typeof item !== "string" || item.length === 0 || item.includes("\0"))
  ) {
    throw new Error(`Invalid setting: ${prefix}${key}`)
  }
  return [...value]
}

function readBoolean(obj: Record<string, unknown>, key: string, prefix = ""): boolean | undefined {
  const value = obj[key]
  if (value === undefined) return undefined
  if (typeof value !== "boolean") throw new Error(`Invalid setting: ${prefix}${key}`)
  return value
}

function readNumber(
  obj: Record<string, unknown>,
  key: string,
  { min, integer }: { min: number; integer: boolean },
): number | undefined {
  const value = obj[key]
  if (value === undefined) return undefined
  if (typeof value !== "number" || !Number.isFinite(value) || value < min || (integer && !Number.isInteger(value))) {
    throw new Error(`Invalid setting: ${key}`)
  }
  return value
}

function isModelRef(value: string): boolean {
  const slash = value.indexOf("/")
  return slash > 0 && slash < value.length - 1 && !/\s/.test(value)
}

function isBusName(value: string): boolean {
  return !/[/@\s]/.test(value)
}

function isSafeDirectoryPath(value: string): boolean {
  return path.isAbsolute(value) && !value.split(/[\\/]/).includes("..")
}

function isValidTimezone(value: string): boolean {
  try {
    new Intl.DateTimeFormat(undefined, { timeZone: value })
    return true
  } catch {
    return false
  }
}

function parseRoles(raw: unknown, prefix: string): { controller: boolean; zoneMaster: boolean } {
  if (raw === undefined) return { controller: false, zoneMaster: false }
  if (!isRecord(raw)) throw new Error(`Invalid setting: ${prefix}roles`)
  rejectUnknownKeys(raw, ROLE_KEYS, `${prefix}roles.`)
  return {
    controller: readBoolean(raw, "controller", `${prefix}roles.`) ?? false,
    zoneMaster: readBoolean(raw, "zoneMaster", `${prefix}roles.`) ?? false,
  }
}

/**
 * Validates the user's file and the machine-wide one. When the system file exists, it alone decides `roles` and
 * `coordinators`. Throws an error naming the wrong field, never its value.
 */
export function parse(input: { user: unknown; system?: unknown; hostname: string; timezone: string }): Settings {
  if (!isRecord(input.user)) throw new Error("Invalid setting: user")
  rejectUnknownKeys(input.user, USER_KEYS)

  let hubCommand = ["mqtt-agent-bus", "serve"]
  if (input.user.hub !== undefined) {
    if (!isRecord(input.user.hub)) throw new Error("Invalid setting: hub")
    rejectUnknownKeys(input.user.hub, HUB_KEYS, "hub.")
    const cmd = readStringArray(input.user.hub, "command", "hub.")
    if (cmd === undefined || cmd.length === 0) throw new Error("Invalid setting: hub.command")
    hubCommand = cmd
  }

  const host = readString(input.user, "host") ?? input.hostname
  if (!host || host.includes("\0")) throw new Error("Invalid setting: host")

  const listener = readString(input.user, "listener") ?? "opencode-wake"
  const agent = readString(input.user, "agent") ?? "opencode"
  if (!isBusName(listener)) throw new Error("Invalid setting: listener")
  if (!isBusName(agent)) throw new Error("Invalid setting: agent")
  if (listener === agent) throw new Error("Invalid setting: listener must differ from agent")

  // Validate user roles and coordinators even when system overrides them.
  parseRoles(input.user.roles, "")
  const userCoordinators = readStringArray(input.user, "coordinators") ?? []

  let roles = { controller: false, zoneMaster: false }
  let coordinators = userCoordinators
  if (input.system !== undefined) {
    if (!isRecord(input.system)) throw new Error("Invalid setting: system")
    rejectUnknownKeys(input.system, SYSTEM_KEYS, "system.")
    roles = parseRoles(input.system.roles, "system.")
    coordinators = readStringArray(input.system, "coordinators", "system.") ?? []
  }

  const peers = readStringArray(input.user, "peers") ?? []
  const coordinatorAddress = readString(input.user, "coordinatorAddress")
  const alerts = readString(input.user, "alerts")

  const model = readString(input.user, "model")
  if (model === undefined || !isModelRef(model)) throw new Error("Invalid setting: model")

  const models = readStringArray(input.user, "models") ?? [model]
  if (models.length === 0 || models.some((item) => !isModelRef(item)) || !models.includes(model)) {
    throw new Error("Invalid setting: models")
  }

  const directory = readString(input.user, "directory")
  if (directory === undefined || !isSafeDirectoryPath(directory)) throw new Error("Invalid setting: directory")

  const directories = readStringArray(input.user, "directories") ?? [directory]
  if (
    directories.length === 0 ||
    directories.some((item) => !isSafeDirectoryPath(item)) ||
    !directories.includes(directory)
  ) {
    throw new Error("Invalid setting: directories")
  }

  let externalDirectories: string[] = []
  if (input.user.write !== undefined) {
    if (!isRecord(input.user.write)) throw new Error("Invalid setting: write")
    rejectUnknownKeys(input.user.write, WRITE_KEYS, "write.")
    externalDirectories = readStringArray(input.user.write, "externalDirectories", "write.") ?? []
    if (externalDirectories.some((item) => !isSafeDirectoryPath(item))) {
      throw new Error("Invalid setting: write.externalDirectories")
    }
  }

  const maxTimeout = readNumber(input.user, "maxTimeout", { min: 1, integer: false }) ?? 900
  const timeout = readNumber(input.user, "timeout", { min: 1, integer: false }) ?? 300
  if (timeout > maxTimeout) throw new Error("Invalid setting: timeout")

  const maxTurns = readNumber(input.user, "maxTurns", { min: 1, integer: true }) ?? 12
  const warnTurns = readNumber(input.user, "warnTurns", { min: 1, integer: true }) ?? 5
  if (warnTurns > maxTurns) throw new Error("Invalid setting: warnTurns")

  const maxRelays = readNumber(input.user, "maxRelays", { min: 0, integer: true }) ?? 2

  const timezone = readString(input.user, "timezone") ?? input.timezone
  if (!isValidTimezone(timezone)) throw new Error("Invalid setting: timezone")

  return {
    hub: { command: hubCommand },
    host,
    listener,
    agent,
    roles,
    coordinators,
    peers,
    ...(coordinatorAddress !== undefined ? { coordinatorAddress } : {}),
    ...(alerts !== undefined ? { alerts } : {}),
    model,
    models,
    directory,
    directories,
    write: { externalDirectories },
    timeout,
    maxTimeout,
    maxTurns,
    warnTurns,
    maxRelays,
    timezone,
  }
}

/** What an interface may show. A chosen list: the hub's command can carry a secret, and so could a later setting. */
export function visible(settings: Settings) {
  return {
    directory: settings.directory,
    directories: settings.directories,
    write: { externalDirectories: settings.write.externalDirectories },
    model: settings.model,
    models: settings.models,
    coordinators: settings.coordinators,
    peers: settings.peers,
  }
}
