import path from "node:path"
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
    expire_a?: string | null
    expires_at?: string | null
    expire?: string | null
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

const SAFE_ID = /^[A-Za-z0-9_-][A-Za-z0-9._-]*$/
const SAFE_SESSION_ID = /^[A-Za-z0-9][A-Za-z0-9_-]*$/

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

export function isSafeId(value: string): boolean {
  return value.length <= 200 && value !== "__proto__" && SAFE_ID.test(value) && !value.includes("..")
}

function isExpiredOrdre(ordre: Record<string, unknown>, now: number): boolean {
  for (const key of ["expire_a", "expires_at", "expire"] as const) {
    const raw = ordre[key]
    if (raw === undefined || raw === null) continue
    if (typeof raw !== "string") return true
    const parsed = Date.parse(raw)
    if (!Number.isFinite(parsed) || parsed <= now) return true
  }
  return false
}

function parseAddress(address: string): { name: string; host: string; resource?: string } | undefined {
  const at = address.indexOf("@")
  if (at <= 0) return undefined
  const name = address.slice(0, at)
  const rest = address.slice(at + 1)
  const slash = rest.indexOf("/")
  if (slash === -1) return { name, host: rest }
  return { name, host: rest.slice(0, slash), resource: rest.slice(slash + 1) }
}

export function isWithinDirectory(candidate: string, root: string): boolean {
  const normalizedRoot = root === "/" ? "/" : root.replace(/\/+$/, "")
  const normalizedCandidate = candidate === "/" ? "/" : candidate.replace(/\/+$/, "")
  if (normalizedCandidate === normalizedRoot) return true
  const prefix = normalizedRoot === "/" ? "/" : `${normalizedRoot}/`
  return normalizedCandidate.startsWith(prefix)
}

function isAllowedDirectory(cwd: string, settings: Settings): boolean {
  if (!path.posix.isAbsolute(cwd) || cwd.includes("\0")) return false
  if (cwd.split("/").includes("..")) return false
  const normalized = path.posix.normalize(cwd)
  return settings.directories.some((root) => isWithinDirectory(normalized, path.posix.normalize(root)))
}

function evaluateOrderData(data: unknown, owner: string, settings: Settings): Decision {
  if (data === undefined || data === null) {
    return {
      type: "order",
      owner,
      mode: "plan",
      model: settings.model,
      directory: settings.directory,
      timeout: settings.timeout,
      conversation: { type: "thread" },
    }
  }
  if (!isRecord(data)) return { type: "reject", reason: "invalid data" }

  if (data.ping !== undefined) {
    if (typeof data.ping !== "boolean") return { type: "reject", reason: "invalid ping" }
    if (data.ping) return { type: "ping" }
  }

  let mode: Mode = "plan"
  if (data.mode !== undefined) {
    if (data.mode !== "plan" && data.mode !== "auto") return { type: "reject", reason: "invalid mode" }
    mode = data.mode
  }

  let title: string | undefined
  if (data.titre !== undefined) {
    if (typeof data.titre !== "string") return { type: "reject", reason: "invalid titre" }
    title = data.titre
  }

  let model = settings.model
  if (data.model !== undefined) {
    if (typeof data.model !== "string" || !settings.models.includes(data.model)) {
      return { type: "reject", reason: "invalid model" }
    }
    model = data.model
  }

  let directory = settings.directory
  if (data.cwd !== undefined) {
    if (typeof data.cwd !== "string" || !isAllowedDirectory(data.cwd, settings)) {
      return { type: "reject", reason: "invalid cwd" }
    }
    directory = path.posix.normalize(data.cwd)
  }

  let timeout = settings.timeout
  if (data.timeout_s !== undefined) {
    if (
      typeof data.timeout_s !== "number" ||
      !Number.isFinite(data.timeout_s) ||
      data.timeout_s <= 0 ||
      data.timeout_s > settings.maxTimeout
    ) {
      return { type: "reject", reason: "invalid timeout_s" }
    }
    timeout = data.timeout_s
  }

  let conversation: { type: "thread" } | { type: "new" } | { type: "session"; sessionID: string } = { type: "thread" }
  if (data.conversation !== undefined) {
    if (data.conversation === "nouvelle") {
      conversation = { type: "new" }
    } else if (typeof data.conversation === "string" && SAFE_SESSION_ID.test(data.conversation)) {
      conversation = { type: "session", sessionID: data.conversation }
    } else {
      return { type: "reject", reason: "invalid conversation" }
    }
  }

  return {
    type: "order",
    owner,
    mode,
    ...(title !== undefined ? { title } : {}),
    model,
    directory,
    timeout,
    conversation,
  }
}

/** Says what a message may do. Pure: reads neither the disk nor the network. */
export function evaluate(message: unknown, settings: Settings, now = Date.now()): Decision {
  if (!isRecord(message)) return { type: "ignore", reason: "malformed message" }
  if (typeof message.id !== "string" || !isSafeId(message.id)) return { type: "ignore", reason: "invalid id" }
  if (typeof message.from !== "string" || typeof message.to !== "string" || typeof message.text !== "string") {
    return { type: "ignore", reason: "missing required fields" }
  }

  const sender = parseAddress(message.from)
  if (
    sender &&
    sender.host === settings.host &&
    (sender.name === settings.listener || sender.name === settings.agent)
  ) {
    return { type: "ignore", reason: "own message" }
  }

  if (message.ordre !== undefined) {
    if (!isRecord(message.ordre)) return { type: "ignore", reason: "invalid ordre" }
    const { signe, valide, coordinateur, signe_par } = message.ordre
    // A broken, expired, or unverified signature block is never downgraded to peer data.
    if (signe !== true || valide !== true) return { type: "ignore", reason: "invalid ordre" }
    if (typeof coordinateur !== "boolean") return { type: "ignore", reason: "invalid ordre" }
    if (typeof signe_par !== "string" || signe_par.length === 0) return { type: "ignore", reason: "missing signer" }
    if (isExpiredOrdre(message.ordre, now)) return { type: "ignore", reason: "expired ordre" }

    if (coordinateur === true) {
      if (settings.coordinators.length === 0) return { type: "ignore", reason: "no coordinators configured" }
      if (message.verified !== true) return { type: "ignore", reason: "unverified sender" }
      if (typeof message.sender_account !== "string" || message.sender_account.length === 0) {
        return { type: "ignore", reason: "missing sender account" }
      }
      if (!settings.coordinators.includes(signe_par) || !settings.coordinators.includes(message.sender_account)) {
        return { type: "ignore", reason: "unauthorized coordinator" }
      }
      // Orders sent from a wake helper or carrying a threshold notice are treated strictly as data.
      if (sender?.resource?.startsWith("rv-")) return { type: "data" }
      if (isRecord(message.data) && message.data.kind === "palier") return { type: "data" }
      return evaluateOrderData(message.data, signe_par, settings)
    }
  }

  if (
    message.verified === true &&
    typeof message.sender_account === "string" &&
    settings.peers.includes(message.sender_account)
  ) {
    return { type: "data" }
  }

  return { type: "ignore", reason: "unauthorized sender" }
}
