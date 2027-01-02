import path from "node:path"
import { ClientError, type OpenCodeClient } from "@opencode/client/promise"
import type { Hub } from "./hub"
import { isWithinDirectory } from "./message"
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
  bus: { connected: boolean; outbox?: number; delayed?: number }
  jobs: Job[]
  pending: Pending[]
  zone: null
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
  onNotice?: (message: string) => void
}

export type OutgoingMessage = {
  outboxId?: string
  to: string
  text: string
  thread?: string
  data?: Record<string, unknown>
  attempts?: number
  nextAttemptAt?: number
  lastError?: string
}

export type JobSnapshot = {
  hadJob: boolean
  previous?: Job
}

export type OrderPhase = "reçu" | "ouverture" | "envoyé" | "fini" | "répondu"

export type StoredOrder = {
  id: string
  seq?: number
  kind: "order" | "data"
  phase: OrderPhase
  from: string
  thread: string
  owner?: string
  mode: "plan" | "auto"
  title?: string
  model: string
  directory: string
  timeout: number
  conversation: { type: "thread" } | { type: "new" } | { type: "session"; sessionID: string }
  messageID: string
  candidateSessionID: string
  sessionID?: string
  isNew?: boolean
  continued?: boolean
  relayFrom?: string
  archive?: string
  noteFile?: string
  promptText?: string
  sentAt?: number
  rawText?: string
  snapshot?: JobSnapshot
  firstFailureAt?: number
  failureCount?: number
  nextRetryAt?: number
}

export type StaleWriteSession = {
  sessionID: string
  folders: string[]
}

export type HeldPeer = {
  id: string
  thread: string
  from: string
  noteFile: string
  text: string
  reason: string
}

export type StoreState = {
  v: 1
  jobs: Job[]
  pending: Pending[]
  orders: Record<string, StoredOrder>
  seen: string[]
  outbox: OutgoingMessage[]
  staleWriteSessions?: StaleWriteSession[]
  heldPeers?: HeldPeer[]
  nextSeq?: number
}

const BUSY_WAIT_MS = 30_000
const BUSY_POLL_MS = 2_000

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

export function emptyStore(): StoreState {
  return {
    v: 1,
    jobs: [],
    pending: [],
    orders: {},
    seen: [],
    outbox: [],
    staleWriteSessions: [],
    heldPeers: [],
    nextSeq: 1,
  }
}

const ORDER_PHASES = new Set<string>(["reçu", "ouverture", "envoyé", "fini", "répondu"])
const JOB_STATES = new Set<string>(["idle", "running", "waiting", "held"])

function isValidJob(value: unknown): value is Job {
  if (!isRecord(value)) return false
  return (
    typeof value.thread === "string" &&
    typeof value.owner === "string" &&
    typeof value.peer === "string" &&
    typeof value.session === "string" &&
    (value.mode === "plan" || value.mode === "auto") &&
    typeof value.turns === "number" &&
    Number.isFinite(value.turns) &&
    typeof value.maxTurns === "number" &&
    Number.isFinite(value.maxTurns) &&
    typeof value.state === "string" &&
    JOB_STATES.has(value.state) &&
    typeof value.since === "string" &&
    Array.isArray(value.relays) &&
    value.relays.every(
      (r) =>
        isRecord(r) &&
        typeof r.from === "string" &&
        typeof r.to === "string" &&
        typeof r.at === "string" &&
        typeof r.archive === "string",
    )
  )
}

function isValidPending(value: unknown): value is Pending {
  return (
    isRecord(value) &&
    typeof value.id === "string" &&
    typeof value.thread === "string" &&
    typeof value.reason === "string"
  )
}

function isValidStoredOrder(value: unknown): value is StoredOrder {
  return (
    isRecord(value) &&
    typeof value.id === "string" &&
    typeof value.thread === "string" &&
    (value.kind === "order" || value.kind === "data") &&
    (value.mode === "plan" || value.mode === "auto") &&
    typeof value.phase === "string" &&
    ORDER_PHASES.has(value.phase)
  )
}

function isValidOutboxItem(value: unknown): value is OutgoingMessage {
  return isRecord(value) && typeof value.to === "string" && typeof value.text === "string"
}

function isValidStaleWriteSession(value: unknown): value is StaleWriteSession {
  return (
    isRecord(value) &&
    typeof value.sessionID === "string" &&
    Array.isArray(value.folders) &&
    value.folders.every((f) => typeof f === "string")
  )
}

function isValidHeldPeer(value: unknown): value is HeldPeer {
  return (
    isRecord(value) &&
    typeof value.id === "string" &&
    typeof value.thread === "string" &&
    typeof value.from === "string" &&
    typeof value.noteFile === "string" &&
    typeof value.text === "string" &&
    typeof value.reason === "string"
  )
}

export function isValidStore(value: unknown): value is StoreState {
  if (!isRecord(value)) return false
  if (value.v !== 1) return false
  if (!Array.isArray(value.jobs) || !value.jobs.every(isValidJob)) return false
  if (!Array.isArray(value.pending) || !value.pending.every(isValidPending)) return false
  if (!Array.isArray(value.seen) || !value.seen.every((item) => typeof item === "string")) return false
  if (!isRecord(value.orders) || !Object.values(value.orders).every(isValidStoredOrder)) return false
  if (value.outbox !== undefined && (!Array.isArray(value.outbox) || !value.outbox.every(isValidOutboxItem))) {
    return false
  }
  if (
    value.staleWriteSessions !== undefined &&
    (!Array.isArray(value.staleWriteSessions) || !value.staleWriteSessions.every(isValidStaleWriteSession))
  ) {
    return false
  }
  if (value.heldPeers !== undefined && (!Array.isArray(value.heldPeers) || !value.heldPeers.every(isValidHeldPeer))) {
    return false
  }
  return true
}

export function normalizeStore(value: StoreState): StoreState {
  const maxSeq = Object.values(value.orders).reduce((max, item) => Math.max(max, item.seq ?? 0), 0)
  return {
    v: 1,
    jobs: value.jobs,
    pending: value.pending,
    orders: value.orders,
    seen: value.seen,
    outbox: (value.outbox ?? []).map((item, index) => ({
      ...item,
      outboxId: item.outboxId ?? `out_${index}_${item.to}`,
    })),
    staleWriteSessions: value.staleWriteSessions ?? [],
    heldPeers: value.heldPeers ?? [],
    nextSeq: Math.max(value.nextSeq ?? 1, maxSeq + 1),
  }
}

export function restoreJobFromSnapshot(
  jobs: Job[],
  thread: string,
  snapshot?: JobSnapshot,
  state: Job["state"] = "idle",
): Job[] {
  if (!snapshot) return jobs.map((job) => (job.thread === thread ? { ...job, state } : job))
  if (!snapshot.hadJob) return jobs.filter((job) => job.thread !== thread)
  if (!snapshot.previous) return jobs
  return jobs.some((job) => job.thread === thread)
    ? jobs.map((job) => (job.thread === thread ? { ...snapshot.previous!, state } : job))
    : [...jobs, { ...snapshot.previous, state }]
}

export function sanitizeArchiveFolders(job: Job | undefined, extra?: string): string[] {
  const folders: string[] = []
  const lastRelay = job?.relays.at(-1)
  if (lastRelay) folders.push(path.posix.dirname(lastRelay.archive))
  if (extra) folders.push(extra)
  return [...new Set(folders)]
}

export function errorTag(error: unknown): string | undefined {
  return typeof error === "object" && error !== null && "_tag" in error && typeof error._tag === "string"
    ? error._tag
    : undefined
}

export function errorText(error: unknown): string {
  if (error instanceof Error) return error.message
  if (typeof error === "object" && error !== null && "message" in error && typeof error.message === "string") {
    return error.message
  }
  return "unexpected error"
}

export function isTransportError(error: unknown): boolean {
  if (error instanceof ClientError) return error.reason === "Transport"
  if (typeof error === "object" && error !== null && "code" in error && typeof error.code === "string") {
    return (
      error.code === "ECONNREFUSED" ||
      error.code === "ECONNRESET" ||
      error.code === "EPIPE" ||
      error.code === "ETIMEDOUT"
    )
  }
  return false
}

export function isPermanentError(error: unknown): boolean {
  const tag = errorTag(error)
  if (tag === "InvalidRequestError" || tag === "ServiceDisabledError") return true
  if (error instanceof ClientError && error.reason !== "Transport") return true
  return false
}

export type StoreHandle = {
  current: () => StoreState
  set: (next: StoreState) => void
  serialize: <T>(work: () => Promise<T>) => Promise<T>
  reloadIfDirty: () => Promise<void>
  mutate: (fn: (current: StoreState) => StoreState) => Promise<StoreState>
  setJobState: (thread: string, state: Job["state"]) => Promise<void>
}

export function createStoreHandle(files: Files, tablePath: string): StoreHandle {
  let store: StoreState = emptyStore()
  let dirty = false
  let storeChain = Promise.resolve()

  const serialize = async <T>(work: () => Promise<T>): Promise<T> => {
    const previous = storeChain
    const gate = Promise.withResolvers<void>()
    storeChain = gate.promise
    await previous
    try {
      return await work()
    } finally {
      gate.resolve()
    }
  }

  const reloadIfDirty = async () => {
    if (!dirty) return
    const raw = await files.read(tablePath)
    if (raw === undefined) {
      store = emptyStore()
      dirty = false
      return
    }
    let parsed: unknown
    try {
      parsed = JSON.parse(raw)
    } catch {
      throw new Error("State table is damaged")
    }
    if (isRecord(parsed) && typeof parsed.v === "number" && parsed.v > 1) {
      throw new Error(`State table version ${parsed.v} is newer than supported version 1`)
    }
    if (!isValidStore(parsed)) throw new Error("State table is damaged")
    store = normalizeStore(parsed)
    dirty = false
  }

  const mutate = (fn: (current: StoreState) => StoreState): Promise<StoreState> =>
    serialize(async () => {
      await reloadIfDirty()
      const next = fn(store)
      try {
        await files.write(tablePath, JSON.stringify(next))
      } catch (error) {
        // Disk may or may not have received the write; reload before the next mutation.
        dirty = true
        throw error
      }
      store = next
      return next
    })

  const setJobState = async (thread: string, state: Job["state"]) => {
    if (!store.jobs.some((job) => job.thread === thread && job.state !== state)) return
    await mutate((current) => ({
      ...current,
      jobs: current.jobs.map((job) => (job.thread === thread ? { ...job, state } : job)),
    })).catch(() => {})
  }

  return {
    current: () => store,
    set: (next) => {
      store = next
      dirty = false
    },
    serialize,
    reloadIfDirty,
    mutate,
    setJobState,
  }
}

export async function resolveOrderDirectory(
  files: Files,
  settings: Settings,
  directory: string,
): Promise<string | undefined> {
  const resolved = await files.resolve(directory)
  if (!resolved) return undefined
  for (const root of settings.directories) {
    const resolvedRoot = await files.resolve(root)
    if (resolvedRoot && isWithinDirectory(resolved, resolvedRoot)) return resolved
  }
  return undefined
}

export async function waitWhileBusy(input: {
  client: OpenCodeClient
  sessionID: string
  thread?: string
  now: () => number
  sleep: (milliseconds: number, signal?: AbortSignal) => Promise<void>
  store: StoreHandle
}): Promise<boolean> {
  const deadline = input.now() + BUSY_WAIT_MS
  let markedWaiting = false
  while (true) {
    const active = await input.client.session.active()
    if (!Object.hasOwn(active, input.sessionID)) return true
    if (!markedWaiting && input.thread) {
      markedWaiting = true
      await input.store.setJobState(input.thread, "waiting")
    }
    const remaining = deadline - input.now()
    if (remaining <= 0) return false
    await input.sleep(Math.min(BUSY_POLL_MS, remaining))
  }
}
