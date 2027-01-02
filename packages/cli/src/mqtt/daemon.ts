import path from "node:path"
import type { OpenCodeClient } from "@opencode/client/promise"
import { Session } from "@opencode/schema/session"
import { SessionMessage } from "@opencode/schema/session-message"
import { HubClosed, type Hub } from "./hub"
import { evaluate, isSafeId, type Message } from "./message"
import { holdOrder, type OrderContext, processOrder } from "./orders"
import { buildReplyData, createOutboxHandle, nextOutboxId, replyTarget } from "./outbox"
import { type PeerContext, processPeerData, reportPeerFailure, wrapPeerData } from "./peers"
import { readOnly } from "./permissions"
import { release, type ReleaseAnswer } from "./release"
import {
  createStoreHandle,
  type Dependencies,
  emptyStore,
  errorText,
  isPermanentError,
  isRecord,
  isTransportError,
  isValidStore,
  type Job,
  normalizeStore,
  type Reason,
  sanitizeArchiveFolders,
  type Status,
  type StoredOrder,
} from "./state"
import { isSessionNotFound } from "./turn"

export type { Dependencies, Job, Pending, Reason, Relay, Status } from "./state"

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
  /** Removes the owner of a thread. Only a person's command asks for it: no message does. */
  release(thread: string): Promise<ReleaseAnswer>
  /** Stops local hub/watchers cleanly without interrupting turns already running on the server. */
  close(): Promise<void>
}

const MAX_CONCURRENT_THREADS = 2
const MAX_TRANSIENT_MS = 15 * 60_000
const MAX_TRANSIENT_BACKOFF_MS = 30_000

export function create(input: Dependencies): Daemon {
  const tablePath = path.posix.join(input.state, "jobs.json")
  const store = createStoreHandle(input.files, tablePath)
  let hub: Hub | undefined
  let hubConnected = false
  let client: OpenCodeClient | undefined

  const queues = new Map<string, string[]>()
  const runningThreads = new Set<string>()
  const runningSessions = new Set<string>()
  const deferredIds = new Set<string>()
  const noticedMcpDirs = new Set<string>()
  const shutdown = new AbortController()
  let closed = false
  let idleWaiters: Array<() => void> = []

  const closeHub = async () => {
    const current = hub
    hub = undefined
    hubConnected = false
    if (current) await current.close().catch(() => {})
  }

  const ensureHub = async (): Promise<Hub | undefined> => {
    if (hub && hubConnected) return hub
    await closeHub()
    try {
      hub = await input.hub()
      hubConnected = true
      return hub
    } catch {
      hub = undefined
      hubConnected = false
      return undefined
    }
  }

  const getClient = async (): Promise<OpenCodeClient> => {
    if (client) return client
    client = await input.client()
    return client
  }

  const resetClient = () => {
    client = undefined
  }

  const outbox = createOutboxHandle({
    store,
    now: input.now,
    ensureHub,
    closeHub,
    onNotice: input.onNotice,
  })

  const peerCtx: PeerContext = {
    settings: input.settings,
    state: input.state,
    files: input.files,
    store,
    outbox,
    now: input.now,
    sleep: input.sleep,
    getClient,
    resetClient,
    signal: shutdown.signal,
  }

  const orderCtx: OrderContext = {
    ...peerCtx,
    noticedMcpDirs,
    onNotice: input.onNotice,
  }

  const enqueueStoredOrders = () => {
    const ordered = Object.values(store.current().orders).toSorted((a, b) => (a.seq ?? 0) - (b.seq ?? 0))
    for (const order of ordered) {
      const list = queues.get(order.thread) ?? []
      if (!list.includes(order.id)) list.push(order.id)
      queues.set(order.thread, list)
    }
  }

  const removeFromQueue = (thread: string, id: string) => {
    const list = queues.get(thread)
    if (!list) return
    const next = list.filter((entry) => entry !== id)
    if (next.length === 0) queues.delete(thread)
    else queues.set(thread, next)
  }

  const notifyIdleIfDone = () => {
    if (runningThreads.size > 0) return
    const waiters = idleWaiters
    idleWaiters = []
    for (const resolve of waiters) resolve()
  }

  const isSessionBusyWithOrder = (sessionID: string): boolean => {
    const current = store.current()
    for (const order of Object.values(current.orders)) {
      if (order.sessionID === sessionID) return true
      if (runningThreads.has(order.thread)) {
        const job = current.jobs.find((entry) => entry.thread === order.thread)
        if (job?.session === sessionID) return true
      }
    }
    for (const job of current.jobs) {
      if (job.session === sessionID && (job.state === "running" || runningThreads.has(job.thread))) return true
    }
    return false
  }

  const restoreStaleWriteSessions = async () => {
    const stale = store.current().staleWriteSessions ?? []
    const candidates = stale.filter((item) => !isSessionBusyWithOrder(item.sessionID))
    if (candidates.length === 0) return
    let activeClient: OpenCodeClient
    try {
      activeClient = await getClient()
    } catch {
      resetClient()
      return
    }
    const cleared: string[] = []
    for (const item of candidates) {
      // Re-check right before updating in case an auto order started on this Session while connecting.
      if (isSessionBusyWithOrder(item.sessionID)) continue
      try {
        await activeClient.session.update({
          sessionID: item.sessionID,
          permissions: readOnly({ folders: item.folders, controller: input.settings.roles.controller }),
        })
        cleared.push(item.sessionID)
      } catch (error) {
        if (isSessionNotFound(error)) {
          cleared.push(item.sessionID)
        } else if (isTransportError(error)) {
          // The server died: only a new client can start it again, so do not keep this one for the next pass.
          resetClient()
          break
        }
      }
    }
    if (cleared.length === 0) return
    await store
      .mutate((current) => ({
        ...current,
        staleWriteSessions: (current.staleWriteSessions ?? []).filter((entry) => !cleared.includes(entry.sessionID)),
      }))
      .catch(() => {})
  }

  const flushHeldPeers = async () => {
    const held = store.current().heldPeers ?? []
    if (held.length === 0) return
    const flushedIds: string[] = []
    for (const item of held) {
      try {
        await input.files.write(item.noteFile, wrapPeerData(item.text))
        flushedIds.push(item.id)
      } catch {
        // Keep in heldPeers until the filesystem permits writing the note.
      }
    }
    if (flushedIds.length === 0) return
    await store
      .mutate((current) => ({
        ...current,
        heldPeers: (current.heldPeers ?? []).filter((entry) => !flushedIds.includes(entry.id)),
      }))
      .catch(() => {})
  }

  const handleTransientFailure = async (order: StoredOrder, error: unknown) => {
    const now = input.now()
    const firstFailureAt = order.firstFailureAt ?? now
    const failureCount = (order.failureCount ?? 0) + 1
    const exhausted = now - firstFailureAt >= MAX_TRANSIENT_MS

    if (order.kind === "data") {
      if (isPermanentError(error) || exhausted) {
        try {
          await reportPeerFailure(peerCtx, order, "failed", order.noteFile)
        } catch {
          deferredIds.add(order.id)
        }
        return
      }
      const nextRetryAt = now + Math.min(MAX_TRANSIENT_BACKOFF_MS, 2_000 * 2 ** Math.min(failureCount - 1, 3))
      await store
        .mutate((current) => {
          if (!Object.hasOwn(current.orders, order.id)) return current
          return {
            ...current,
            orders: {
              ...current.orders,
              [order.id]: { ...current.orders[order.id]!, firstFailureAt, failureCount, nextRetryAt },
            },
          }
        })
        .catch(() => {})
      deferredIds.add(order.id)
      return
    }

    const reason: Reason =
      order.phase === "envoyé" ? "interrupted" : order.phase === "reçu" || order.isNew ? "open_failed" : "failed"
    if (isPermanentError(error) || exhausted) {
      const job = store.current().jobs.find((entry) => entry.thread === order.thread)
      const staleWriteSession =
        // Write access is given while opening, before the prompt is sent.
        order.phase !== "reçu" && order.mode === "auto" && order.sessionID
          ? {
              sessionID: order.sessionID,
              folders: sanitizeArchiveFolders(job, order.archive ? path.posix.dirname(order.archive) : undefined),
            }
          : undefined
      try {
        await holdOrder(orderCtx, order, reason, { restoreSnapshot: true, staleWriteSession })
      } catch {
        deferredIds.add(order.id)
      }
      return
    }
    const nextRetryAt = now + Math.min(MAX_TRANSIENT_BACKOFF_MS, 2_000 * 2 ** Math.min(failureCount - 1, 3))
    await store
      .mutate((current) => {
        if (!Object.hasOwn(current.orders, order.id)) return current
        return {
          ...current,
          jobs: current.jobs.map((job) => (job.thread === order.thread ? { ...job, state: "waiting" } : job)),
          orders: {
            ...current.orders,
            [order.id]: { ...current.orders[order.id]!, firstFailureAt, failureCount, nextRetryAt },
          },
        }
      })
      .catch(() => {})
    deferredIds.add(order.id)
  }

  const processItem = async (id: string) => {
    try {
      await store.serialize(store.reloadIfDirty)
      const current = store.current()
      if (!Object.hasOwn(current.orders, id)) return
      const order = current.orders[id]!
      if (order.kind === "data") {
        await processPeerData(peerCtx, order)
        return
      }
      await processOrder(orderCtx, order)
    } catch (error) {
      resetClient()
      const current = store.current()
      const order = Object.hasOwn(current.orders, id) ? current.orders[id] : undefined
      if (order) {
        await handleTransientFailure(order, error)
      } else {
        deferredIds.add(id)
      }
    }
  }

  const isRunnableOrder = (id: string, now: number): boolean => {
    if (deferredIds.has(id)) return false
    const orders = store.current().orders
    if (!Object.hasOwn(orders, id)) return true
    return (orders[id]!.nextRetryAt ?? 0) <= now
  }

  const resolveTargetSession = (id: string): string | undefined => {
    const current = store.current()
    const order = Object.hasOwn(current.orders, id) ? current.orders[id] : undefined
    if (!order) return undefined
    if (order.sessionID) return order.sessionID
    if (order.conversation.type === "session") return order.conversation.sessionID
    if (order.conversation.type === "thread") {
      return current.jobs.find((job) => job.thread === order.thread)?.session
    }
    return undefined
  }

  const schedule = () => {
    if (closed) {
      notifyIdleIfDone()
      return
    }
    const now = input.now()
    for (const [thread, list] of queues) {
      if (runningThreads.size >= MAX_CONCURRENT_THREADS) break
      if (runningThreads.has(thread) || list.length === 0) continue
      const nextId = list[0]!
      if (!isRunnableOrder(nextId, now)) continue
      const targetSession = resolveTargetSession(nextId)
      if (targetSession && runningSessions.has(targetSession)) continue
      runningThreads.add(thread)
      if (targetSession) runningSessions.add(targetSession)
      void processItem(nextId).finally(() => {
        runningThreads.delete(thread)
        if (targetSession) runningSessions.delete(targetSession)
        // Keep the head entry in place after a transient failure so later orders on the thread cannot overtake it.
        if (!Object.hasOwn(store.current().orders, nextId)) removeFromQueue(thread, nextId)
        schedule()
        notifyIdleIfDone()
      })
    }
    notifyIdleIfDone()
  }

  const recordIncoming = async (message: Message): Promise<boolean> => {
    if (typeof message?.id !== "string" || !isSafeId(message.id)) return false
    const snapshot = store.current()
    if (
      snapshot.seen.includes(message.id) ||
      Object.hasOwn(snapshot.orders, message.id) ||
      snapshot.pending.some((item) => item.id === message.id)
    ) {
      return false
    }
    const decision = evaluate(message, input.settings, input.now())
    const thread = typeof message.thread === "string" && message.thread.length > 0 ? message.thread : message.id
    let newOrder: StoredOrder | undefined

    await store.mutate((current) => {
      if (
        current.seen.includes(message.id) ||
        Object.hasOwn(current.orders, message.id) ||
        current.pending.some((item) => item.id === message.id)
      ) {
        return current
      }
      const seen = [...current.seen, message.id]
      const nextOutbox = [...current.outbox]
      const seq = current.nextSeq ?? 1

      if (decision.type === "ignore") {
        return { ...current, seen }
      }
      if (decision.type === "ping") {
        const target = replyTarget(message.from, input.settings)
        if (target) {
          nextOutbox.push({
            outboxId: nextOutboxId(input.now()),
            to: target,
            thread,
            text: "pong",
            data: buildReplyData({
              settings: input.settings,
              orderId: message.id,
              ok: true,
              conversationId: null,
              continued: false,
              tours: 0,
              mode: "plan",
              model: input.settings.model,
              held: false,
              pendingIds: current.pending.filter((item) => item.thread === thread).map((item) => item.id),
            }),
          })
        }
        return { ...current, seen, outbox: nextOutbox }
      }
      if (decision.type === "reject") {
        const target = replyTarget(message.from, input.settings)
        if (target) {
          nextOutbox.push({
            outboxId: nextOutboxId(input.now()),
            to: target,
            thread,
            text: `Order rejected: ${decision.reason}`,
            data: buildReplyData({
              settings: input.settings,
              orderId: message.id,
              ok: false,
              conversationId: null,
              continued: false,
              tours: 0,
              mode: "plan",
              model: input.settings.model,
              held: false,
              reason: "invalid_order",
              pendingIds: current.pending.filter((item) => item.thread === thread).map((item) => item.id),
            }),
          })
        }
        return { ...current, seen, outbox: nextOutbox }
      }

      if (decision.type === "data") {
        newOrder = {
          id: message.id,
          seq,
          kind: "data",
          phase: "reçu",
          from: message.from,
          thread,
          mode: "plan",
          model: input.settings.model,
          directory: input.settings.directory,
          timeout: input.settings.timeout,
          conversation: { type: "thread" },
          messageID: SessionMessage.ID.create(),
          candidateSessionID: Session.ID.create(),
          rawText: message.text,
        }
        return { ...current, seen, nextSeq: seq + 1, orders: { ...current.orders, [message.id]: newOrder } }
      }

      newOrder = {
        id: message.id,
        seq,
        kind: "order",
        phase: "reçu",
        from: message.from,
        thread,
        owner: decision.owner,
        mode: decision.mode,
        ...(decision.title !== undefined ? { title: decision.title } : {}),
        model: decision.model,
        directory: decision.directory,
        timeout: decision.timeout,
        conversation: decision.conversation,
        messageID: SessionMessage.ID.create(),
        candidateSessionID: Session.ID.create(),
        rawText: message.text,
      }
      return { ...current, seen, nextSeq: seq + 1, orders: { ...current.orders, [message.id]: newOrder } }
    })

    if (newOrder) {
      enqueueStoredOrders()
      return true
    }
    return false
  }

  return {
    async start() {
      const raw = await input.files.read(tablePath)
      if (raw === undefined) {
        store.set(emptyStore())
        return
      }
      let parsed: unknown
      let corrupt = false
      try {
        parsed = JSON.parse(raw)
      } catch {
        corrupt = true
      }
      if (!corrupt && isRecord(parsed) && typeof parsed.v === "number" && parsed.v > 1) {
        throw new Error(`State table version ${parsed.v} is newer than supported version 1`)
      }
      if (corrupt || !isValidStore(parsed)) {
        const base = `jobs.corrupt-${input.now()}`
        let backup = path.posix.join(input.state, `${base}.json`)
        for (let suffix = 1; (await input.files.read(backup)) !== undefined; suffix++) {
          backup = path.posix.join(input.state, `${base}-${suffix}.json`)
        }
        await input.files.move(tablePath, backup)
        const next = emptyStore()
        if (input.settings.alerts) {
          next.outbox.push({
            outboxId: nextOutboxId(input.now()),
            to: input.settings.alerts,
            text: "State table jobs.json was damaged and moved aside; continuing with an empty table.",
          })
        }
        await input.files.write(tablePath, JSON.stringify(next))
        store.set(next)
        return
      }
      store.set(normalizeStore(parsed))
      enqueueStoredOrders()
    },

    async receive() {
      if (closed) return false
      deferredIds.clear()
      const wasConnected = hubConnected
      try {
        await store.serialize(store.reloadIfDirty)
      } catch {
        return false
      }
      await restoreStaleWriteSessions()
      await flushHeldPeers()
      enqueueStoredOrders()
      schedule()

      const flushed = await outbox.flush()
      if (!flushed) return false

      let reconnected = false
      while (true) {
        const activeHub = await ensureHub()
        if (!activeHub) return false
        let peeked: Message | undefined
        try {
          peeked = await activeHub.peek()
        } catch (error) {
          hubConnected = false
          if (error instanceof HubClosed) await closeHub()
          return false
        }
        if (!wasConnected) reconnected = true
        hubConnected = true
        if (!peeked) break

        try {
          await recordIncoming(peeked)
          enqueueStoredOrders()
        } catch {
          return false
        }

        let taken: Message | undefined
        try {
          taken = await activeHub.take()
        } catch (error) {
          hubConnected = false
          if (error instanceof HubClosed) await closeHub()
          return false
        }
        // If the hub returned a different message than peeked, record it before moving on.
        if (taken && taken.id !== peeked.id) {
          try {
            await recordIncoming(taken)
            enqueueStoredOrders()
          } catch {
            return false
          }
        }
        schedule()
      }

      if (!(await outbox.flush({ retryDueNow: reconnected }))) return false
      schedule()
      return true
    },

    idle() {
      const now = input.now()
      if (runningThreads.size === 0) {
        const hasRunnable = [...queues.values()].some((list) => list.length > 0 && isRunnableOrder(list[0]!, now))
        if (!hasRunnable) return Promise.resolve()
        schedule()
        if (runningThreads.size === 0) return Promise.resolve()
      }
      return new Promise<void>((resolve) => {
        idleWaiters.push(resolve)
      })
    },

    async release(thread) {
      // Its last order may be answered while its Session is still being put back to read only.
      if (runningThreads.has(thread)) return { ok: false, reason: "busy" }
      let answer: ReleaseAnswer = { ok: false, reason: "unknown_thread" }
      await store.mutate((current) => {
        const result = release(current, thread)
        answer = result.ok ? { ok: true, owner: result.owner } : result
        return result.ok ? result.state : current
      })
      return answer
    },

    async close() {
      closed = true
      shutdown.abort()
      await closeHub()
      if (runningThreads.size > 0) {
        await new Promise<void>((resolve) => {
          idleWaiters.push(resolve)
        })
      }
    },

    async status() {
      await store.serialize(store.reloadIfDirty).catch(() => {})
      const current = store.current()
      const jobs: Job[] = structuredClone(current.jobs)
      const knownThreads = new Set(jobs.map((job) => job.thread))
      for (const order of Object.values(current.orders)) {
        if (order.kind !== "order" || knownThreads.has(order.thread)) continue
        knownThreads.add(order.thread)
        jobs.push({
          thread: order.thread,
          direction: "in",
          owner: order.owner ?? "",
          peer: order.from,
          session: order.sessionID ?? "",
          ...(order.title ? { title: order.title } : {}),
          mode: order.mode,
          turns: 0,
          maxTurns: input.settings.maxTurns,
          state: runningThreads.has(order.thread) ? "running" : "waiting",
          since: new Date(order.firstFailureAt ?? order.sentAt ?? input.now()).toISOString(),
          relays: [],
        })
      }
      const delayed = current.outbox.filter((item) => (item.attempts ?? 0) > 0).length
      return {
        v: 1,
        roles: { agent: true, ...input.settings.roles },
        bus: { connected: hubConnected, outbox: current.outbox.length, delayed },
        jobs,
        pending: structuredClone(current.pending),
        zone: null,
      }
    },
  }
}

export { errorText }
