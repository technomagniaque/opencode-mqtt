import path from "node:path"
import type { OpenCodeClient } from "@opencode/client/promise"
import { markdown } from "./archive"
import { buildReplyData, type OutboxHandle, pushReplyAndAlert, replyTarget, truncateReply } from "./outbox"
import { readOnly, write } from "./permissions"
import type { Settings } from "./settings"
import {
  isTransportError,
  type Job,
  type JobSnapshot,
  type OutgoingMessage,
  type Reason,
  resolveOrderDirectory,
  restoreJobFromSnapshot,
  sanitizeArchiveFolders,
  type StaleWriteSession,
  type StoreHandle,
  type StoredOrder,
  waitWhileBusy,
} from "./state"
import type { Files } from "./store"
import { checkPromptPresence, ensureMcpServer, isSessionNotFound, startTurnWatcher, waitForTurn } from "./turn"

export function dayKey(timestamp: number, timezone: string): string {
  return new Intl.DateTimeFormat("en-CA", {
    timeZone: timezone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).format(new Date(timestamp))
}

export function splitModel(model: string): { providerID: string; id: string } {
  const slash = model.indexOf("/")
  return { providerID: model.slice(0, slash), id: model.slice(slash + 1) }
}

function sessionBelongsToJob(job: Job, sessionID: string): boolean {
  return job.session === sessionID || job.relays.some((relay) => relay.from === sessionID || relay.to === sessionID)
}

function isPastRelaySession(job: Job, sessionID: string): boolean {
  return job.session !== sessionID && job.relays.some((relay) => relay.from === sessionID)
}

export function buildRelayPrompt(input: {
  thread: string
  previousSession: string
  archive: string
  pendingIds: string[]
  text: string
}): string {
  const pendingLine =
    input.pendingIds.length > 0
      ? `Pending orders on this thread (never replayed automatically): ${input.pendingIds.join(", ")}.`
      : "No pending orders on this thread."
  return [
    `Relay for thread ${input.thread}: previous session ${input.previousSession} is archived at ${input.archive}.`,
    pendingLine,
    `Read the archive before continuing this task:`,
    "",
    input.text,
  ].join("\n")
}

export type OrderContext = {
  settings: Settings
  state: string
  files: Files
  store: StoreHandle
  outbox: OutboxHandle
  now: () => number
  sleep: (milliseconds: number, signal?: AbortSignal) => Promise<void>
  getClient: () => Promise<OpenCodeClient>
  resetClient: () => void
  noticedMcpDirs: Set<string>
  onNotice?: (message: string) => void
  signal?: AbortSignal
}

export async function holdOrder(
  ctx: OrderContext,
  order: StoredOrder,
  reason: Reason,
  options: {
    session?: string
    restoreSnapshot?: boolean
    notifyText?: string
    staleWriteSession?: StaleWriteSession
  } = {},
): Promise<void> {
  const target = replyTarget(order.from, ctx.settings)
  await ctx.store.mutate((current) => {
    const pendingIds = [
      ...current.pending.filter((item) => item.thread === order.thread).map((item) => item.id),
      order.id,
    ]
    const reply: OutgoingMessage | undefined = target
      ? {
          to: target,
          thread: order.thread,
          text: options.notifyText ?? `Order ${order.id} kept for review (${reason}).`,
          data: buildReplyData({
            settings: ctx.settings,
            orderId: order.id,
            ok: false,
            conversationId: options.session ?? order.sessionID ?? null,
            continued: order.continued ?? false,
            tours: order.snapshot?.previous?.turns ?? 0,
            mode: order.mode,
            model: order.model,
            held: true,
            reason,
            pendingIds,
          }),
        }
      : undefined
    return pushReplyAndAlert(current, ctx.settings, ctx.now(), {
      orderId: order.id,
      reply,
      alertThread: order.thread,
      alertText: `Order ${order.id} on thread ${order.thread} held (${reason}).`,
      pending: {
        id: order.id,
        thread: order.thread,
        reason,
        ...(options.session ? { session: options.session } : {}),
      },
      jobUpdate: (jobs) =>
        options.restoreSnapshot
          ? restoreJobFromSnapshot(jobs, order.thread, order.snapshot, "held")
          : jobs.map((job) => (job.thread === order.thread ? { ...job, state: "held" } : job)),
      doneOrder: true,
      staleWriteSession: options.staleWriteSession,
    })
  })
  void ctx.outbox.flush().catch(() => {})
}

export async function finishOrder(
  ctx: OrderContext,
  order: StoredOrder,
  params: {
    ok: boolean
    text: string
    reason?: Reason
    sessionID: string | null
    continued: boolean
    tours: number
    restoreSnapshot?: boolean
    preserveJobState?: boolean
    staleWriteSession?: StaleWriteSession
  },
): Promise<void> {
  const target = replyTarget(order.from, ctx.settings)
  await ctx.store.mutate((current) => {
    const pendingIds = current.pending.filter((item) => item.thread === order.thread).map((item) => item.id)
    const reply: OutgoingMessage | undefined = target
      ? {
          to: target,
          thread: order.thread,
          text: truncateReply(params.text),
          data: buildReplyData({
            settings: ctx.settings,
            orderId: order.id,
            ok: params.ok,
            conversationId: params.sessionID,
            continued: params.continued,
            tours: params.tours,
            mode: order.mode,
            model: order.model,
            held: false,
            reason: params.reason,
            pendingIds,
          }),
        }
      : undefined
    return pushReplyAndAlert(current, ctx.settings, ctx.now(), {
      orderId: order.id,
      reply,
      ...(params.preserveJobState
        ? {}
        : {
            jobUpdate: (jobs) =>
              params.restoreSnapshot
                ? restoreJobFromSnapshot(jobs, order.thread, order.snapshot, "idle")
                : jobs.map((job) => (job.thread === order.thread ? { ...job, state: "idle" } : job)),
          }),
      doneOrder: true,
      staleWriteSession: params.staleWriteSession,
    })
  })
  void ctx.outbox.flush().catch(() => {})
}

async function prepareRelay(
  ctx: OrderContext,
  activeOrder: StoredOrder,
  existing: Job,
  activeClient: OpenCodeClient,
): Promise<{ archive: string; promptText: string } | "held"> {
  const today = dayKey(ctx.now(), ctx.settings.timezone)
  const relaysToday = existing.relays.filter(
    (relay) => dayKey(Date.parse(relay.at), ctx.settings.timezone) === today,
  ).length
  if (relaysToday >= ctx.settings.maxRelays) {
    await holdOrder(ctx, activeOrder, "relay_limit", { session: existing.session })
    return "held"
  }
  try {
    await activeClient.session.get({ sessionID: existing.session })
  } catch (error) {
    if (isSessionNotFound(error)) {
      await holdOrder(ctx, activeOrder, "session_missing", { session: existing.session })
      return "held"
    }
    throw error
  }
  const idle = await waitWhileBusy({
    client: activeClient,
    sessionID: existing.session,
    thread: activeOrder.thread,
    now: ctx.now,
    sleep: ctx.sleep,
    store: ctx.store,
  })
  if (!idle) {
    await holdOrder(ctx, activeOrder, "busy", { session: existing.session })
    return "held"
  }
  const archive = path.posix.join(ctx.state, "exports", existing.session, "session.md")
  try {
    // Never overwrite an archive that already exists on disk.
    const already = await ctx.files.read(archive)
    if (already === undefined) {
      const exported = await activeClient.experimental.session.export({ sessionID: existing.session })
      await ctx.files.write(archive, markdown(exported))
    }
  } catch (error) {
    if (isTransportError(error)) throw error
    await holdOrder(ctx, activeOrder, "relay_export", { session: existing.session })
    return "held"
  }
  const pendingIds = ctx.store
    .current()
    .pending.filter((item) => item.thread === activeOrder.thread)
    .map((item) => item.id)
  const promptText = buildRelayPrompt({
    thread: activeOrder.thread,
    previousSession: existing.session,
    archive,
    pendingIds,
    text: activeOrder.rawText ?? "",
  })
  return { archive, promptText }
}

async function tryRestoreReadOnly(
  activeClient: OpenCodeClient,
  sessionID: string,
  permissions: ReturnType<typeof readOnly>,
): Promise<boolean> {
  try {
    await activeClient.session.update({ sessionID, permissions })
    return true
  } catch (error) {
    return isSessionNotFound(error)
  }
}

async function recordStaleWriteSession(ctx: OrderContext, sessionID: string, folders: string[]): Promise<void> {
  await ctx.store
    .mutate((current) => ({
      ...current,
      staleWriteSessions: [
        ...(current.staleWriteSessions ?? []).filter((entry) => entry.sessionID !== sessionID),
        { sessionID, folders },
      ],
    }))
    .catch(() => {})
}

async function settleTurnResult(
  ctx: OrderContext,
  order: StoredOrder,
  job: Job,
  result: Awaited<ReturnType<typeof waitForTurn>>,
  activeClient: OpenCodeClient,
  restorePermissions: ReturnType<typeof readOnly>,
  readFolders: string[],
): Promise<boolean> {
  // Stopping the listener leaves the server turn running; restart will pick it up and restore permissions.
  if (result.kind === "aborted") return true
  if (result.kind === "session_missing") {
    await holdOrder(ctx, order, "session_missing", { session: job.session })
    return true
  }
  let restored = true
  if (order.mode === "auto") {
    restored = await tryRestoreReadOnly(activeClient, job.session, restorePermissions)
  }
  const staleWriteSession = !restored ? { sessionID: job.session, folders: readFolders } : undefined
  if (result.kind === "timeout") {
    await finishOrder(ctx, order, {
      ok: false,
      reason: "timeout",
      text: "Turn exceeded its timeout and was interrupted.",
      sessionID: job.session,
      continued: order.continued ?? false,
      tours: job.turns,
      staleWriteSession,
    })
    return restored
  }
  if (result.outcome === "succeeded") {
    await finishOrder(ctx, order, {
      ok: true,
      text: result.text,
      sessionID: job.session,
      continued: order.continued ?? false,
      tours: job.turns,
      staleWriteSession,
    })
    return restored
  }
  const reason: Reason = result.outcome === "interrupted" ? "interrupted" : "failed"
  await finishOrder(ctx, order, {
    ok: false,
    reason,
    text: result.text || result.errorMessage || `Turn ended with outcome: ${result.outcome}.`,
    sessionID: job.session,
    continued: order.continued ?? false,
    tours: job.turns,
    staleWriteSession,
  })
  return restored
}

export async function processOrder(ctx: OrderContext, order: StoredOrder): Promise<void> {
  let activeOrder = order

  if (activeOrder.phase === "reçu") {
    const existing = ctx.store.current().jobs.find((job) => job.thread === activeOrder.thread)
    // A released thread has no owner: this order's certificate becomes it.
    if (existing?.owner && activeOrder.owner && existing.owner !== activeOrder.owner) {
      await finishOrder(ctx, activeOrder, {
        ok: false,
        reason: "thread_owned_by_other",
        text: `Thread ${activeOrder.thread} belongs to another coordinator.`,
        sessionID: existing.session,
        continued: false,
        tours: existing.turns,
        preserveJobState: true,
      })
      return
    }

    let resolvedDirectory = await resolveOrderDirectory(ctx.files, ctx.settings, activeOrder.directory)
    if (!resolvedDirectory) {
      await finishOrder(ctx, activeOrder, {
        ok: false,
        reason: "invalid_order",
        text: "Invalid order: cwd resolves outside allowed directories.",
        sessionID: null,
        continued: false,
        tours: existing?.turns ?? 0,
        preserveJobState: true,
      })
      return
    }

    const activeClient = await ctx.getClient()
    let sessionID = activeOrder.candidateSessionID
    let isNew = true
    let continued = false
    let relayFrom: string | undefined
    let archive: string | undefined
    let promptText = activeOrder.rawText ?? ""

    if (activeOrder.conversation.type === "session") {
      const namedSessionID = activeOrder.conversation.sessionID
      const sessionJob = ctx.store.current().jobs.find((job) => sessionBelongsToJob(job, namedSessionID))
      if (sessionJob?.owner && activeOrder.owner && sessionJob.owner !== activeOrder.owner) {
        await finishOrder(ctx, activeOrder, {
          ok: false,
          reason: "thread_owned_by_other",
          text: "Named session belongs to another coordinator's thread.",
          sessionID: namedSessionID,
          continued: false,
          tours: existing?.turns ?? 0,
          preserveJobState: true,
        })
        return
      }
      if (
        (existing && existing.turns >= ctx.settings.maxTurns) ||
        (sessionJob && (sessionJob.turns >= ctx.settings.maxTurns || isPastRelaySession(sessionJob, namedSessionID)))
      ) {
        await holdOrder(ctx, activeOrder, "relay_limit", { session: namedSessionID })
        return
      }
      let sessionInfo
      try {
        sessionInfo = await activeClient.session.get({ sessionID: namedSessionID })
      } catch (error) {
        if (isSessionNotFound(error)) {
          await holdOrder(ctx, activeOrder, "session_missing", { session: namedSessionID })
          return
        }
        throw error
      }
      const sessionDir = sessionInfo.location?.directory
        ? await resolveOrderDirectory(ctx.files, ctx.settings, sessionInfo.location.directory)
        : undefined
      if (!sessionDir) {
        await finishOrder(ctx, activeOrder, {
          ok: false,
          reason: "invalid_order",
          text: "Invalid order: named session directory is outside allowed directories.",
          sessionID: null,
          continued: false,
          tours: existing?.turns ?? 0,
          preserveJobState: true,
        })
        return
      }
      resolvedDirectory = sessionDir
      sessionID = namedSessionID
      isNew = false
      continued = true
    } else if (existing && existing.turns >= ctx.settings.maxTurns) {
      // Both default thread orders and explicit "nouvelle" must go through the relay once a thread is full.
      const relay = await prepareRelay(ctx, activeOrder, existing, activeClient)
      if (relay === "held") return
      relayFrom = existing.session
      archive = relay.archive
      promptText = relay.promptText
    } else if (activeOrder.conversation.type === "thread" && existing) {
      sessionID = existing.session
      isNew = false
      continued = true
    }

    if (!isNew) {
      if (activeOrder.conversation.type !== "session") {
        let sessionInfo
        try {
          sessionInfo = await activeClient.session.get({ sessionID })
        } catch (error) {
          if (isSessionNotFound(error)) {
            await holdOrder(ctx, activeOrder, "session_missing", { session: sessionID })
            return
          }
          throw error
        }
        const sessionDir = sessionInfo.location?.directory
          ? await resolveOrderDirectory(ctx.files, ctx.settings, sessionInfo.location.directory)
          : undefined
        if (!sessionDir) {
          await finishOrder(ctx, activeOrder, {
            ok: false,
            reason: "invalid_order",
            text: "Invalid order: existing session directory is outside allowed directories.",
            sessionID: null,
            continued: false,
            tours: existing?.turns ?? 0,
            preserveJobState: true,
          })
          return
        }
        resolvedDirectory = sessionDir
      }
      const idle = await waitWhileBusy({
        client: activeClient,
        sessionID,
        thread: activeOrder.thread,
        now: ctx.now,
        sleep: ctx.sleep,
        store: ctx.store,
      })
      if (!idle) {
        await holdOrder(ctx, activeOrder, "busy", { session: sessionID })
        return
      }
    }

    const snapshot: JobSnapshot = {
      hadJob: existing !== undefined,
      ...(existing ? { previous: structuredClone(existing) } : {}),
    }

    activeOrder = {
      ...activeOrder,
      phase: "ouverture",
      directory: resolvedDirectory,
      sessionID,
      isNew,
      continued,
      ...(relayFrom ? { relayFrom } : {}),
      ...(archive ? { archive } : {}),
      promptText,
      snapshot,
    }
    await ctx.store.mutate((current) => ({
      ...current,
      orders: { ...current.orders, [activeOrder.id]: activeOrder },
    }))
  }

  const activeClient = await ctx.getClient()
  const sessionID = activeOrder.sessionID!
  const existing = ctx.store.current().jobs.find((job) => job.thread === activeOrder.thread)
  const archiveFolders = sanitizeArchiveFolders(
    existing,
    activeOrder.archive ? path.posix.dirname(activeOrder.archive) : undefined,
  )
  const readFolders = archiveFolders
  const writeFolders = [...new Set([...ctx.settings.write.externalDirectories, ...archiveFolders])]
  const turnPermissions =
    activeOrder.mode === "auto" && !ctx.settings.roles.controller
      ? write({ folders: writeFolders })
      : readOnly({ folders: readFolders, controller: ctx.settings.roles.controller })
  const restorePermissions = readOnly({ folders: readFolders, controller: ctx.settings.roles.controller })

  if (activeOrder.phase === "ouverture") {
    if (activeOrder.isNew) {
      try {
        await activeClient.session.create({
          id: sessionID,
          location: { directory: activeOrder.directory },
          model: splitModel(activeOrder.model),
          permissions: turnPermissions,
          ...(activeOrder.title ? { title: activeOrder.title } : {}),
        })
      } catch (error) {
        if (isTransportError(error)) throw error
        await holdOrder(ctx, activeOrder, "open_failed", { restoreSnapshot: true })
        return
      }
    }

    await ensureMcpServer(activeClient, ctx.settings, activeOrder.directory, (msg) => {
      if (!ctx.noticedMcpDirs.has(activeOrder.directory)) {
        ctx.noticedMcpDirs.add(activeOrder.directory)
        ctx.onNotice?.(msg)
      }
    })
    await activeClient.session.update({
      sessionID,
      permissions: turnPermissions,
      ...(activeOrder.title ? { title: activeOrder.title } : {}),
    })
    await activeClient.session.switchModel({ sessionID, model: splitModel(activeOrder.model) })

    const sentAt = ctx.now()
    const previousTurns = activeOrder.snapshot?.previous?.turns ?? 0
    const nextTurns = activeOrder.isNew ? 1 : previousTurns + 1
    const nextRelays =
      activeOrder.relayFrom && activeOrder.archive
        ? [
            ...(activeOrder.snapshot?.previous?.relays ?? []),
            {
              from: activeOrder.relayFrom,
              to: sessionID,
              at: new Date(sentAt).toISOString(),
              archive: activeOrder.archive,
            },
          ]
        : [...(activeOrder.snapshot?.previous?.relays ?? [])]

    const nextJob: Job = {
      thread: activeOrder.thread,
      direction: "in",
      owner: activeOrder.owner ?? activeOrder.snapshot?.previous?.owner ?? "",
      peer: activeOrder.from,
      session: sessionID,
      ...((activeOrder.title ?? activeOrder.snapshot?.previous?.title)
        ? { title: activeOrder.title ?? activeOrder.snapshot?.previous?.title }
        : {}),
      mode: activeOrder.mode,
      turns: nextTurns,
      maxTurns: ctx.settings.maxTurns,
      state: "running",
      since: activeOrder.snapshot?.previous?.since ?? new Date(sentAt).toISOString(),
      relays: nextRelays,
    }

    const watcher = startTurnWatcher({
      client: activeClient,
      sessionID,
      directory: activeOrder.directory,
      sleep: ctx.sleep,
      signal: ctx.signal,
    })
    let writeRestored = activeOrder.mode !== "auto"
    try {
      await watcher.ready
      activeOrder = { ...activeOrder, phase: "envoyé", sentAt }
      // Persist job update (new session, relay, incremented turn) and phase in one atomic write before sending prompt.
      await ctx.store.mutate((current) => ({
        ...current,
        jobs: current.jobs.some((job) => job.thread === nextJob.thread)
          ? current.jobs.map((job) => (job.thread === nextJob.thread ? nextJob : job))
          : [...current.jobs, nextJob],
        orders: { ...current.orders, [activeOrder.id]: activeOrder },
        staleWriteSessions: (current.staleWriteSessions ?? []).filter((entry) => entry.sessionID !== sessionID),
      }))

      try {
        await activeClient.session.prompt({
          sessionID,
          id: activeOrder.messageID,
          text: activeOrder.promptText ?? activeOrder.rawText ?? "",
          delivery: "steer",
        })
      } catch (error) {
        if (isTransportError(error)) ctx.resetClient()
        const presence = await checkPromptPresence(activeClient, sessionID, activeOrder.messageID)
        if (presence === "missing") {
          const restored =
            activeOrder.mode === "auto" ? await tryRestoreReadOnly(activeClient, sessionID, restorePermissions) : true
          writeRestored = restored
          await holdOrder(ctx, activeOrder, "failed", {
            session: sessionID,
            restoreSnapshot: true,
            staleWriteSession: !restored ? { sessionID, folders: readFolders } : undefined,
          })
          return
        }
      }

      await watcher.sweep()
      const result = await waitForTurn({
        client: activeClient,
        sessionID,
        messageID: activeOrder.messageID,
        directory: activeOrder.directory,
        since: sentAt,
        timeoutSeconds: activeOrder.timeout,
        now: ctx.now,
        sleep: ctx.sleep,
        signal: ctx.signal,
      })
      writeRestored = await settleTurnResult(
        ctx,
        activeOrder,
        nextJob,
        result,
        activeClient,
        restorePermissions,
        readFolders,
      )
    } finally {
      watcher.stop()
      if (activeOrder.mode === "auto" && !writeRestored) {
        const restored = await tryRestoreReadOnly(activeClient, sessionID, restorePermissions)
        if (!restored) await recordStaleWriteSession(ctx, sessionID, readFolders)
      }
    }
    return
  }

  if (activeOrder.phase === "envoyé") {
    let writeRestored = activeOrder.mode !== "auto"
    try {
      let presence: "queued" | "delivered" | "missing"
      try {
        presence = await checkPromptPresence(activeClient, sessionID, activeOrder.messageID)
      } catch (error) {
        if (isSessionNotFound(error)) {
          writeRestored = true
          await holdOrder(ctx, activeOrder, "session_missing", { session: sessionID, restoreSnapshot: true })
          return
        }
        throw error
      }
      if (presence === "missing") {
        const restored =
          activeOrder.mode === "auto" ? await tryRestoreReadOnly(activeClient, sessionID, restorePermissions) : true
        writeRestored = restored
        await holdOrder(ctx, activeOrder, "interrupted", {
          session: sessionID,
          restoreSnapshot: true,
          staleWriteSession: !restored ? { sessionID, folders: readFolders } : undefined,
        })
        return
      }
      const currentJob = ctx.store.current().jobs.find((job) => job.thread === activeOrder.thread) ?? {
        thread: activeOrder.thread,
        direction: "in" as const,
        owner: activeOrder.owner ?? "",
        peer: activeOrder.from,
        session: sessionID,
        mode: activeOrder.mode,
        turns: activeOrder.isNew ? 1 : (activeOrder.snapshot?.previous?.turns ?? 0) + 1,
        maxTurns: ctx.settings.maxTurns,
        state: "running" as const,
        since: new Date(activeOrder.sentAt ?? ctx.now()).toISOString(),
        relays: activeOrder.snapshot?.previous?.relays ?? [],
      }

      const watcher = startTurnWatcher({
        client: activeClient,
        sessionID,
        directory: activeOrder.directory,
        sleep: ctx.sleep,
        signal: ctx.signal,
      })
      try {
        await watcher.ready
        await watcher.sweep()
        const result = await waitForTurn({
          client: activeClient,
          sessionID,
          messageID: activeOrder.messageID,
          directory: activeOrder.directory,
          since: activeOrder.sentAt ?? ctx.now(),
          timeoutSeconds: activeOrder.timeout,
          now: ctx.now,
          sleep: ctx.sleep,
          signal: ctx.signal,
        })
        writeRestored = await settleTurnResult(
          ctx,
          activeOrder,
          currentJob,
          result,
          activeClient,
          restorePermissions,
          readFolders,
        )
      } finally {
        watcher.stop()
      }
    } finally {
      if (activeOrder.mode === "auto" && !writeRestored) {
        const restored = await tryRestoreReadOnly(activeClient, sessionID, restorePermissions)
        if (!restored) await recordStaleWriteSession(ctx, sessionID, readFolders)
      }
    }
  }
}
