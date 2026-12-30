import { randomBytes } from "node:crypto"
import { HubClosed, type Hub } from "./hub"
import type { Settings } from "./settings"
import {
  errorText,
  type Job,
  type OutgoingMessage,
  type Pending,
  type Reason,
  type StoreHandle,
  type StoredOrder,
  type StoreState,
} from "./state"

const MAX_REPLY_CHARS = 24_000
const MAX_OUTBOX_ATTEMPTS = 8

export function nextOutboxId(now: number): string {
  return `out_${now}_${randomBytes(4).toString("hex")}`
}

export function replyTarget(from: string, settings: Settings): string | undefined {
  const at = from.indexOf("@")
  const name = at === -1 ? from : from.slice(0, at)
  if (name.endsWith("-reveil") || name.endsWith("-wake")) return settings.coordinatorAddress
  return from
}

export function truncateReply(text: string): string {
  if (text.length <= MAX_REPLY_CHARS) return text
  return text.slice(0, MAX_REPLY_CHARS)
}

export function buildReplyData(input: {
  settings: Settings
  orderId: string
  ok: boolean
  conversationId: string | null
  continued: boolean
  tours: number
  mode: "plan" | "auto"
  model: string
  held: boolean
  reason?: Reason
  pendingIds: string[]
}): Record<string, unknown> {
  return {
    ok: input.ok,
    reply_to: input.orderId,
    conversation_id: input.conversationId,
    continued: input.continued,
    tours: input.tours,
    alerte_tours: input.tours >= input.settings.warnTurns,
    mode: input.mode,
    model: input.model,
    mis_en_attente: input.held,
    fallback_reason: input.reason ?? null,
    ...(input.reason ? { reason: input.reason } : {}),
    ordres_en_attente: input.pendingIds,
    host: input.settings.host,
  }
}

export function pushReplyAndAlert(
  current: StoreState,
  settings: Settings,
  now: number,
  params: {
    orderId: string
    reply?: OutgoingMessage
    alertText?: string
    alertThread?: string
    pending?: Pending
    jobUpdate?: (jobs: Job[]) => Job[]
    doneOrder?: boolean
    updateOrder?: (order: StoredOrder) => StoredOrder
  },
): StoreState {
  const outbox = [...current.outbox]
  if (params.alertText && settings.alerts) {
    outbox.push({
      outboxId: nextOutboxId(now),
      to: settings.alerts,
      thread: params.alertThread,
      text: params.alertText,
    })
  }
  if (params.reply) outbox.push({ ...params.reply, outboxId: params.reply.outboxId ?? nextOutboxId(now) })
  const pending = params.pending ? [...current.pending, params.pending] : current.pending
  const jobs = params.jobUpdate ? params.jobUpdate(current.jobs) : current.jobs
  const orders = { ...current.orders }
  if (params.doneOrder) {
    delete orders[params.orderId]
  } else if (params.updateOrder && Object.hasOwn(orders, params.orderId)) {
    orders[params.orderId] = params.updateOrder(orders[params.orderId]!)
  }
  return {
    ...current,
    jobs,
    pending,
    orders,
    outbox,
  }
}

export type OutboxHandle = {
  flush: () => Promise<boolean>
}

export function createOutboxHandle(input: {
  store: StoreHandle
  now: () => number
  ensureHub: () => Promise<Hub | undefined>
  closeHub: () => Promise<void>
}): OutboxHandle {
  let outboxChain = Promise.resolve(true)

  const flush = (): Promise<boolean> => {
    const run = outboxChain.then(async () => {
      try {
        await input.store.serialize(input.store.reloadIfDirty)
      } catch {
        return false
      }
      const now = input.now()
      const ready = input.store.current().outbox.filter((item) => !item.abandoned && (item.nextAttemptAt ?? 0) <= now)
      for (const item of ready) {
        const activeHub = await input.ensureHub()
        if (!activeHub) return false
        try {
          await activeHub.send({
            to: item.to,
            text: item.text,
            ...(item.thread !== undefined ? { thread: item.thread } : {}),
            ...(item.data !== undefined ? { data: item.data } : {}),
          })
        } catch (error) {
          if (error instanceof HubClosed) {
            await input.closeHub()
            return false
          }
          const attempts = (item.attempts ?? 0) + 1
          const abandoned = attempts >= MAX_OUTBOX_ATTEMPTS
          const delayMs = Math.min(300_000, 30_000 * 2 ** (attempts - 1))
          try {
            await input.store.mutate((current) => ({
              ...current,
              outbox: current.outbox.map((entry) =>
                entry.outboxId === item.outboxId
                  ? {
                      ...entry,
                      attempts,
                      nextAttemptAt: input.now() + delayMs,
                      lastError: errorText(error),
                      abandoned,
                    }
                  : entry,
              ),
            }))
          } catch {
            return false
          }
          continue
        }
        try {
          await input.store.mutate((current) => ({
            ...current,
            outbox: current.outbox.filter((entry) => entry.outboxId !== item.outboxId),
          }))
        } catch {
          return false
        }
      }
      return true
    })
    outboxChain = run.catch(() => false)
    return run
  }

  return { flush }
}
