import type {
  ExperimentalJobListOutput,
  FormInfo,
  OpenCodeClient,
  PermissionRequest,
  SessionMessageIdle,
  SessionMessageInfo,
} from "@opencode/client/promise"
import type { Settings } from "./settings"

const PERMISSION_REJECTED_FEEDBACK =
  "This automated MQTT session cannot ask for permission, so the request was rejected. Continue without this action."

const FORM_CANCELLED_FEEDBACK =
  "This automated MQTT session cannot ask questions or collect input, so the form was cancelled. Continue without an answer."

const INTERRUPT_GRACE_MS = 10_000
const WATCH_RETRY_MS = 500
const WAIT_POLL_MS = 10_000
const MESSAGE_PAGE_LIMIT = 200

export type TurnResult =
  | { kind: "done"; outcome: SessionMessageIdle["outcome"]; text: string; errorMessage?: string }
  | { kind: "timeout" }
  | { kind: "session_missing" }
  | { kind: "aborted" }

export type PromptPresence = "queued" | "delivered" | "missing"

function errorTag(error: unknown): string | undefined {
  return typeof error === "object" && error !== null && "_tag" in error && typeof error._tag === "string"
    ? error._tag
    : undefined
}

export function isSessionNotFound(error: unknown): boolean {
  return errorTag(error) === "SessionNotFoundError"
}

export function isMessageNotFound(error: unknown): boolean {
  return errorTag(error) === "MessageNotFoundError"
}

export async function ensureMcpServer(
  client: OpenCodeClient,
  settings: Settings,
  directory: string,
  onNotice?: (message: string) => void,
): Promise<{ added: boolean; alreadyPresent: boolean }> {
  const list = await client.mcp.list({ location: { directory } })
  // Never replace an existing server with the same name.
  if (list.data.some((entry) => entry.name === "mqtt")) {
    onNotice?.(`MCP server "mqtt" already exists for ${directory}; keeping existing configuration.`)
    return { added: false, alreadyPresent: true }
  }
  await client.experimental.mcp.add({
    server: "mqtt",
    location: { directory },
    config: {
      type: "local",
      command: [...settings.hub.command],
      protocol: "legacy",
      codemode: false,
      environment: {
        AGENT_KIND: settings.agent,
        AGENT_HOST: settings.host,
        AGENT_MCP_ENDPOINT: "0",
      },
    },
  })
  return { added: true, alreadyPresent: false }
}

/** Checks both the server inbox and the conversation before treating a message as unknown. */
export async function checkPromptPresence(
  client: OpenCodeClient,
  sessionID: string,
  messageID: string,
): Promise<PromptPresence> {
  const inbox = await client.session.inbox.list({ sessionID })
  if (inbox.some((item) => item.id === messageID)) return "queued"
  try {
    await client.session.message.get({ sessionID, messageID })
    return "delivered"
  } catch (error) {
    if (isMessageNotFound(error)) return "missing"
    throw error
  }
}

export function extractReplyText(messages: SessionMessageInfo[]): string {
  const parts: string[] = []
  for (const message of messages) {
    if (message.type !== "assistant") continue
    for (const part of message.content) {
      if (part.type === "text" && part.text.length > 0) parts.push(part.text)
    }
  }
  return parts.join("\n\n")
}

export async function findTurnOutcome(
  client: OpenCodeClient,
  sessionID: string,
  messageID: string,
): Promise<{ outcome: SessionMessageIdle["outcome"]; text: string; errorMessage?: string } | undefined> {
  const after: SessionMessageInfo[] = []
  let cursor: string | undefined
  while (true) {
    const page = await client.message.list(
      cursor
        ? { sessionID, limit: MESSAGE_PAGE_LIMIT, cursor }
        : { sessionID, limit: MESSAGE_PAGE_LIMIT, order: "desc" },
    )
    for (const message of page.data) {
      if (message.id === messageID) {
        const chronological = after.toReversed()
        const idleIndex = chronological.findIndex((item) => item.type === "idle")
        if (idleIndex === -1) return undefined
        const idle = chronological[idleIndex] as SessionMessageIdle
        const text = extractReplyText(chronological.slice(0, idleIndex))
        return {
          outcome: idle.outcome,
          text,
          ...(idle.error?.message ? { errorMessage: idle.error.message } : {}),
        }
      }
      after.push(message)
    }
    cursor = page.cursor.next ?? undefined
    if (!cursor) return undefined
  }
}

async function cancelJob(client: OpenCodeClient, directory: string, job: ExperimentalJobListOutput[number]) {
  if (job.kind === "shell") {
    await client.shell.remove({ id: job.shellID, location: { directory } }).catch(() => {})
    return
  }
  if (job.kind === "subagent") {
    await client.session.interrupt({ sessionID: job.childSessionID }).catch(() => {})
    return
  }
  if (job.kind === "codemode") {
    await client.experimental.job.cancel({ id: job.id }).catch(() => {})
  }
}

export async function cancelBackgroundJobs(
  client: OpenCodeClient,
  sessionID: string,
  directory: string,
  since: number,
): Promise<void> {
  const jobs = await client.experimental.job.list({ sessionID, descendants: true }).catch(() => [])
  const mine = jobs.filter((job) => job.time.started >= since)
  await Promise.all(mine.map((job) => cancelJob(client, directory, job)))
}

export type TurnWatcher = {
  ready: Promise<void>
  sweep: () => Promise<void>
  stop: () => void
}

/**
 * Subscribes to server events before the prompt is submitted, rejecting permissions and cancelling forms for the
 * target session and its descendant sessions only.
 */
export function startTurnWatcher(input: {
  client: OpenCodeClient
  sessionID: string
  directory: string
  sleep: (milliseconds: number, signal?: AbortSignal) => Promise<void>
  signal?: AbortSignal
}): TurnWatcher {
  const controller = new AbortController()
  const onParentAbort = () => controller.abort()
  if (input.signal?.aborted) controller.abort()
  else input.signal?.addEventListener("abort", onParentAbort, { once: true })
  const owned = new Map<string, boolean>([[input.sessionID, true]])

  const ownsSession = async (targetID: string): Promise<boolean> => {
    const cached = owned.get(targetID)
    if (cached !== undefined) return cached
    try {
      const session = await input.client.session.get({ sessionID: targetID })
      const result = session.parentID ? await ownsSession(session.parentID) : false
      owned.set(targetID, result)
      return result
    } catch (error) {
      // Cache permanent absence, never transient read failures.
      if (isSessionNotFound(error)) owned.set(targetID, false)
      return false
    }
  }

  const rejectPermission = async (request: PermissionRequest) => {
    if (!(await ownsSession(request.sessionID))) return
    await input.client.permission
      .reply({
        sessionID: request.sessionID,
        requestID: request.id,
        decision: "reject",
        message: PERMISSION_REJECTED_FEEDBACK,
      })
      .catch(() => {})
  }

  const cancelForm = async (form: Pick<FormInfo, "id" | "sessionID">) => {
    // Global forms belong to MCP elicitations on the shared server and may belong to another client.
    if (form.sessionID === "global") return
    if (!(await ownsSession(form.sessionID))) return
    await input.client.session.form
      .cancel({
        sessionID: form.sessionID,
        formID: form.id,
        message: FORM_CANCELLED_FEEDBACK,
      })
      .catch(() => {})
  }

  const listOpenPermissions = async (): Promise<PermissionRequest[]> => {
    try {
      const response = await input.client.permission.request.list({ location: { directory: input.directory } })
      return response.data
    } catch {
      return await input.client.permission.list({ sessionID: input.sessionID }).catch(() => [])
    }
  }

  const listOpenForms = async (): Promise<FormInfo[]> => {
    try {
      const response = await input.client.form.list({ location: { directory: input.directory } })
      return response.data
    } catch {
      return await input.client.session.form.list({ sessionID: input.sessionID }).catch(() => [])
    }
  }

  const sweep = async () => {
    const [permissions, forms] = await Promise.all([listOpenPermissions(), listOpenForms()])
    await Promise.all([...permissions.map(rejectPermission), ...forms.map(cancelForm)])
  }

  const readyDeferred = Promise.withResolvers<void>()
  let readySettled = false
  const settleReady = () => {
    if (readySettled) return
    readySettled = true
    readyDeferred.resolve()
  }

  const run = async () => {
    let attempt = 0
    while (!controller.signal.aborted) {
      const reconnect = attempt > 0
      attempt++
      const stream = input.client.event.subscribe({ signal: controller.signal })[Symbol.asyncIterator]()
      try {
        const first = await stream.next()
        settleReady()
        if (first.done) {
          void stream.return?.(undefined).catch(() => {})
          if (controller.signal.aborted) return
          await input.sleep(WATCH_RETRY_MS, controller.signal)
          continue
        }
        if (reconnect) await sweep()
        let current: IteratorResult<typeof first.value> = first
        while (!controller.signal.aborted && !current.done) {
          const event = current.value
          if (event.type === "permission.asked") {
            await rejectPermission(event.data)
          } else if (event.type === "form.created") {
            await cancelForm(event.data.form)
          }
          current = await stream.next()
        }
      } catch {
        settleReady()
        if (controller.signal.aborted) return
      } finally {
        void stream.return?.(undefined).catch(() => {})
      }
      if (!controller.signal.aborted) {
        await input.sleep(WATCH_RETRY_MS, controller.signal)
      }
    }
  }

  const loop = run()
  loop.catch(() => {})

  return {
    ready: readyDeferred.promise,
    sweep,
    stop: () => {
      settleReady()
      input.signal?.removeEventListener("abort", onParentAbort)
      controller.abort()
    },
  }
}

export async function waitForTurn(input: {
  client: OpenCodeClient
  sessionID: string
  messageID: string
  directory: string
  since: number
  timeoutSeconds: number
  now: () => number
  sleep: (milliseconds: number, signal?: AbortSignal) => Promise<void>
  signal?: AbortSignal
}): Promise<TurnResult> {
  if (input.signal?.aborted) return { kind: "aborted" }
  // Check stored history first: a turn that finished while the listener was down must not be timed out.
  try {
    const recorded = await findTurnOutcome(input.client, input.sessionID, input.messageID)
    if (recorded) return { kind: "done", ...recorded }
  } catch (error) {
    if (isSessionNotFound(error)) return { kind: "session_missing" }
  }

  const deadline = input.since + input.timeoutSeconds * 1_000
  const deadlineAbort = new AbortController()
  const onParentAbort = () => deadlineAbort.abort()
  if (input.signal?.aborted) return { kind: "aborted" }
  input.signal?.addEventListener("abort", onParentAbort, { once: true })
  let finished = false

  const waitLoop = (async (): Promise<TurnResult> => {
    while (!finished && !input.signal?.aborted) {
      try {
        const outcome = await findTurnOutcome(input.client, input.sessionID, input.messageID)
        if (outcome) {
          finished = true
          return { kind: "done", ...outcome }
        }
      } catch (error) {
        if (isSessionNotFound(error)) {
          finished = true
          return { kind: "session_missing" }
        }
      }
      if (finished || input.signal?.aborted) break
      try {
        const pollAbort = new AbortController()
        const onStop = () => pollAbort.abort()
        deadlineAbort.signal.addEventListener("abort", onStop, { once: true })
        try {
          await Promise.race([
            input.client.experimental.session.wait({ sessionID: input.sessionID }),
            input.sleep(WAIT_POLL_MS, pollAbort.signal),
          ])
        } finally {
          deadlineAbort.signal.removeEventListener("abort", onStop)
          pollAbort.abort()
        }
        if (finished || input.signal?.aborted) break
        const settled = await findTurnOutcome(input.client, input.sessionID, input.messageID)
        if (settled) {
          finished = true
          return { kind: "done", ...settled }
        }
      } catch (error) {
        if (isSessionNotFound(error)) {
          finished = true
          return { kind: "session_missing" }
        }
        if (finished || input.signal?.aborted) break
      }
      if (input.now() >= deadline) break
      await input.sleep(WATCH_RETRY_MS, deadlineAbort.signal)
    }
    return input.signal?.aborted ? { kind: "aborted" } : { kind: "timeout" }
  })()

  const remaining = Math.max(0, deadline - input.now())
  const timer = input
    .sleep(remaining, deadlineAbort.signal)
    .then(() => (input.signal?.aborted ? ("aborted" as const) : ("timeout" as const)))
  const first = await Promise.race([waitLoop, timer])
  input.signal?.removeEventListener("abort", onParentAbort)

  if (first === "aborted" || input.signal?.aborted) {
    finished = true
    deadlineAbort.abort()
    return { kind: "aborted" }
  }
  if (first !== "timeout") {
    finished = true
    deadlineAbort.abort()
    return first
  }

  finished = true
  deadlineAbort.abort()
  try {
    const lateCheck = await findTurnOutcome(input.client, input.sessionID, input.messageID)
    if (lateCheck) return { kind: "done", ...lateCheck }
  } catch (error) {
    if (isSessionNotFound(error)) return { kind: "session_missing" }
  }

  await input.client.session.interrupt({ sessionID: input.sessionID }).catch(() => {})
  await cancelBackgroundJobs(input.client, input.sessionID, input.directory, input.since)

  const graceAbort = new AbortController()
  await Promise.race([
    input.client.experimental.session.wait({ sessionID: input.sessionID }).catch(() => {}),
    input.sleep(INTERRUPT_GRACE_MS, graceAbort.signal),
  ])
  graceAbort.abort()
  return { kind: "timeout" }
}
