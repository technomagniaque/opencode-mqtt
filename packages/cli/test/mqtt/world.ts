import type {
  EventSubscribeOutput,
  OpenCodeClient,
  PermissionRequest,
  SessionInfo,
  SessionMessageInfo,
} from "@opencode/client/promise"
import { create, type Daemon } from "../../src/mqtt/daemon"
import { HubClosed, type Hub } from "../../src/mqtt/hub"
import type { Message } from "../../src/mqtt/message"
import type { Rule } from "../../src/mqtt/permissions"
import type { Settings } from "../../src/mqtt/settings"
import type { Files } from "../../src/mqtt/store"

export const COORDINATOR = "agent-lead"
export const OTHER_COORDINATOR = "agent-second"
export const PEER = "agent-peer"
export const STATE = "/state"

export function settings(overrides: Partial<Settings> = {}): Settings {
  return {
    hub: { command: ["relay"] },
    host: "box",
    listener: "opencode-wake",
    agent: "opencode",
    roles: { controller: false, zoneMaster: false },
    coordinators: [COORDINATOR, OTHER_COORDINATOR],
    peers: [PEER],
    coordinatorAddress: "claude@lead",
    alerts: "owner@lead",
    model: "test/model",
    models: ["test/model", "test/other"],
    directory: "/work",
    directories: ["/work"],
    write: { externalDirectories: [] },
    timeout: 300,
    maxTimeout: 900,
    maxTurns: 12,
    warnTurns: 5,
    maxRelays: 2,
    timezone: "America/New_York",
    ...overrides,
  }
}

export function order(id: string, overrides: Partial<Message> = {}, signer = COORDINATOR): Message {
  return {
    id,
    from: "claude@lead/main",
    to: "opencode-wake@box/service",
    text: `task ${id}`,
    thread: "thread-1",
    sent_at: "2026-01-05T17:00:00+00:00",
    verified: true,
    sender_account: signer,
    ordre: { signe: true, valide: true, signe_par: signer, coordinateur: true, raison: "ok" },
    ...overrides,
  }
}

export function peer(id: string, overrides: Partial<Message> = {}): Message {
  return {
    id,
    from: "claude@peer/main",
    to: "opencode-wake@box/service",
    text: `note ${id}`,
    thread: "thread-1",
    sent_at: "2026-01-05T17:00:00+00:00",
    verified: true,
    sender_account: PEER,
    ordre: { signe: true, valide: true, signe_par: PEER, coordinateur: false, raison: "ok" },
    ...overrides,
  }
}

/** What goes wrong, at the nth effect. `die` stops the process there; `fail` makes that one call throw. */
export type Fault = { at: number; kind: "die" | "fail"; when: "before" | "after" }

type Turn = {
  sessionID: string
  id: string
  text: string
  ask: (request: { action: string; resources: string[] }) => Promise<"once" | "always" | "reject">
  form: (title: string) => Promise<void>
}

type Session = SessionInfo & { permissions: Rule[] }

/**
 * A hub and an OpenCode server that outlive the listener, plus its disk and clock. Nothing here touches the network or
 * a model. Behavior copied from the server: Session and message IDs are idempotent, an unknown Session is a tagged
 * error, `message.list` is newest first by default, events are not replayed to late subscribers.
 */
export class World {
  readonly inbox: Message[] = []
  readonly sent: { to: string; text: string; thread?: string; data?: Record<string, unknown> }[] = []
  readonly sessions = new Map<string, Session>()
  readonly messages = new Map<string, SessionMessageInfo[]>()
  readonly prompts: { sessionID: string; id: string; text: string; permissions: Rule[]; model: string }[] = []
  readonly replies: { requestID: string; decision: string }[] = []
  readonly cancelledForms: string[] = []
  readonly interrupted: string[] = []
  readonly servers: { server: string; config: Record<string, unknown> }[] = []
  readonly active = new Set<string>()
  readonly disk = new Map<string, string>()
  /** Links on the disk: path to target. */
  readonly links = new Map<string, string>()
  /** Every effect, in order. */
  readonly calls: string[] = []
  now = Date.parse("2026-01-05T17:00:00Z")
  fault?: Fault
  connected = true
  /** Throws for a call that should fail; runs before it takes effect. */
  refuse?: (call: string) => void
  /** Holds prompts in the server's inbox, not yet part of the conversation, until it resolves. */
  gate?: Promise<void>
  /** Stands for the model: returns the answer. */
  turn: (turn: Turn) => Promise<string> = async (turn) => `done: ${turn.text}`

  private process = { alive: true, died: Promise.withResolvers<"died">() }
  private readonly timers = new Set<{ due: number; run: () => void }>()
  private readonly listeners = new Set<(event: EventSubscribeOutput) => void>()
  private readonly open = new Map<string, { request: PermissionRequest; answer: (decision: never) => void }>()
  private readonly forms = new Map<string, { id: string; sessionID: string; title: string; done: () => void }>()
  private readonly waiting = new Map<string, Set<() => void>>()
  private readonly stops = new Map<string, () => void>()
  private readonly queued = new Map<string, { sessionID: string; id: string }>()
  private count = 0
  private stamp = 0

  constructor(readonly settings: Settings) {}

  /** Starts a new listener process on the same disk, hub and server. */
  boot(): Daemon {
    this.process.alive = false
    const process = { alive: true, died: Promise.withResolvers<"died">() }
    this.process = process
    const effect = async <T>(call: string, run: () => T | Promise<T>): Promise<T> => {
      if (!process.alive) return new Promise<T>(() => {})
      this.calls.push(call)
      const fault = this.fault?.at === this.count++ ? this.fault : undefined
      this.refuse?.(call)
      if (fault?.when === "before") return this.fail(fault, call, process)
      const result = await run()
      if (fault) return this.fail(fault, call, process)
      if (!process.alive) return new Promise<T>(() => {})
      return result
    }
    return create({
      settings: this.settings,
      state: STATE,
      hub: () => effect("hub.open", () => this.hub(effect)),
      client: () => effect("client.open", () => this.client(effect)),
      files: this.files(effect),
      now: () => this.now,
      sleep: (milliseconds, signal) =>
        new Promise<void>((resolve) => {
          // Like the real one: a deadline already past does not wait for anything.
          if (milliseconds <= 0) return resolve()
          const timer = { due: this.now + milliseconds, run: resolve }
          this.timers.add(timer)
          signal?.addEventListener("abort", () => {
            this.timers.delete(timer)
            if (process.alive) resolve()
          })
        }),
    })
  }

  /**
   * Waits for the listener, or for its death. When nothing moves any more, the clock jumps to the next timer; when
   * there is none, the listener is stuck and the test fails with its last calls.
   */
  async settle<T>(work: Promise<T>): Promise<T | "died"> {
    const state = { done: false }
    const result = Promise.race([work, this.process.died.promise]).finally(() => {
      state.done = true
    })
    result.catch(() => {})
    let quiet = 0
    let seen = this.calls.length
    while (!state.done) {
      await new Promise<void>((resolve) => setImmediate(resolve))
      quiet = seen === this.calls.length ? quiet + 1 : 0
      seen = this.calls.length
      if (quiet < 50) continue
      quiet = 0
      if (!this.tick()) throw new Error(`The listener is stuck. Last calls: ${this.calls.slice(-8).join(", ")}`)
    }
    return result
  }

  /** One pass of the listener: take what is waiting, then let the work finish. */
  async pass(daemon: Daemon) {
    if ((await this.settle(daemon.receive())) === "died") return "died" as const
    return await this.settle(daemon.idle())
  }

  /** Delivers messages one after the other to a healthy listener. */
  async deliver(daemon: Daemon, ...messages: Message[]) {
    for (const message of messages) {
      this.inbox.push(message)
      await this.pass(daemon)
    }
  }

  /** Runs passes, restarting the listener whenever it dies, until things have settled. */
  async recover(first: Daemon) {
    let daemon = first
    for (let round = 0; round < 6; round++) {
      const outcome = await this.pass(daemon)
      this.now += 60_000
      if (outcome !== "died") continue
      daemon = this.boot()
      while (
        (await this.settle(
          daemon.start().then(
            () => "started" as const,
            () => "died" as const,
          ),
        )) === "died"
      )
        daemon = this.boot()
    }
    return daemon
  }

  /** A permission request from a Session the listener does not drive, or from a child of one it does. */
  announce(request: PermissionRequest, answer: (decision: string) => void = () => {}) {
    this.open.set(request.id, { request, answer })
    this.emit({ type: "permission.asked", data: request })
  }

  /** Answers sent for an order, each distinct one once: resending the very same answer is allowed. */
  answers(id: string) {
    return [
      ...new Set(
        this.sent.flatMap((item) =>
          item.data?.reply_to === id ? [JSON.stringify([item.to, item.text, item.data])] : [],
        ),
      ),
    ].map((item) => {
      const [to, text, data] = JSON.parse(item) as [string, string, Record<string, unknown>]
      return { to, text, data }
    })
  }

  alerts() {
    return this.sent.filter((item) => item.to === this.settings.alerts)
  }

  /** Prompts that carried an order's text. */
  runs(id: string) {
    return this.prompts.filter((item) => item.text.includes(`task ${id}`))
  }

  private async fail(fault: Fault, call: string, process: World["process"]): Promise<never> {
    if (fault.kind === "die") {
      process.alive = false
      process.died.resolve("died")
      return new Promise<never>(() => {})
    }
    if (call.startsWith("hub.")) throw new HubClosed(`simulated: ${call}`)
    if (call.startsWith("files.")) throw Object.assign(new Error(`simulated: ${call}`), { code: "EIO" })
    throw new Error(`simulated transport failure: ${call}`)
  }

  private tick() {
    const next = [...this.timers].toSorted((a, b) => a.due - b.due)[0]
    if (!next) return false
    this.timers.delete(next)
    this.now = Math.max(this.now, next.due)
    next.run()
    return true
  }

  private hub(effect: <T>(call: string, run: () => T | Promise<T>) => Promise<T>): Hub {
    const live = () => {
      if (!this.connected) throw new HubClosed("simulated: hub down")
    }
    live()
    return {
      peek: () =>
        effect("hub.peek", () => {
          live()
          return this.inbox[0]
        }),
      take: () =>
        effect("hub.take", () => {
          live()
          return this.inbox.shift()
        }),
      send: (message) =>
        effect("hub.send", () => {
          live()
          this.sent.push(structuredClone(message))
        }),
      close: async () => {},
    }
  }

  private files(effect: <T>(call: string, run: () => T | Promise<T>) => Promise<T>): Files {
    return {
      read: (file) => effect(`files.read ${file}`, () => this.disk.get(file)),
      write: (file, text) => effect(`files.write ${file}`, () => void this.disk.set(file, text)),
      list: (directory) =>
        effect(`files.list ${directory}`, () =>
          [
            ...new Set(
              [...this.disk.keys()].flatMap((file) =>
                file.startsWith(`${directory}/`) ? [file.slice(directory.length + 1).split("/")[0]!] : [],
              ),
            ),
          ].toSorted(),
        ),
      move: (from, to) =>
        effect(`files.move ${from}`, () => {
          const text = this.disk.get(from)
          if (text === undefined) throw Object.assign(new Error("simulated: no such file"), { code: "ENOENT" })
          this.disk.delete(from)
          this.disk.set(to, text)
        }),
      resolve: (target) => effect(`files.resolve ${target}`, () => this.links.get(target) ?? target),
    }
  }

  private emit(event: Record<string, unknown>) {
    this.listeners.forEach((listener) =>
      listener({ id: `evt_${++this.stamp}`, created: this.now, ...event } as EventSubscribeOutput),
    )
  }

  private push(sessionID: string, message: Record<string, unknown>) {
    this.messages.get(sessionID)!.push({ time: { created: this.now }, ...message } as SessionMessageInfo)
  }

  /** One turn on the server; it goes on whatever happens to the listener. */
  private async run(sessionID: string, id: string, text: string) {
    const stopped = Promise.withResolvers<"stopped">()
    this.stops.set(sessionID, () => stopped.resolve("stopped"))
    if (this.gate) await this.gate
    this.queued.delete(id)
    this.push(sessionID, { id, type: "user", text })
    this.emit({ type: "session.execution.started", data: { sessionID } })
    this.emit({ type: "session.inbox.delivered", data: { sessionID, inboxID: id } })
    const outcome = await Promise.race([
      stopped.promise,
      this.turn({
        sessionID,
        id,
        text,
        ask: (request) =>
          new Promise((resolve) => {
            const asked = { id: `per_${++this.stamp}`, sessionID, ...request }
            this.open.set(asked.id, { request: asked, answer: resolve as (decision: never) => void })
            this.emit({ type: "permission.asked", data: asked })
          }),
        form: (title) =>
          new Promise((resolve) => {
            const form = { id: `frm_${++this.stamp}`, sessionID, title, done: resolve }
            this.forms.set(form.id, form)
            this.emit({ type: "form.created", data: { form: { id: form.id, sessionID, title, fields: [] } } })
          }),
      }).then((answer) => ({ answer })),
    ])
    if (outcome !== "stopped")
      this.push(sessionID, {
        id: `msg_a${++this.stamp}`,
        type: "assistant",
        agent: "build",
        model: { providerID: "test", id: "model" },
        content: [{ type: "text", text: outcome.answer }],
        finish: "stop",
      })
    this.push(sessionID, {
      id: `msg_i${++this.stamp}`,
      type: "idle",
      outcome: outcome === "stopped" ? "interrupted" : "succeeded",
    })
    this.active.delete(sessionID)
    this.emit({
      type: outcome === "stopped" ? "session.execution.interrupted" : "session.execution.succeeded",
      data: { sessionID, ...(outcome === "stopped" ? { reason: "user" } : {}) },
    })
    this.waiting.get(sessionID)?.forEach((resolve) => resolve())
    this.waiting.delete(sessionID)
  }

  private client(effect: <T>(call: string, run: () => T | Promise<T>) => Promise<T>): OpenCodeClient {
    const session = (sessionID: string) => {
      const found = this.sessions.get(sessionID)
      if (!found) throw { _tag: "SessionNotFoundError", sessionID, message: "Session not found" }
      return found
    }
    const location = { directory: this.settings.directory }
    const methods: Record<string, (request: never) => unknown> = {
      "session.create": (request: Partial<Session> & { id: string }) => {
        const existing = this.sessions.get(request.id)
        if (existing) return structuredClone(existing)
        const created = {
          cost: 0,
          projectID: "proj_1",
          time: { created: this.now, updated: this.now },
          location,
          ...request,
          permissions: request.permissions ?? [],
        } as unknown as Session
        this.sessions.set(request.id, created)
        this.messages.set(request.id, [])
        return structuredClone(created)
      },
      "session.get": (request: { sessionID: string }) => structuredClone(session(request.sessionID)),
      "session.update": (request: { sessionID: string; permissions?: Rule[]; title?: string }) => {
        const found = session(request.sessionID)
        if (request.permissions) found.permissions = structuredClone(request.permissions)
        if (request.title) found.title = request.title
      },
      "session.switchModel": (request: { sessionID: string; model: Session["model"] }) => {
        session(request.sessionID).model = request.model
      },
      "session.active": () => Object.fromEntries([...this.active].map((id) => [id, { type: "running" }])),
      "session.prompt": (request: { sessionID: string; id: string; text: string }) => {
        const found = session(request.sessionID)
        const item = {
          id: request.id,
          sessionID: request.sessionID,
          type: "user",
          delivery: "steer",
          payload: { text: request.text },
          time: { created: this.now },
        }
        if (this.prompts.some((prompt) => prompt.id === request.id)) return item
        this.prompts.push({
          sessionID: request.sessionID,
          id: request.id,
          text: request.text,
          permissions: structuredClone(found.permissions),
          model: found.model ? `${found.model.providerID}/${found.model.id}` : "",
        })
        this.queued.set(request.id, { sessionID: request.sessionID, id: request.id })
        this.active.add(request.sessionID)
        setImmediate(() => void this.run(request.sessionID, request.id, request.text))
        return item
      },
      "session.interrupt": (request: { sessionID: string }) => {
        this.interrupted.push(request.sessionID)
        this.stops.get(request.sessionID)?.()
        return { interrupted: this.active.has(request.sessionID) }
      },
      "session.inbox.list": (request: { sessionID: string }) =>
        [...this.queued.values()].filter((item) => item.sessionID === request.sessionID),
      "session.inbox.cancel": () => undefined,
      "session.message.get": (request: { sessionID: string; messageID: string }) => {
        session(request.sessionID)
        const found = this.messages.get(request.sessionID)!.find((message) => message.id === request.messageID)
        if (!found) throw { _tag: "MessageNotFoundError", messageID: request.messageID, message: "Message not found" }
        return structuredClone(found)
      },
      "session.form.list": (request: { sessionID: string }) =>
        [...this.forms.values()]
          .filter((form) => form.sessionID === request.sessionID)
          .map(({ done: _, ...form }) => form),
      "session.form.cancel": (request: { formID: string }) => {
        this.cancelledForms.push(request.formID)
        this.forms.get(request.formID)?.done()
        this.forms.delete(request.formID)
      },
      "message.list": (request: { sessionID: string; order?: "asc" | "desc"; type?: string; limit?: number }) => {
        session(request.sessionID)
        const all = this.messages.get(request.sessionID)!.filter((item) => !request.type || item.type === request.type)
        const data = request.order === "asc" ? [...all] : all.toReversed()
        return { data: structuredClone(data.slice(0, request.limit)), cursor: { next: null, previous: null } }
      },
      "permission.request.list": () => ({ location, data: [...this.open.values()].map((item) => item.request) }),
      "permission.list": (request: { sessionID: string }) =>
        [...this.open.values()].map((item) => item.request).filter((item) => item.sessionID === request.sessionID),
      "permission.reply": (request: { requestID: string; decision: string }) => {
        this.replies.push({ requestID: request.requestID, decision: request.decision })
        this.open.get(request.requestID)?.answer(request.decision as never)
        this.open.delete(request.requestID)
      },
      "mcp.list": () => ({
        location,
        data: this.servers.map((item) => ({ name: item.server, status: { status: "connected" } })),
      }),
      "experimental.mcp.add": (request: { server: string; config: Record<string, unknown> }) => {
        this.servers.push({ server: request.server, config: request.config })
      },
      "experimental.job.list": () => [],
      "experimental.job.cancel": () => undefined,
      "shell.remove": () => undefined,
      "experimental.session.wait": (request: { sessionID: string }) => {
        session(request.sessionID)
        if (!this.active.has(request.sessionID)) return
        return new Promise<void>((resolve) => {
          const waiting = this.waiting.get(request.sessionID) ?? new Set()
          this.waiting.set(request.sessionID, waiting.add(resolve))
        })
      },
      "experimental.session.export": (request: { sessionID: string }) =>
        structuredClone({ info: session(request.sessionID), messages: this.messages.get(request.sessionID)! }),
    }
    const node = (path: string): unknown =>
      new Proxy(() => {}, {
        // Not a promise: `await client` must not call into the simulator.
        get: (_, key) => (typeof key === "symbol" || key === "then" ? undefined : node(path ? `${path}.${key}` : key)),
        apply: (_, __, [request, options]) => {
          if (path === "event.subscribe") return this.subscribe(effect, options?.signal ?? request?.signal)
          const method = methods[path]
          if (!method) throw new Error(`The simulated server has no ${path}`)
          return effect(path, () => method((request ?? {}) as never))
        },
      })
    return node("") as OpenCodeClient
  }

  private async *subscribe(
    effect: <T>(call: string, run: () => T | Promise<T>) => Promise<T>,
    signal?: AbortSignal,
  ): AsyncGenerator<EventSubscribeOutput, void, unknown> {
    const queue = [{ id: "evt_connected", type: "server.connected", data: {} } as EventSubscribeOutput]
    const wake = { run: () => {} }
    const listener = (event: EventSubscribeOutput) => {
      queue.push(event)
      wake.run()
    }
    await effect("event.subscribe", () => void this.listeners.add(listener))
    signal?.addEventListener("abort", () => wake.run())
    try {
      while (!signal?.aborted) {
        const event = queue.shift()
        if (event) yield event
        else
          await new Promise<void>((resolve) => {
            wake.run = resolve
          })
      }
    } finally {
      this.listeners.delete(listener)
    }
  }
}
