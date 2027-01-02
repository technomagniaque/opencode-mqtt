import type { Message } from "./message"

export interface Hub {
  /** Oldest unread message, left in place. Waits up to `wait` seconds for one. */
  peek(wait?: number): Promise<Message | undefined>
  /** Removes and returns the oldest unread message. */
  take(): Promise<Message | undefined>
  send(message: { to: string; text: string; thread?: string; data?: Record<string, unknown> }): Promise<void>
  close(): Promise<void>
}

/** The relay is gone: open another one. */
export class HubClosed extends Error {}

type PendingCall = {
  resolve: (value: unknown) => void
  reject: (error: Error) => void
  timer?: ReturnType<typeof setTimeout>
}

type RpcResponse = {
  id?: unknown
  result?: unknown
  error?: { message?: unknown }
}

type ToolResult = {
  isError?: boolean
  content?: Array<{ type?: string; text?: string }>
}

const DEFAULT_TIMEOUT_MS = 30_000
const PROTOCOL_VERSION = "2024-11-05"

function buildEnvironment(overrides: Record<string, string | undefined>): Record<string, string> {
  const env: Record<string, string> = {}
  for (const [key, value] of Object.entries({ ...process.env, ...overrides })) {
    if (value !== undefined) env[key] = value
  }
  return env
}

function parseInboxMessage(raw: unknown): Message | undefined {
  if (typeof raw !== "object" || raw === null) return undefined
  const payload = raw as ToolResult
  const text = payload.content?.[0]?.text
  if (payload.isError) throw new Error(text || "Hub rejected inbox request")
  if (typeof text !== "string") return undefined
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch {
    throw new Error("Hub returned invalid inbox payload")
  }
  if (typeof parsed !== "object" || parsed === null || !("messages" in parsed)) return undefined
  const messages = parsed.messages
  if (!Array.isArray(messages) || messages.length === 0) return undefined
  return messages[0] as Message
}

/** Starts the relay and speaks JSON-RPC to it, one message per line. */
export async function connect(input: {
  command: string[]
  environment: Record<string, string | undefined>
}): Promise<Hub> {
  if (input.command.length === 0) throw new HubClosed("Hub relay command is empty")

  let child: ReturnType<typeof Bun.spawn<"pipe", "pipe", "pipe">>
  try {
    child = Bun.spawn(input.command, {
      stdin: "pipe",
      stdout: "pipe",
      stderr: "pipe",
      env: buildEnvironment(input.environment),
    })
  } catch {
    throw new HubClosed("Failed to start hub relay")
  }

  let closed = false
  let nextId = 1
  const pending = new Map<number, PendingCall>()
  let writeChain = Promise.resolve()

  const failAll = (reason: string) => {
    if (closed) return
    closed = true
    const error = new HubClosed(reason)
    for (const [id, call] of pending) {
      pending.delete(id)
      if (call.timer) clearTimeout(call.timer)
      call.reject(error)
    }
  }

  const handleLine = (line: string) => {
    const trimmed = line.trim()
    if (!trimmed) return
    let parsed: RpcResponse
    try {
      parsed = JSON.parse(trimmed) as RpcResponse
    } catch {
      return
    }
    if (typeof parsed.id !== "number") return
    const call = pending.get(parsed.id)
    if (!call) return
    pending.delete(parsed.id)
    if (call.timer) clearTimeout(call.timer)
    if (parsed.error) {
      const msg = typeof parsed.error.message === "string" ? parsed.error.message : "Hub RPC error"
      call.reject(new Error(msg))
      return
    }
    call.resolve(parsed.result)
  }

  const readLoop = (async () => {
    const reader = child.stdout.getReader()
    const decoder = new TextDecoder()
    let buffer = ""
    try {
      while (true) {
        const { done, value } = await reader.read()
        if (done) break
        buffer += decoder.decode(value, { stream: true })
        while (true) {
          const newline = buffer.indexOf("\n")
          if (newline === -1) break
          const line = buffer.slice(0, newline)
          buffer = buffer.slice(newline + 1)
          handleLine(line)
        }
      }
      buffer += decoder.decode()
      if (buffer.length > 0) handleLine(buffer)
    } catch {
      // Fall through to failAll.
    } finally {
      reader.releaseLock()
      failAll("Hub relay stream closed")
    }
  })()

  // Drain stderr without echoing content that might carry sensitive details.
  const drainStderr = (async () => {
    const reader = child.stderr.getReader()
    try {
      while (!(await reader.read()).done) {
        // intentionally discarded
      }
    } catch {
      // ignore
    } finally {
      reader.releaseLock()
    }
  })()

  void child.exited.then((code) => {
    failAll(`Hub relay exited (${code})`)
  })

  const writeMessage = (payload: Record<string, unknown>): Promise<void> => {
    if (closed) return Promise.reject(new HubClosed("Hub relay is closed"))
    const line = `${JSON.stringify(payload)}\n`
    const run = writeChain.then(async () => {
      if (closed) throw new HubClosed("Hub relay is closed")
      try {
        await child.stdin.write(line)
        await child.stdin.flush()
      } catch {
        failAll("Hub relay write failed")
        throw new HubClosed("Hub relay write failed")
      }
    })
    writeChain = run.catch(() => {})
    return run
  }

  const request = (
    method: string,
    params: Record<string, unknown>,
    timeoutMs = DEFAULT_TIMEOUT_MS,
  ): Promise<unknown> => {
    if (closed) return Promise.reject(new HubClosed("Hub relay is closed"))
    const id = nextId++
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(id)
        reject(new HubClosed("Hub relay timed out"))
      }, timeoutMs)
      pending.set(id, { resolve, reject, timer })
      void writeMessage({ jsonrpc: "2.0", id, method, params }).catch((error: unknown) => {
        const call = pending.get(id)
        if (!call) return
        pending.delete(id)
        if (call.timer) clearTimeout(call.timer)
        call.reject(error instanceof Error ? error : new HubClosed("Hub relay write failed"))
      })
    })
  }

  const close = async () => {
    failAll("Hub relay closed")
    try {
      child.stdin.end()
    } catch {
      // ignore
    }
    try {
      child.kill()
    } catch {
      // ignore
    }
    await Promise.race([
      Promise.allSettled([child.exited, readLoop, drainStderr]),
      new Promise<void>((resolve) => setTimeout(resolve, 2_000)),
    ])
  }

  try {
    await request("initialize", {
      protocolVersion: PROTOCOL_VERSION,
      capabilities: {},
      clientInfo: { name: "opencode-mqtt", version: "1.0.0" },
    })
    await writeMessage({ jsonrpc: "2.0", method: "notifications/initialized" })
  } catch (error) {
    await close()
    throw error instanceof HubClosed ? error : new HubClosed("Hub relay initialization failed")
  }

  const callTool = (name: string, args: Record<string, unknown>, timeoutMs = DEFAULT_TIMEOUT_MS) =>
    request("tools/call", { name, arguments: args }, timeoutMs)

  return {
    async peek(wait) {
      const args: Record<string, unknown> = { peek: true, limit: 1 }
      const timeoutMs = wait !== undefined ? (Math.max(wait, 0) + 30) * 1_000 : DEFAULT_TIMEOUT_MS
      if (wait !== undefined) args.wait_seconds = wait
      const result = await callTool("agent_inbox", args, timeoutMs)
      return parseInboxMessage(result)
    },

    async take() {
      const result = await callTool("agent_inbox", { limit: 1 })
      return parseInboxMessage(result)
    },

    async send(message) {
      const args: Record<string, unknown> = { to: message.to, text: message.text }
      if (message.thread !== undefined) args.thread = message.thread
      if (message.data !== undefined) args.data = message.data
      const result = (await callTool("agent_send", args)) as ToolResult | undefined
      if (result?.isError) {
        const reason = result.content?.[0]?.text ?? "Hub rejected message"
        throw new Error(reason)
      }
    },

    close,
  }
}
