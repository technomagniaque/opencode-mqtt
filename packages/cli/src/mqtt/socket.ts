import { chmod, lstat, mkdir, unlink } from "node:fs/promises"
import net from "node:net"
import path from "node:path"

export interface Listener {
  close(): Promise<void>
}

/** Another listener already answers on this socket. */
export class AlreadyRunning extends Error {}

function errorCode(error: unknown): string | undefined {
  return typeof error === "object" && error !== null && "code" in error && typeof error.code === "string"
    ? error.code
    : undefined
}

function probe(file: string): Promise<"alive" | "dead"> {
  return new Promise((resolve, reject) => {
    const client = net.createConnection(file)
    const done = (result: "alive" | "dead") => {
      client.removeAllListeners()
      client.destroy()
      resolve(result)
    }
    client.setTimeout(1_000, () => done("alive"))
    client.once("connect", () => done("alive"))
    client.once("error", (error) => {
      const code = errorCode(error)
      if (code === "ECONNREFUSED" || code === "ENOENT") {
        done("dead")
        return
      }
      client.removeAllListeners()
      client.destroy()
      reject(error)
    })
  })
}

const MAX_REQUEST_BYTES = 64 * 1024

function readRequest(socket: net.Socket): Promise<unknown> {
  return new Promise((resolve, reject) => {
    let received = Buffer.alloc(0)
    let settled = false
    const fail = (error: unknown) => {
      if (settled) return
      settled = true
      socket.setTimeout(0)
      socket.destroy()
      reject(error)
    }
    socket.setTimeout(2_000, () => fail(new Error("No request")))
    socket.once("close", () => fail(new Error("Closed before a request")))
    socket.on("data", (chunk) => {
      if (settled) return
      received = Buffer.concat([received, Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)])
      const newline = received.indexOf(0x0a)
      const length = newline === -1 ? received.length : newline
      if (length > MAX_REQUEST_BYTES) {
        fail(new Error("Request too long"))
        return
      }
      if (newline === -1) return
      settled = true
      socket.setTimeout(0)
      try {
        resolve(JSON.parse(received.subarray(0, newline).toString("utf8")))
      } catch (error) {
        reject(error)
      }
    })
  })
}

/**
 * Opens the listener's own Unix socket, 0600: one per account and machine, so it is also the lock. A socket nobody
 * answers on is a leftover and is replaced. Each connection gets one line of JSON; with `request`, it sends one first.
 */
export async function listen(
  file: string,
  answer: (request: unknown) => Promise<unknown>,
  options: { request?: boolean } = {},
): Promise<Listener> {
  await mkdir(path.dirname(file), { recursive: true, mode: 0o700 })

  const existing = await lstat(file).catch((error: unknown) => {
    if (errorCode(error) === "ENOENT") return undefined
    throw error
  })
  if (existing) {
    if (!existing.isSocket()) throw new Error("Socket path exists and is not a socket")
    const state = await probe(file)
    if (state === "alive") throw new AlreadyRunning("Another MQTT listener is already running")
    await unlink(file).catch((error: unknown) => {
      if (errorCode(error) !== "ENOENT") throw error
    })
  }

  const server = net.createServer((socket) => {
    socket.on("error", () => {})
    const request = options.request ? readRequest(socket) : Promise.resolve(undefined)
    void request.then(answer).then(
      (payload) => {
        if (!socket.destroyed) socket.end(`${JSON.stringify(payload)}\n`)
      },
      () => {
        if (!socket.destroyed) socket.end()
      },
    )
  })

  await new Promise<void>((resolve, reject) => {
    const onError = (error: Error) => {
      server.close()
      reject(error)
    }
    server.once("error", onError)
    server.listen(file, () => {
      server.off("error", onError)
      resolve()
    })
  })

  await chmod(file, 0o600).catch(async (error: unknown) => {
    server.close()
    await unlink(file).catch(() => {})
    throw error
  })

  let closed = false
  return {
    async close() {
      if (closed) return
      closed = true
      await new Promise<void>((resolve) => server.close(() => resolve()))
      await unlink(file).catch(() => {})
    },
  }
}

/** Asks the running listener, for its status when there is no `request`; `undefined` when nothing answers. */
export async function ask(file: string, request?: unknown): Promise<unknown> {
  return new Promise((resolve) => {
    const client = net.createConnection(file)
    const chunks: Buffer[] = []
    let settled = false
    const finish = (value: unknown) => {
      if (settled) return
      settled = true
      client.removeAllListeners()
      client.destroy()
      resolve(value)
    }
    client.setTimeout(2_000, () => finish(undefined))
    if (request !== undefined) client.write(`${JSON.stringify(request)}\n`)
    client.on("data", (chunk) => {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
      const newline = Buffer.concat(chunks).indexOf(0x0a)
      if (newline === -1) return
      const line = Buffer.concat(chunks).subarray(0, newline).toString("utf8")
      try {
        finish(JSON.parse(line))
      } catch {
        finish(undefined)
      }
    })
    client.once("end", () => {
      const line = Buffer.concat(chunks).toString("utf8").trim()
      if (!line) return finish(undefined)
      try {
        finish(JSON.parse(line))
      } catch {
        finish(undefined)
      }
    })
    client.once("error", () => finish(undefined))
  })
}
