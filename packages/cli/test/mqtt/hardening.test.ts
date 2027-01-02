import { describe, expect, test } from "bun:test"
import net from "node:net"
import path from "node:path"
import { parse as parseSettings, type Settings } from "../../src/mqtt/settings"
import { isValidStore } from "../../src/mqtt/state"
import { evaluate } from "../../src/mqtt/message"
import { requireLoopback } from "../../src/mqtt/server"
import { listen } from "../../src/mqtt/socket"
import { tmpdir } from "../fixture/tmpdir"
import { COORDINATOR, OTHER_COORDINATOR, order, peer, settings, STATE, World } from "./world"

const TABLE = `${STATE}/jobs.json`
const NOW = Date.parse("2026-01-05T17:00:00Z")

async function started(overrides: Partial<Settings> = {}) {
  const world = new World(settings(overrides))
  const daemon = world.boot()
  await world.settle(daemon.start())
  return { world, daemon }
}

describe("hardening: replayed orders and hostile identifiers", () => {
  test("a malformed message with an unsafe or missing id does not pollute seen in jobs.json", async () => {
    const { world, daemon } = await started()
    world.inbox.push(
      { ...order("bad"), id: undefined as never },
      order("../../escape"),
      order("__proto__"),
      order("good"),
    )
    await world.pass(daemon)
    expect(world.runs("good")).toHaveLength(1)
    const saved = JSON.parse(world.disk.get(TABLE)!) as { seen: unknown[] }
    expect(saved.seen).toEqual(["good"])
  })

  test("an order whose id is already in pending is never replayed even if missing from seen", async () => {
    const { world } = await started()
    world.disk.set(
      TABLE,
      JSON.stringify({
        v: 1,
        jobs: [],
        pending: [{ id: "held-1", thread: "thread-1", reason: "busy" }],
        orders: {},
        seen: [],
        outbox: [],
      }),
    )
    const next = world.boot()
    await world.settle(next.start())
    await world.deliver(next, order("held-1"))
    expect(world.runs("held-1")).toHaveLength(0)
    expect(world.sessions.size).toBe(0)
  })

  test("__proto__ is rejected as an unsafe message id", () => {
    expect(evaluate(order("__proto__"), settings())).toMatchObject({ type: "ignore" })
  })
})

describe("hardening: missing or expired signatures", () => {
  test("an order whose ordre expiration timestamp is in the past is ignored and never downgraded to data", () => {
    const cfg = settings({ peers: [COORDINATOR] })
    const expiredA = order("exp-1", {
      ordre: {
        signe: true,
        valide: true,
        signe_par: COORDINATOR,
        coordinateur: true,
        expire_a: "2026-01-05T16:59:59Z",
      } as never,
    })
    const expiredB = order("exp-2", {
      ordre: {
        signe: true,
        valide: true,
        signe_par: COORDINATOR,
        coordinateur: true,
        expires_at: "2026-01-05T17:00:00Z",
      } as never,
    })
    const expiredC = order("exp-3", {
      ordre: { signe: true, valide: true, signe_par: COORDINATOR, coordinateur: true, expire: "not-a-date" } as never,
    })
    const fresh = order("ok-1", {
      ordre: {
        signe: true,
        valide: true,
        signe_par: COORDINATOR,
        coordinateur: true,
        expire_a: "2026-01-05T17:05:00Z",
      } as never,
    })
    expect(evaluate(expiredA, cfg, NOW)).toMatchObject({ type: "ignore" })
    expect(evaluate(expiredB, cfg, NOW)).toMatchObject({ type: "ignore" })
    expect(evaluate(expiredC, cfg, NOW)).toMatchObject({ type: "ignore" })
    expect(evaluate(fresh, cfg, NOW)).toMatchObject({ type: "order" })
  })

  test("the daemon ignores an order expired before delivery according to its clock", async () => {
    const { world, daemon } = await started()
    world.now = Date.parse("2026-01-05T18:00:00Z")
    await world.deliver(
      daemon,
      order("stale", {
        ordre: {
          signe: true,
          valide: true,
          signe_par: COORDINATOR,
          coordinateur: true,
          expire_a: "2026-01-05T17:30:00Z",
        } as never,
      }),
    )
    expect(world.runs("stale")).toHaveLength(0)
    expect(world.sessions.size).toBe(0)
  })

  test("a peer message with an ordre block missing signe_par is ignored", () => {
    const msg = peer("p-nosigner", {
      ordre: { signe: true, valide: true, signe_par: null, coordinateur: false, raison: "ok" },
    })
    expect(evaluate(msg, settings(), NOW)).toMatchObject({ type: "ignore" })
  })
})

describe("hardening: IPv6 loopback and control socket limits", () => {
  test.each([
    "http://[::1]:4096",
    "http://[0:0:0:0:0:0:0:1]:4096",
    "http://[::ffff:127.0.0.1]:4096",
    "http://[::ffff:127.8.0.1]:4096",
    "http://localhost.:4096",
  ])("accepts loopback URL %s", (url) => {
    expect(() => requireLoopback(url)).not.toThrow()
  })

  test.each([
    "http://[::]:4096",
    "http://[0:0:0:0:0:0:0:0]:4096",
    "http://[fe80::1]:4096",
    "http://[::ffff:192.0.2.1]:4096",
    "http://[::ffff:0.0.0.0]:4096",
  ])("refuses non-loopback IPv6 URL %s", (url) => {
    expect(() => requireLoopback(url)).toThrow()
  })

  test("reaches a real IPv6 loopback HTTP server validated by requireLoopback", async () => {
    const server = Bun.serve({
      hostname: "::1",
      port: 0,
      fetch: () => Response.json({ ok: true }),
    })
    try {
      const url = `http://[::1]:${server.port}`
      expect(() => requireLoopback(url)).not.toThrow()
      const res = await fetch(url)
      expect(await res.json()).toEqual({ ok: true })
    } finally {
      server.stop(true)
    }
  })

  test.skipIf(process.platform === "win32")("control socket rejects an oversized request line", async () => {
    await using directory = await tmpdir()
    const file = path.join(directory.path, "control.sock")
    let handled = 0
    const listener = await listen(
      file,
      async () => {
        handled++
        return { ok: true }
      },
      { request: true },
    )
    try {
      const closed = await new Promise<boolean>((resolve) => {
        const client = net.createConnection(file)
        client.once("connect", () => {
          client.write(`${JSON.stringify({ release: "x".repeat(80 * 1024) })}\n`)
        })
        client.once("close", () => resolve(true))
        client.once("error", () => resolve(true))
        setTimeout(() => {
          client.destroy()
          resolve(false)
        }, 2_000)
      })
      expect(closed).toBe(true)
      expect(handled).toBe(0)
    } finally {
      await listener.close()
    }
  })
})

describe("hardening: bus disconnected then reconnected", () => {
  test("a broker error on peek marks bus.connected false until peek succeeds again", async () => {
    const { world, daemon } = await started()
    expect(await world.settle(daemon.receive())).toBe(true)
    expect(await world.settle(daemon.status())).toMatchObject({ bus: { connected: true } })

    let brokerDown = true
    world.refuse = (call) => {
      if (brokerDown && call === "hub.peek") throw new Error("not connected to broker")
    }
    expect(await world.settle(daemon.receive())).toBe(false)
    expect(await world.settle(daemon.status())).toMatchObject({ bus: { connected: false } })

    brokerDown = false
    expect(await world.settle(daemon.receive())).toBe(true)
    expect(await world.settle(daemon.status())).toMatchObject({ bus: { connected: true } })
  })

  test("a reply delayed during a broker outage is flushed immediately when the bus reconnects", async () => {
    const { world, daemon } = await started()
    let brokerDown = false
    world.turn = async () => {
      brokerDown = true
      return "done during outage"
    }
    world.refuse = (call) => {
      if (brokerDown && (call === "hub.send" || call === "hub.peek")) {
        throw new Error("not connected to broker")
      }
    }
    world.inbox.push(order("a"))
    await world.pass(daemon)
    expect(world.answers("a")).toEqual([])
    // Next receive sees the broker is down on peek as well.
    expect(await world.settle(daemon.receive())).toBe(false)
    expect(await world.settle(daemon.status())).toMatchObject({ bus: { connected: false, outbox: 1 } })

    // Broker comes back immediately (without advancing the clock past the 30s outbox backoff).
    brokerDown = false
    expect(await world.settle(daemon.receive())).toBe(true)
    expect(world.answers("a")).toMatchObject([{ text: "done during outage", data: { ok: true } }])
  })
})

describe("hardening: two orders on the same thread or shared session", () => {
  test("a rejected order on a held thread keeps its state held", async () => {
    const { world, daemon } = await started({ maxTurns: 1 })
    await world.deliver(daemon, order("a"))
    // Put thread-1 in held state via relay_export failure.
    world.refuse = (call) => {
      if (call === "experimental.session.export") throw new Error("export failed")
    }
    await world.deliver(daemon, order("b"))
    world.refuse = undefined
    expect(await world.settle(daemon.status())).toMatchObject({ jobs: [{ thread: "thread-1", state: "held" }] })

    // Another coordinator's order on the held thread must be rejected without resetting state to idle.
    await world.deliver(daemon, order("c", {}, OTHER_COORDINATOR))
    expect(world.answers("c")).toMatchObject([{ data: { ok: false, reason: "thread_owned_by_other" } }])
    expect(await world.settle(daemon.status())).toMatchObject({ jobs: [{ thread: "thread-1", state: "held" }] })

    // Same for an order with a symlink cwd outside allowed directories.
    world.links.set("/work/escape", "/etc")
    await world.deliver(daemon, order("d", { data: { cwd: "/work/escape" } }))
    expect(world.answers("d")).toMatchObject([{ data: { ok: false, reason: "invalid_order" } }])
    expect(await world.settle(daemon.status())).toMatchObject({ jobs: [{ thread: "thread-1", state: "held" }] })
  })

  test("two orders on different threads targeting the same session do not run concurrently", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("seed"))
    const sharedSession = world.prompts[0]!.sessionID

    let inFlight = 0
    let maxInFlight = 0
    world.turn = async () => {
      inFlight++
      maxInFlight = Math.max(maxInFlight, inFlight)
      for (let i = 0; i < 20; i++) await new Promise<void>((resolve) => setImmediate(resolve))
      inFlight--
      return "ok"
    }
    world.inbox.push(
      order("t1", { thread: "thread-1", data: { mode: "auto", conversation: sharedSession } }),
      order("t2", { thread: "thread-2", data: { mode: "plan", conversation: sharedSession } }),
    )
    await world.pass(daemon)
    expect(world.runs("t1")).toHaveLength(1)
    expect(world.runs("t2")).toHaveLength(1)
    expect(maxInFlight).toBe(1)
  })

  test("a peer message that waited for a busy session restores the job state to idle", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a"))
    const sessionID = world.prompts[0]!.sessionID
    world.active.add(sessionID)
    let polls = 0
    const origRefuse = world.refuse
    world.refuse = (call) => {
      if (call === "session.active" && ++polls >= 2) world.active.delete(sessionID)
      origRefuse?.(call)
    }
    await world.deliver(daemon, peer("p1"))
    expect(await world.settle(daemon.status())).toMatchObject({ jobs: [{ thread: "thread-1", state: "idle" }] })
  })
})

describe("hardening: stop or session loss during a running job", () => {
  test("closing the daemon during a running turn leaves the server turn running and resumes on restart", async () => {
    const { world, daemon } = await started()
    const finish = Promise.withResolvers<string>()
    world.turn = () => finish.promise
    world.inbox.push(order("running-1"))
    await world.settle(daemon.receive())
    for (let i = 0; i < 200 && world.prompts.length === 0; i++) {
      await new Promise<void>((resolve) => setImmediate(resolve))
    }
    expect(world.prompts).toHaveLength(1)

    // Graceful close stops local watchers and hub without interrupting the server turn.
    await daemon.close()
    expect(world.interrupted).toEqual([])

    // Turn finishes while daemon is stopped; restarted daemon picks up the result once.
    finish.resolve("completed after stop")
    while (world.active.size > 0) await new Promise<void>((resolve) => setImmediate(resolve))
    const restarted = world.boot()
    await world.settle(restarted.start())
    await world.pass(restarted)
    expect(world.answers("running-1")).toMatchObject([{ text: "completed after stop", data: { ok: true } }])
    expect(world.runs("running-1")).toHaveLength(1)
  })

  test("deleting the session while a turn is running settles promptly as session_missing instead of timing out", async () => {
    const { world, daemon } = await started()
    world.turn = () => new Promise<string>(() => {})
    world.inbox.push(order("vanish", { data: { timeout_s: 300 } }))
    await world.settle(daemon.receive())
    for (let i = 0; i < 200 && world.prompts.length === 0; i++) {
      await new Promise<void>((resolve) => setImmediate(resolve))
    }
    expect(world.prompts).toHaveLength(1)
    const before = world.now
    // Session disappears from server mid-turn.
    world.sessions.clear()
    await world.settle(daemon.idle())
    expect(world.now - before).toBeLessThan(30_000)
    expect(world.answers("vanish")).toMatchObject([
      { data: { ok: false, reason: "session_missing", mis_en_attente: true } },
    ])
  })
})

describe("hardening: truncated or corrupted state file", () => {
  test.each([
    ["null order entry", { v: 1, jobs: [], pending: [], orders: { o1: null }, seen: [], outbox: [] }],
    ["null job entry", { v: 1, jobs: [null], pending: [], orders: {}, seen: [], outbox: [] }],
    ["null outbox entry", { v: 1, jobs: [], pending: [], orders: {}, seen: [], outbox: [null] }],
    ["non-string seen entry", { v: 1, jobs: [], pending: [], orders: {}, seen: [123], outbox: [] }],
    ["malformed pending entry", { v: 1, jobs: [], pending: [{ id: 42 }], orders: {}, seen: [], outbox: [] }],
    [
      "malformed staleWriteSessions entry",
      { v: 1, jobs: [], pending: [], orders: {}, seen: [], outbox: [], staleWriteSessions: [{ sessionID: 1 }] },
    ],
  ])("damaged state table (%s) is set aside cleanly without throwing TypeError", async (_, corrupt) => {
    const { world } = await started()
    const raw = JSON.stringify(corrupt)
    world.disk.set(TABLE, raw)
    expect(isValidStore(corrupt)).toBe(false)

    const next = world.boot()
    await world.settle(next.start())
    await world.deliver(next, order("fresh"))
    expect(world.runs("fresh")).toHaveLength(1)
    expect(world.alerts()).toHaveLength(1)
    expect([...world.disk].filter(([file, text]) => file !== TABLE && text === raw)).toHaveLength(1)
  })

  test("two truncated state files at the same timestamp keep distinct backups", async () => {
    const { world } = await started()
    world.disk.set(TABLE, "")
    const first = world.boot()
    await world.settle(first.start())

    world.disk.set(TABLE, '{"v":1,"jobs":[')
    const second = world.boot()
    await world.settle(second.start())

    const backups = [...world.disk.entries()].filter(([file]) => file.startsWith(`${STATE}/jobs.corrupt-`))
    expect(backups).toHaveLength(2)
    expect(backups.map(([, text]) => text).sort()).toEqual(["", '{"v":1,"jobs":['])
  })
})

describe("hardening: paths outside allowed directories", () => {
  test("continuing an existing thread whose session directory is no longer allowed is refused, even in auto mode", async () => {
    const cfg = settings({ directory: "/work-a", directories: ["/work-a", "/work-b"] })
    const world = new World(cfg)
    const daemon = world.boot()
    await world.settle(daemon.start())

    // Turn 1 opens a session in /work-b/sub (inside allowed root /work-b).
    await world.deliver(daemon, order("a", { data: { cwd: "/work-b/sub" } }))
    expect(world.runs("a")).toHaveLength(1)

    // /work-b/sub is later retargeted outside allowed roots via symlink.
    world.links.set("/work-b/sub", "/etc")
    await world.deliver(daemon, order("b", { data: { mode: "auto" } }))
    expect(world.runs("b")).toHaveLength(0)
    expect(world.answers("b")).toMatchObject([{ data: { ok: false, reason: "invalid_order" } }])

    // Peer messages on the same thread must not wake the forbidden-directory session either.
    await world.deliver(daemon, peer("p-out"))
    expect(world.prompts).toHaveLength(1)
    expect(world.sent.some((item) => item.data?.kind === "peer_held" && item.data?.message_id === "p-out")).toBe(true)
  })

  test("continuing a thread opened in a secondary directory keeps that session directory", async () => {
    const cfg = settings({ directory: "/work-a", directories: ["/work-a", "/work-b"] })
    const world = new World(cfg)
    const daemon = world.boot()
    await world.settle(daemon.start())

    await world.deliver(daemon, order("a", { data: { cwd: "/work-b" } }))
    let observedOrderDir: string | undefined
    world.turn = async () => {
      const saved = JSON.parse(world.disk.get(TABLE)!) as { orders: Record<string, { directory?: string }> }
      observedOrderDir = saved.orders["b"]?.directory
      return "ok"
    }
    await world.deliver(daemon, order("b"))
    expect(observedOrderDir).toBe("/work-b")
  })

  test.each([
    ["directory", { model: "test/model", directory: "/work/../etc" }],
    ["directories", { model: "test/model", directory: "/work", directories: ["/work", "/work/../etc"] }],
    [
      "write.externalDirectories",
      { model: "test/model", directory: "/work", write: { externalDirectories: ["/tmp/../etc"] } },
    ],
  ])("settings.parse rejects .. traversal in %s", (field, user) => {
    expect(() => parseSettings({ user, hostname: "box", timezone: "UTC" })).toThrow(
      new RegExp(field.replace(".", "\\.")),
    )
  })
})
