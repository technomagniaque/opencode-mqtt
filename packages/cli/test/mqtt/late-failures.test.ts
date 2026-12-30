import { describe, expect, test } from "bun:test"
import { readOnly } from "../../src/mqtt/permissions"
import { order, peer, settings, STATE, World } from "./world"

const MINUTE = 60_000

async function started() {
  const world = new World(settings())
  const daemon = world.boot()
  await world.settle(daemon.start())
  return { world, daemon }
}

describe("late failure edge cases", () => {
  test("a peer message whose note file cannot be written preserves its text and writes it once disk recovers", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a"))

    const payload = "precious peer payload that must survive"
    world.refuse = (call) => {
      if (call.startsWith(`files.write ${STATE}/peers/`)) {
        throw Object.assign(new Error("permission denied"), { code: "EACCES" })
      }
    }
    world.inbox.push(peer("p-lost", { text: payload }))
    for (let round = 0; round < 16; round++) {
      await world.pass(daemon)
      world.now += MINUTE
    }

    const reported = world.sent.some((item) => item.to === "claude@lead" && item.text.includes("p-lost"))
    expect(reported).toBe(true)
    expect(world.sent.some((item) => item.text.includes(payload))).toBe(false)
    expect([...world.disk.values()].some((text) => text.includes(payload))).toBe(true)

    // Once disk writes succeed again, the preserved peer payload is written to its note file.
    world.refuse = undefined
    await world.pass(daemon)
    expect(world.disk.get(`${STATE}/peers/p-lost/note.txt`)).toContain(payload)
  })

  test("an auto turn timing out while the server is down is restored to read-only once the server returns", async () => {
    const { world, daemon } = await started()
    let serverDown = false
    world.turn = () => new Promise<string>(() => {})
    world.refuse = (call) => {
      if (!serverDown) return
      if (
        call === "session.interrupt" ||
        call === "experimental.session.wait" ||
        call === "experimental.job.list" ||
        call === "session.update"
      ) {
        throw Object.assign(new Error("connection refused"), { code: "ECONNREFUSED" })
      }
    }

    world.inbox.push(order("a", { data: { mode: "auto", timeout_s: 10 } }))
    await world.settle(daemon.receive())
    for (let round = 0; round < 200 && world.prompts.length === 0; round++) {
      await new Promise<void>((resolve) => setImmediate(resolve))
    }
    expect(world.prompts).toHaveLength(1)
    const sessionID = world.prompts[0]!.sessionID

    // Server dies before timeout cleanup runs.
    serverDown = true
    await world.settle(daemon.idle())
    expect(world.answers("a")).toMatchObject([{ data: { ok: false, reason: "timeout" } }])
    expect(world.sessions.get(sessionID)!.permissions).toContainEqual({ action: "*", resource: "*", effect: "allow" })

    // Server comes back; next pass restores read-only permissions even without another order.
    serverDown = false
    await world.pass(daemon)
    expect(world.sessions.get(sessionID)!.permissions).toEqual(readOnly({ folders: [], controller: false }))
  })

  test("an order already sent whose server stays away past the deadline never reports open_failed", async () => {
    const { world, daemon } = await started()
    const hold = Promise.withResolvers<string>()
    world.turn = () => hold.promise
    world.inbox.push(order("a"))
    await world.settle(daemon.receive())
    for (let round = 0; round < 200 && world.prompts.length === 0; round++) {
      await new Promise<void>((resolve) => setImmediate(resolve))
    }
    expect(world.prompts).toHaveLength(1)

    // Listener restarts while the server stays unreachable for more than 15 minutes.
    const next = world.boot()
    world.refuse = (call) => {
      if (call === "client.open") throw Object.assign(new Error("connection refused"), { code: "ECONNREFUSED" })
    }
    await world.settle(next.start())
    for (let round = 0; round < 20; round++) {
      await world.pass(next)
      world.now += MINUTE
    }

    const answers = world.answers("a")
    expect(answers).toHaveLength(1)
    expect(answers[0]!.data.ok).toBe(false)
    expect(answers[0]!.data.mis_en_attente).toBe(true)
    expect(["interrupted", "failed"]).toContain(answers[0]!.data.reason as string)
    expect(answers[0]!.data.reason).not.toBe("open_failed")
  })

  test("restoreStaleWriteSessions never revokes write access while a new auto order is running on the same Session", async () => {
    const { world, daemon } = await started()
    let failRestore = false
    let turnHandler: (() => Promise<string>) | undefined
    world.turn = () => (turnHandler ? turnHandler() : Promise.resolve("ok"))

    // Step 1: auto turn times out while the server fails the read-only restore, leaving the Session in staleWriteSessions.
    turnHandler = () => new Promise<string>(() => {})
    world.refuse = (call) => {
      if (failRestore && call === "session.update") {
        throw Object.assign(new Error("connection refused"), { code: "ECONNREFUSED" })
      }
    }
    world.inbox.push(order("a", { data: { mode: "auto", timeout_s: 10 } }))
    await world.settle(daemon.receive())
    for (let round = 0; round < 200 && world.prompts.length === 0; round++) {
      await new Promise<void>((resolve) => setImmediate(resolve))
    }
    const sessionID = world.prompts[0]!.sessionID
    failRestore = true
    await world.settle(daemon.idle())

    // Step 2: restore fails once on the next receive, then order b starts an active auto turn on the same Session.
    let rejectNextUpdate = true
    world.refuse = (call) => {
      if (call === "session.update" && rejectNextUpdate) {
        rejectNextUpdate = false
        throw Object.assign(new Error("temporary glitch"), { code: "ECONNRESET" })
      }
    }
    const releaseTurnB = Promise.withResolvers<string>()
    turnHandler = () => releaseTurnB.promise
    world.inbox.push(order("b", { data: { mode: "auto" } }))
    await world.settle(daemon.receive())
    for (let round = 0; round < 200 && world.prompts.length < 2; round++) {
      await new Promise<void>((resolve) => setImmediate(resolve))
    }
    expect(world.prompts).toHaveLength(2)
    expect(world.prompts[1]!.sessionID).toBe(sessionID)

    // Step 3: while order b is mid-turn, another receive() runs restoreStaleWriteSessions().
    await world.settle(daemon.receive())
    expect(world.sessions.get(sessionID)!.permissions).toContainEqual({ action: "*", resource: "*", effect: "allow" })

    releaseTurnB.resolve("done b")
    await world.settle(daemon.idle())
    expect(world.answers("b")).toMatchObject([{ data: { ok: true } }])
    expect(world.sessions.get(sessionID)!.permissions).toEqual(readOnly({ folders: [], controller: false }))
  })
})
