import { describe, expect, test } from "bun:test"
import type { Settings } from "../../src/mqtt/settings"
import { readOnly } from "../../src/mqtt/permissions"
import { order, OTHER_COORDINATOR, peer, settings, World } from "./world"

const MINUTE = 60_000

async function started(overrides: Partial<Settings> = {}) {
  const world = new World(settings(overrides))
  const daemon = world.boot()
  await world.settle(daemon.start())
  return { world, daemon }
}

async function restarted(world: World) {
  const daemon = world.boot()
  await world.settle(daemon.start())
  return daemon
}

/** Lets the listener take what is waiting, without waiting for the turn it starts. */
async function begin(world: World, daemon: Awaited<ReturnType<typeof restarted>>, sessions = 1) {
  await world.settle(daemon.receive())
  for (let round = 0; round < 1_000 && world.prompts.length < sessions; round++)
    await new Promise<void>((resolve) => setImmediate(resolve))
  expect(world.prompts).toHaveLength(sessions)
}

describe("after a restart", () => {
  test("a turn that ended in time while the listener was down is answered with its result", async () => {
    const { world, daemon } = await started()
    const end = Promise.withResolvers<string>()
    world.turn = () => end.promise
    world.inbox.push(order("a"))
    await begin(world, daemon)
    const next = world.boot()
    end.resolve("all good")
    while (world.active.size > 0) await new Promise<void>((resolve) => setImmediate(resolve))
    world.now += 20 * MINUTE
    await world.settle(next.start())
    await world.pass(next)
    expect(world.answers("a")).toMatchObject([{ text: "all good", data: { ok: true } }])
    expect(world.interrupted).toEqual([])
  })

  test("a request already open in a child Session is rejected", async () => {
    const { world, daemon } = await started()
    const decision = Promise.withResolvers<string>()
    world.turn = () => decision.promise
    world.inbox.push(order("a"))
    await begin(world, daemon)
    const parent = world.sessions.get(world.prompts[0]!.sessionID)!
    const next = world.boot()
    world.sessions.set("ses_child", { ...parent, id: "ses_child", parentID: parent.id } as typeof parent)
    world.messages.set("ses_child", [])
    world.announce({ id: "per_child", sessionID: "ses_child", action: "shell", resources: ["ls"] }, decision.resolve)
    await world.settle(next.start())
    await world.pass(next)
    expect(world.replies).toEqual([{ requestID: "per_child", decision: "reject" }])
    expect(world.answers("a")).toMatchObject([{ text: "reject", data: { ok: true } }])
  })

  test("an order that never reached the server leaves its Session read-only", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a", { data: { mode: "auto" } }))
    const sessionID = world.prompts[0]!.sessionID
    world.refuse = (call) => {
      if (call !== "session.prompt") return
      world.boot()
      throw new Error("the listener died here")
    }
    world.inbox.push(order("b", { data: { mode: "auto" } }))
    void daemon.receive()
    for (let round = 0; round < 500; round++) await new Promise<void>((resolve) => setImmediate(resolve))
    world.refuse = undefined
    const next = await restarted(world)
    await world.pass(next)
    expect(world.answers("b")).toMatchObject([{ data: { ok: false, reason: "interrupted" } }])
    expect(world.sessions.get(sessionID)!.permissions).toEqual(readOnly({ folders: [], controller: false }))
  })

  test("a peer message whose turn never started is reported, not dropped", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a"))
    world.refuse = (call) => {
      if (call !== "session.prompt") return
      world.boot()
      throw new Error("the listener died here")
    }
    world.inbox.push(peer("note-7"))
    void daemon.receive()
    for (let round = 0; round < 500; round++) await new Promise<void>((resolve) => setImmediate(resolve))
    world.refuse = undefined
    const next = await restarted(world)
    await world.pass(next)
    const reported = world.sent.some((item) => item.to === "claude@lead" && item.text.includes("note-7"))
    expect(reported || world.prompts.length === 2).toBe(true)
  })
})

describe("a step that fails", () => {
  test("once: the next order on the thread does not overtake it", async () => {
    const { world, daemon } = await started()
    let failures = 1
    world.refuse = (call) => {
      if (call === "mcp.list" && failures-- > 0) throw new Error("simulated transport failure")
    }
    world.inbox.push(order("a"), order("b"))
    await world.recover(daemon)
    expect(world.prompts.map((item) => item.text)).toEqual(["task a", "task b"])
    expect(new Set(world.prompts.map((item) => item.sessionID)).size).toBe(1)
  })

  test("every time: the order is kept and its sender told, within the hour", async () => {
    const { world, daemon } = await started()
    world.refuse = (call) => {
      if (call === "session.switchModel") throw { _tag: "InvalidRequestError", message: "unknown model" }
    }
    world.inbox.push(order("a"))
    for (let round = 0; round < 60; round++) {
      await world.pass(daemon)
      world.now += MINUTE
    }
    expect(world.answers("a")).toMatchObject([{ data: { ok: false, mis_en_attente: true } }])
    expect(world.alerts()).toHaveLength(1)
  })

  test("a peer message for a Session that is gone is reported, and the next order goes on", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a"))
    world.sessions.clear()
    world.inbox.push(peer("note-7"), order("b"))
    for (let round = 0; round < 5; round++) {
      await world.pass(daemon)
      world.now += MINUTE
    }
    expect(world.answers("b")).toMatchObject([{ data: { reason: "session_missing" } }])
    expect(world.sent.some((item) => item.to === "claude@lead" && item.text.includes("note-7"))).toBe(true)
  })

  test("a message the hub will never accept does not stop the orders behind it", async () => {
    const { world, daemon } = await started()
    world.refuse = (call) => {
      if (call === "hub.send" && refusing) {
        refusing = false
        throw new Error("invalid address")
      }
    }
    let refusing = false
    const passes = async () => {
      for (let round = 0; round < 5; round++) {
        refusing = true
        await world.pass(daemon)
        world.now += MINUTE
      }
    }
    world.inbox.push(order("a", { from: "nobody@@", data: { ping: true } }))
    await passes()
    world.inbox.push(order("b", { thread: "thread-2" }))
    await passes()
    expect(world.runs("b")).toHaveLength(1)
  })

  test("the disk, just after an answer is sent: receive still does not reject", async () => {
    const { world, daemon } = await started()
    let sent = false
    world.refuse = (call) => {
      if (call === "hub.send") sent = true
      if (sent && call.startsWith("files.write")) throw Object.assign(new Error("disk full"), { code: "ENOSPC" })
    }
    world.inbox.push(order("a", { data: { ping: true } }))
    expect(await world.settle(daemon.receive())).toBe(false)
  })
})

describe("an order naming a Session", () => {
  test("cannot reach the one another coordinator's thread uses", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a"))
    const conversation = world.prompts[0]!.sessionID
    await world.deliver(daemon, order("b", { thread: "thread-2", data: { conversation } }, OTHER_COORDINATOR))
    expect(world.runs("b")).toEqual([])
    expect(world.answers("b")).toMatchObject([{ data: { ok: false, reason: "thread_owned_by_other" } }])
  })

  test("cannot reach a folder that is not allowed", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a"))
    const known = world.sessions.get(world.prompts[0]!.sessionID)!
    world.sessions.set("ses_private", {
      ...known,
      id: "ses_private",
      location: { directory: "/private" },
    } as typeof known)
    world.messages.set("ses_private", [])
    await world.deliver(daemon, order("b", { thread: "thread-2", data: { conversation: "ses_private", mode: "auto" } }))
    expect(world.runs("b")).toEqual([])
    expect(world.answers("b")).toMatchObject([{ data: { ok: false } }])
  })
})

describe("a full thread", () => {
  test("is not emptied by asking for a new conversation: it is handed over, and counted", async () => {
    const { world, daemon } = await started({ maxTurns: 2, warnTurns: 1, maxRelays: 1 })
    await world.deliver(daemon, order("a"), order("b"))
    const full = world.prompts[1]!.sessionID
    await world.deliver(daemon, order("c", { data: { conversation: "nouvelle" } }))
    expect([...world.disk.keys()].some((file) => file.includes(`exports/${full}/`))).toBe(true)
    await world.deliver(daemon, order("d"), order("e", { data: { conversation: "nouvelle" } }))
    expect(world.answers("e")).toMatchObject([{ data: { ok: false, reason: "relay_limit" } }])
  })

  test("takes no more by naming its Session", async () => {
    const { world, daemon } = await started({ maxTurns: 2, warnTurns: 1 })
    await world.deliver(daemon, order("a"), order("b"))
    const conversation = world.prompts[1]!.sessionID
    await world.deliver(daemon, order("c", { data: { conversation } }))
    expect(world.prompts.filter((item) => item.sessionID === conversation)).toHaveLength(2)
  })
})

test("an identifier that is also a property of every object is not lost", async () => {
  const { world, daemon } = await started()
  await world.deliver(daemon, order("constructor", { thread: "thread-9" }))
  expect(world.runs("constructor")).toHaveLength(1)
})

describe("limits on retries", () => {
  test("an answer the hub refuses for an hour, its broker away, is sent once the broker is back", async () => {
    const { world, daemon } = await started()
    let away = true
    world.refuse = (call) => {
      // The hub answers the same tool error for a broker that is away and for an address it will never accept.
      if (call === "hub.send" && away) throw new Error("hub not connected to the broker")
    }
    world.inbox.push(order("a"))
    for (let round = 0; round < 60; round++) {
      await world.pass(daemon)
      world.now += MINUTE
    }
    expect(world.runs("a")).toHaveLength(1)
    away = false
    for (let round = 0; round < 60; round++) {
      await world.pass(daemon)
      world.now += MINUTE
    }
    expect(world.answers("a")).toMatchObject([{ data: { ok: true } }])
  })

  test("a server away for one minute does not set the order aside", async () => {
    const { world, daemon } = await started()
    let away = true
    world.refuse = (call) => {
      if (call === "client.open" && away) throw Object.assign(new Error("refused"), { code: "ECONNREFUSED" })
    }
    world.inbox.push(order("a"))
    // The listener makes a pass every two seconds.
    for (let round = 0; round < 30; round++) {
      await world.pass(daemon)
      world.now += 2_000
    }
    away = false
    for (let round = 0; round < 5; round++) {
      await world.pass(daemon)
      world.now += MINUTE
    }
    expect(world.answers("a")).toMatchObject([{ data: { ok: true } }])
  })

  test("an order that cannot be set aside, the disk full, is not tried again without a pause", async () => {
    const { world, daemon } = await started()
    let full = false
    let attempts = 0
    world.refuse = (call) => {
      if (call === "session.switchModel") {
        full = true
        attempts++
        // Stops the loop, so that this test ends.
        if (attempts > 50) full = false
        throw { _tag: "InvalidRequestError", message: "unknown model" }
      }
      if (full && call.startsWith("files.write")) throw Object.assign(new Error("disk full"), { code: "ENOSPC" })
    }
    world.inbox.push(order("a"))
    await world.pass(daemon)
    expect(attempts).toBeLessThan(5)
  })
})
