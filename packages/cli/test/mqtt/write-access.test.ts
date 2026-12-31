import { describe, expect, test } from "bun:test"
import { MAX_HELD_PEERS } from "../../src/mqtt/peers"
import { readOnly } from "../../src/mqtt/permissions"
import { order, peer, settings, STATE, World } from "./world"

const MINUTE = 60_000
const READ_ONLY = readOnly({ folders: [], controller: false })
const refused = () => Object.assign(new Error("connection refused"), { code: "ECONNREFUSED" })

async function started() {
  const world = new World(settings())
  const daemon = world.boot()
  await world.settle(daemon.start())
  return { world, daemon }
}

const table = (world: World) => JSON.parse(world.disk.get(`${STATE}/jobs.json`)!)

describe("write access never outlives the work it was given for", () => {
  for (const kind of ["the server refuses for good", "the server goes away"] as const)
    for (const fresh of [true, false])
      test(`an auto order that fails before its prompt is sent: ${kind}, ${fresh ? "new" : "known"} Session`, async () => {
        const { world, daemon } = await started()
        if (!fresh) await world.deliver(daemon, order("a"))
        let away = false
        world.refuse = (call) => {
          if (call === "session.switchModel") {
            if (kind === "the server refuses for good") throw { _tag: "InvalidRequestError", message: "refused" }
            away = true
          }
          if (away && !call.startsWith("files.") && !call.startsWith("hub.")) throw refused()
        }
        world.inbox.push(order("b", { data: { mode: "auto" } }))
        for (let round = 0; round < 25; round++) {
          await world.pass(daemon)
          world.now += MINUTE
        }
        expect(world.answers("b")).toMatchObject([{ data: { ok: false, mis_en_attente: true } }])

        // The debt survives a restart of the listener, and is paid without waiting for another order.
        world.refuse = undefined
        const next = world.boot()
        await world.settle(next.start())
        await world.pass(next)
        expect(world.sessions.size).toBe(1)
        expect([...world.sessions.values()][0]!.permissions).toEqual(READ_ONLY)
        expect(world.runs("b")).toHaveLength(0)
        expect(table(world).staleWriteSessions).toEqual([])
      })

  test("a server that died during an auto turn is reached again through a new client", async () => {
    const { world, daemon } = await started()
    world.turn = () => new Promise<string>(() => {})
    let dead = false
    world.refuse = (call) => {
      // The server comes back at once, but only for whoever connects again.
      if (call === "client.open") dead = false
      if (dead && !call.startsWith("files.") && !call.startsWith("hub.")) throw refused()
    }
    world.inbox.push(order("a", { data: { mode: "auto", timeout_s: 10 } }))
    await world.settle(daemon.receive())
    for (let round = 0; round < 200 && world.prompts.length === 0; round++) {
      await new Promise<void>((resolve) => setImmediate(resolve))
    }
    expect(world.prompts).toHaveLength(1)
    dead = true
    await world.settle(daemon.idle())
    expect(world.answers("a")).toMatchObject([{ data: { ok: false, reason: "timeout" } }])

    for (let round = 0; round < 3; round++) await world.pass(daemon)
    expect(world.sessions.get(world.prompts[0]!.sessionID)!.permissions).toEqual(READ_ONLY)
    expect(table(world).staleWriteSessions).toEqual([])
  })
})

test("peer messages kept because their note cannot be written are bounded, and the coordinator is told", async () => {
  const { world, daemon } = await started()
  world.refuse = (call) => {
    if (call.startsWith(`files.write ${STATE}/peers/`)) throw Object.assign(new Error("denied"), { code: "EACCES" })
  }
  const ids = Array.from({ length: MAX_HELD_PEERS + 2 }, (_, index) => `p${index}`)
  for (const id of ids) world.inbox.push(peer(id, { thread: `thread-${id}` }))
  for (let round = 0; round < 60; round++) {
    await world.pass(daemon)
    world.now += MINUTE
  }
  expect(table(world).orders).toEqual({})
  expect(table(world).heldPeers).toHaveLength(MAX_HELD_PEERS)
  const about = ids.map((id) => world.sent.filter((item) => item.data?.message_id === id))
  expect(about.every((items) => items.length === 1)).toBe(true)
  expect(about.filter(([item]) => item!.text.includes("payload kept in state store"))).toHaveLength(MAX_HELD_PEERS)
  expect(about.filter(([item]) => item!.text.includes("payload not kept"))).toHaveLength(2)
})
