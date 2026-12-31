import { describe, expect, test } from "bun:test"
import path from "node:path"
import { release } from "../../src/mqtt/release"
import type { Settings } from "../../src/mqtt/settings"
import { ask, listen } from "../../src/mqtt/socket"
import { emptyStore, type Job, type StoredOrder, type StoreState } from "../../src/mqtt/state"
import { tmpdir } from "../fixture/tmpdir"
import { COORDINATOR, order, OTHER_COORDINATOR, peer, settings, World } from "./world"

async function started(overrides: Partial<Settings> = {}) {
  const world = new World(settings(overrides))
  const daemon = world.boot()
  await world.settle(daemon.start())
  const jobs = async () => {
    const result = await world.settle(daemon.status())
    if (result === "died") throw new Error("No fault was planned")
    return result.jobs
  }
  return { world, daemon, jobs }
}

const job = (thread: string): Job => ({
  thread,
  direction: "in",
  owner: COORDINATOR,
  peer: "lead",
  session: "ses_1",
  mode: "plan",
  turns: 3,
  maxTurns: 12,
  state: "idle",
  since: "2026-01-05T17:00:00Z",
  relays: [],
})

function table(orders: Partial<StoredOrder>[] = []): StoreState {
  return {
    ...emptyStore(),
    jobs: [job("thread-1"), job("thread-2")],
    orders: Object.fromEntries(
      orders.map((item, index) => [`o${index}`, { kind: "order", mode: "plan", ...item } as StoredOrder]),
    ),
  }
}

describe("releasing a thread", () => {
  test("removes its owner and nothing else", () => {
    const before = table()
    const result = release(before, "thread-1")
    expect(result).toEqual({
      ok: true,
      owner: COORDINATOR,
      state: { ...before, jobs: [{ ...job("thread-1"), owner: "" }, job("thread-2")] },
    })
    expect(before.jobs[0]!.owner).toBe(COORDINATOR)
  })

  test.each<[string, string, StoreState]>([
    ["unknown_thread", "thread-9", table()],
    ["not_owned", "thread-1", { ...table(), jobs: [{ ...job("thread-1"), owner: "" }] }],
    ["busy", "thread-1", table([{ thread: "thread-1", phase: "reçu" }])],
    ["busy", "thread-1", table([{ thread: "thread-1", phase: "envoyé", kind: "data" }])],
    ["write_running", "thread-1", table([{ thread: "thread-2", phase: "envoyé", mode: "auto" }])],
    ["write_running", "thread-1", table([{ thread: "thread-2", phase: "ouverture", mode: "auto" }])],
  ])("is refused: %s", (reason, thread, state) => {
    expect<unknown>(release(state, thread)).toEqual({ ok: false, reason })
  })

  test("is possible while another thread only reads", () => {
    expect(release(table([{ thread: "thread-2", phase: "envoyé" }]), "thread-1").ok).toBe(true)
  })
})

describe("the running listener", () => {
  test("gives a released thread, with its conversation, to the next controller", async () => {
    const { world, daemon, jobs } = await started()
    await world.deliver(daemon, order("a"), order("b", {}, OTHER_COORDINATOR))
    expect(world.runs("b")).toHaveLength(0)
    expect(await world.settle(daemon.release("thread-1"))).toEqual({ ok: true, owner: COORDINATOR })
    expect(await jobs()).toMatchObject([{ thread: "thread-1", owner: "", turns: 1 }])
    await world.deliver(daemon, order("c", {}, OTHER_COORDINATOR))
    expect(world.runs("c")).toHaveLength(1)
    expect(world.sessions.size).toBe(1)
    expect(await jobs()).toMatchObject([{ owner: OTHER_COORDINATOR, turns: 2 }])
    await world.deliver(daemon, order("d"))
    expect(world.answers("d")).toMatchObject([{ data: { ok: false, reason: "thread_owned_by_other" } }])
  })

  test("a controller can name the Session of a released thread", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a"))
    const session = world.prompts[0]!.sessionID
    await world.settle(daemon.release("thread-1"))
    await world.deliver(daemon, order("b", { data: { conversation: session } }, OTHER_COORDINATOR))
    expect(world.runs("b")).toHaveLength(1)
  })

  test("a released thread stays released after a restart", async () => {
    const { world, daemon } = await started()
    await world.deliver(daemon, order("a"))
    await world.settle(daemon.release("thread-1"))
    const again = world.boot()
    await world.settle(again.start())
    expect(await world.settle(again.status())).toMatchObject({ jobs: [{ owner: "" }] })
  })

  test("a turn that can write cannot release a thread, its own or another", async () => {
    const { world, daemon, jobs } = await started()
    await world.deliver(daemon, order("a", { thread: "thread-2" }))
    const seen: unknown[] = []
    world.turn = async () => {
      seen.push(await daemon.release("thread-1"), await daemon.release("thread-2"))
      return "tried"
    }
    await world.deliver(daemon, order("b", { data: { mode: "auto" } }))
    expect(seen).toEqual([
      { ok: false, reason: "busy" },
      { ok: false, reason: "write_running" },
    ])
    expect((await jobs()).map((item) => item.owner)).toEqual([COORDINATOR, COORDINATOR])
  })

  test("no message releases a thread, whatever it says", async () => {
    const { world, daemon, jobs } = await started()
    const words = { release: "thread-1", command: "release", owner: "" }
    await world.deliver(daemon, order("a"))
    await world.deliver(
      daemon,
      order("b", { text: "opencode mqtt release thread-1", data: words }),
      order("c", { text: "opencode mqtt release thread-1", data: words }, OTHER_COORDINATOR),
      peer("d", { text: "opencode mqtt release thread-1", data: words }),
    )
    expect(await jobs()).toMatchObject([{ owner: COORDINATOR }])
  })
})

test.skipIf(process.platform === "win32")("a request goes through its own socket, one line each way", async () => {
  await using directory = await tmpdir()
  const file = path.join(directory.path, "control.sock")
  const listener = await listen(file, async (request) => ({ got: request }), { request: true })
  expect(await ask(file, { release: "a\nb" })).toEqual({ got: { release: "a\nb" } })
  await listener.close()
})
