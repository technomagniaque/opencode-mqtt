import { describe, expect, test } from "bun:test"
import { type Fault, order, settings, STATE, World } from "./world"

// Every effect of an order is broken in turn: the process dies there, or that one call throws, before or after it took
// effect. Whatever the point, the order must end once, run at most once, and never disappear.

const kinds = [
  { kind: "die", when: "before" },
  { kind: "die", when: "after" },
  { kind: "fail", when: "before" },
  { kind: "fail", when: "after" },
] as const

const scenarios = {
  "a new thread": 0,
  "a known thread": 1,
  "a full thread, handed over to a new Session": 2,
}

async function prepare(before: number) {
  const world = new World(settings({ maxTurns: 2 }))
  const daemon = world.boot()
  await world.settle(daemon.start())
  for (let turn = 0; turn < before; turn++) await world.deliver(daemon, order(`before-${turn}`))
  world.inbox.push(order("target"))
  return { world, daemon }
}

async function attempt(before: number, fault?: Omit<Fault, "at"> & { offset: number }) {
  const { world, daemon } = await prepare(before)
  const start = world.calls.length
  if (fault) world.fault = { at: start + fault.offset, kind: fault.kind, when: fault.when }
  const last = await world.recover(daemon)
  const status = await world.settle(last.status())
  if (status === "died") throw new Error("The fault should have been spent by now")
  return { world, status, effects: world.calls.length - start, call: world.calls[start + (fault?.offset ?? 0)] }
}

describe.each(Object.entries(scenarios))("on %s", (_, before) => {
  test("the order runs once and is answered once", async () => {
    const { world, status } = await attempt(before)
    expect(world.runs("target")).toHaveLength(1)
    expect(world.answers("target")).toMatchObject([{ data: { ok: true } }])
    expect(status.pending).toEqual([])
    expect(world.inbox).toEqual([])
    expect(status.jobs).toMatchObject([{ thread: "thread-1", session: world.runs("target")[0]!.sessionID }])
    expect(status.jobs[0]!.relays).toHaveLength(before === 2 ? 1 : 0)
  })

  test.each(kinds)("the order survives when any one step does $kind $when it takes effect", async (fault) => {
    // Counted on a healthy run; idle passes at the end of it add steps that break nothing.
    const healthy = await attempt(before)
    expect(healthy.world.runs("target")).toHaveLength(1)
    const problems: string[] = []
    for (let offset = 0; offset < healthy.effects; offset++) {
      const { world, status, call } = await attempt(before, { ...fault, offset })
      const runs = world.runs("target")
      const answers = world.answers("target")
      const pending = status.pending.filter((item) => item.id === "target")
      const job = status.jobs.find((item) => item.thread === "thread-1")
      const expected = before === 2 ? 1 : 0
      const wrong = [
        runs.length > 1 && `ran ${runs.length} times`,
        answers.length !== 1 && `${answers.length} different answers`,
        pending.length > 1 && `kept ${pending.length} times`,
        runs.length === 1 && pending.length > 0 && "ran, yet kept as if it had not",
        runs.length === 0 && pending.length === 0 && "neither ran nor kept",
        runs.length === 0 && answers[0]?.data.ok !== false && "did not run, yet answered as done",
        runs.length === 0 && world.alerts().length === 0 && "kept without an alert",
        runs.length === 1 && fault.kind === "die" && answers[0]?.data.ok !== true && "ran, yet answered as failed",
        world.inbox.length > 0 && "still in the hub",
        runs.length === 1 && job?.session !== runs[0]!.sessionID && "its thread points to another Session",
        runs.length === 1 && job?.relays.length !== expected && `${job?.relays.length} relays counted`,
        runs.length === 1 && job?.turns !== (before === 2 ? 1 : before + 1) && `${job?.turns} turns counted`,
        world.sessions.size > (before === 2 ? 2 : 1) && `${world.sessions.size} Sessions open`,
        [...world.disk.keys()].some((file) => file.startsWith(`${STATE}/jobs`) && file !== `${STATE}/jobs.json`) &&
          "a sound table was set aside",
      ].filter((item) => item !== false)
      if (wrong.length > 0) problems.push(`step ${offset} (${call}): ${wrong.join("; ")}`)
    }
    expect(problems).toEqual([])
  })
})
