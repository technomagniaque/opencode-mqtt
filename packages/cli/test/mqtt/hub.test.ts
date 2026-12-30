import { expect, test } from "bun:test"
import path from "node:path"
import { connect, HubClosed } from "../../src/mqtt/hub"
import { tmpdir } from "../fixture/tmpdir"

const open = () =>
  connect({
    command: [process.execPath, path.join(import.meta.dir, "fixture-relay.ts")],
    environment: { AGENT_KIND: "opencode-wake" },
  })

test("peeking leaves the message in place; taking removes one, in order", async () => {
  const hub = await open()
  try {
    expect((await hub.peek())?.id).toBe("m1")
    expect((await hub.peek())?.id).toBe("m1")
    expect(await hub.take()).toMatchObject({ id: "m1", text: "text 1 é\u2028" })
    expect((await hub.take())?.id).toBe("m2")
    expect(await hub.take()).toBeUndefined()
  } finally {
    await hub.close()
  }
})

test("introduces itself, passes its environment, and sends every field", async () => {
  await using directory = await tmpdir()
  const report = path.join(directory.path, "report.json")
  const hub = await open()
  try {
    await hub.peek()
    await hub.send({ to: "claude@lead/main", text: "hello", thread: "t", data: { ok: true } })
    await hub.send({ to: report, text: "report" })
    const { seen, environment } = await Bun.file(report).json()
    expect(environment).toBe("opencode-wake")
    expect(seen.slice(0, 2)).toEqual(["initialize", "notifications/initialized"])
    expect(seen).toContainEqual({
      name: "agent_send",
      arguments: { to: "claude@lead/main", text: "hello", thread: "t", data: { ok: true } },
    })
    expect(seen).toContainEqual({ name: "agent_inbox", arguments: expect.objectContaining({ peek: true, limit: 1 }) })
  } finally {
    await hub.close()
  }
})

test("an error from the hub is an error, without the text that was sent", async () => {
  const hub = await open()
  try {
    await expect(hub.send({ to: "x@y", text: "refuse" })).rejects.toThrow(/not connected/)
  } finally {
    await hub.close()
  }
})

test("a relay that stops fails the pending call and the next ones", async () => {
  const hub = await open()
  await expect(hub.send({ to: "x@y", text: "exit" })).rejects.toBeInstanceOf(HubClosed)
  await expect(hub.peek()).rejects.toBeInstanceOf(HubClosed)
  await hub.close()
})

test("a relay that cannot start is an error", async () => {
  await expect(connect({ command: ["/nonexistent/relay"], environment: {} })).rejects.toBeInstanceOf(HubClosed)
})
