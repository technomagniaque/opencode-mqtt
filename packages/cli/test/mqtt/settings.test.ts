import { describe, expect, test } from "bun:test"
import { parse, visible } from "../../src/mqtt/settings"

const minimal = { model: "test/model", directory: "/work" }
const read = (user: unknown, system?: unknown) => parse({ user, system, hostname: "box", timezone: "Europe/Paris" })

describe("settings", () => {
  test("defaults name no installation, and accept no order", () => {
    expect(read(minimal)).toEqual({
      hub: { command: ["mqtt-agent-bus", "serve"] },
      host: "box",
      listener: "opencode-wake",
      agent: "opencode",
      roles: { controller: false, zoneMaster: false },
      coordinators: [],
      peers: [],
      model: "test/model",
      models: ["test/model"],
      directory: "/work",
      directories: ["/work"],
      write: { externalDirectories: [] },
      timeout: 300,
      maxTimeout: 900,
      maxTurns: 12,
      warnTurns: 5,
      maxRelays: 2,
      timezone: "Europe/Paris",
    })
  })

  test("what an interface may show never has the hub command, nor a field nobody chose", () => {
    const shown = visible(
      read(
        { ...minimal, hub: { command: ["relay", "--password=hunter2"] }, peers: ["friend"] },
        { coordinators: ["lead"] },
      ),
    )
    expect(shown).toEqual({
      directory: "/work",
      directories: ["/work"],
      write: { externalDirectories: [] },
      model: "test/model",
      models: ["test/model"],
      coordinators: ["lead"],
      peers: ["friend"],
    })
    expect(JSON.stringify(visible({ ...read(minimal), later: "hunter2" } as never))).not.toContain("hunter2")
  })

  test("without a system file, coordinators come from the user's file but roles stay off", () => {
    const result = read({ ...minimal, coordinators: ["lead"], roles: { controller: true, zoneMaster: true } })
    expect(result.coordinators).toEqual(["lead"])
    expect(result.roles).toEqual({ controller: false, zoneMaster: false })
  })

  test("a system file alone decides roles and coordinators", () => {
    const user = { ...minimal, coordinators: ["intruder"], roles: { zoneMaster: true } }
    const result = read(user, { coordinators: ["lead"], roles: { controller: true } })
    expect(result.coordinators).toEqual(["lead"])
    expect(result.roles).toEqual({ controller: true, zoneMaster: false })
    // Present but silent about coordinators: nobody, not the user's list.
    expect(read(user, {}).coordinators).toEqual([])
  })

  test.each([
    ["model", { directory: "/work" }],
    ["directory", { model: "test/model" }],
    ["model", { ...minimal, model: "noprovider" }],
    ["models", { ...minimal, models: ["test/other"] }],
    ["directory", { ...minimal, directory: "relative" }],
    ["directories", { ...minimal, directories: ["/elsewhere"] }],
    ["coordinators", { ...minimal, coordinators: "lead" }],
    ["timeout", { ...minimal, timeout: 1000 }],
    ["timeout", { ...minimal, timeout: 0 }],
    ["maxTurns", { ...minimal, maxTurns: 0 }],
    ["warnTurns", { ...minimal, warnTurns: 13 }],
    ["maxRelays", { ...minimal, maxRelays: -1 }],
    ["timezone", { ...minimal, timezone: "Mars/Olympus" }],
    ["hub.command", { ...minimal, hub: { command: [] } }],
    ["listener", { ...minimal, listener: "a/b" }],
    ["listener", { ...minimal, listener: "opencode" }],
    ["coordinator", { ...minimal, coordinator: ["typo"] }],
  ])("a wrong %s is named", (field, user) => {
    expect(() => read(user)).toThrow(new RegExp(`\\b${field.replace(".", "\\.")}\\b`))
  })

  test("an error never repeats a value", () => {
    const attempt = () => read({ ...minimal, timezone: "s3cret-value" })
    expect(attempt).toThrow(/timezone/)
    expect(attempt).not.toThrow(/s3cret/)
  })
})
