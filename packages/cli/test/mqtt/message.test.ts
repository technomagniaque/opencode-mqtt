import { describe, expect, test } from "bun:test"
import { evaluate } from "../../src/mqtt/message"
import { COORDINATOR, order, peer, settings } from "./world"

const decide = (message: unknown, overrides = {}) => evaluate(message, settings(overrides))
const signed = order("a").ordre!

describe("an order", () => {
  test("defaults to a read-only turn on its thread", () => {
    expect(decide(order("a"))).toEqual({
      type: "order",
      owner: COORDINATOR,
      mode: "plan",
      model: "test/model",
      directory: "/work",
      timeout: 300,
      conversation: { type: "thread" },
    })
  })

  test("reads its fields", () => {
    const data = {
      mode: "auto",
      titre: "Tidy up",
      model: "test/other",
      cwd: "/work/sub",
      timeout_s: 60,
      conversation: "nouvelle",
    }
    expect(decide(order("a", { data }))).toEqual({
      type: "order",
      owner: COORDINATOR,
      mode: "auto",
      title: "Tidy up",
      model: "test/other",
      directory: "/work/sub",
      timeout: 60,
      conversation: { type: "new" },
    })
    expect(decide(order("a", { data: { conversation: "ses_1" } }))).toMatchObject({
      conversation: { type: "session", sessionID: "ses_1" },
    })
    expect(decide(order("a", { data: { ping: true } }))).toEqual({ type: "ping" })
  })

  test.each([
    ["mode", { mode: "root" }],
    ["model", { model: "test/unlisted" }],
    ["cwd", { cwd: "/workshop" }],
    ["cwd", { cwd: "/work/../etc" }],
    ["cwd", { cwd: "sub" }],
    ["timeout_s", { timeout_s: 901 }],
    ["timeout_s", { timeout_s: 0 }],
    ["timeout_s", { timeout_s: "60" }],
    ["conversation", { conversation: "../x" }],
    ["titre", { titre: 3 }],
    ["ping", { ping: "yes" }],
  ])("with a bad %s is rejected, naming the field", (field, data) => {
    expect(decide(order("a", { data }))).toEqual({ type: "reject", reason: expect.stringContaining(field) })
  })

  test.each([
    ["unsigned", { ordre: { ...signed, signe: false } }],
    ["invalid", { ordre: { ...signed, valide: false } }],
    ["without a signer", { ordre: { ...signed, signe_par: null } }],
    ["signed by a stranger", { ordre: { ...signed, signe_par: "agent-stranger" } }],
    ["sent through another account", { sender_account: "agent-stranger" }],
    ["truthy, not true", { ordre: { ...signed, coordinateur: "true" } }],
    ["sent by a peer's account", { sender_account: "agent-peer", ordre: { ...signed, valide: false } }],
  ])("%s is never obeyed, nor taken for data", (_, overrides) => {
    expect(decide(order("a", overrides as never))).toMatchObject({ type: "ignore" })
  })

  test("is refused by everyone when no coordinator is set", () => {
    expect(decide(order("a"), { coordinators: [] })).toMatchObject({ type: "ignore" })
  })

  test("from a waiting helper, or carrying a threshold notice, is only data", () => {
    expect(decide(order("a", { from: "claude@lead/rv-12" }))).toEqual({ type: "data" })
    expect(decide(order("a", { data: { kind: "palier" } }))).toEqual({ type: "data" })
  })
})

describe("anything else", () => {
  test("a listed, verified peer brings data, whatever it asks for", () => {
    expect(decide(peer("p", { data: { mode: "auto" } }))).toEqual({ type: "data" })
    expect(decide(peer("p", { ordre: undefined }))).toEqual({ type: "data" })
  })

  test.each([
    ["unverified", peer("p", { verified: false })],
    ["from an unlisted account", peer("p", { sender_account: "agent-unknown" })],
    ["our own listener's", peer("p", { from: "opencode-wake@box/service" })],
    ["our own agent's", peer("p", { from: "opencode@box/abc" })],
    ["our own, though signed", order("a", { from: "opencode@box/abc" })],
    ["without text", order("a", { text: 3 as never })],
    ["with an unsafe id", order("../../etc")],
    ["null", null],
    ["a list", []],
  ])("%s is ignored", (_, message) => {
    expect(decide(message)).toMatchObject({ type: "ignore" })
  })
})
