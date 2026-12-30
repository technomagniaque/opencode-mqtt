import { describe, expect, test } from "bun:test"
import { readOnly, type Rule, write } from "../../src/mqtt/permissions"

// The server's own semantics: the last matching rule wins, `*` crosses slashes (packages/core/src/util/wildcard.ts).
function effect(rules: Rule[], action: string, resource = "x") {
  const match = (input: string, pattern: string) =>
    new RegExp(
      `^${pattern
        .replace(/[.+^${}()|[\]\\]/g, "\\$&")
        .replaceAll("*", ".*")
        .replaceAll("?", ".")}$`,
      "s",
    ).test(input)
  return rules.findLast((rule) => match(action, rule.action) && match(resource, rule.resource))?.effect
}

const archive = "/state/exports/ses_1"

describe("a read-only turn", () => {
  const rules = readOnly({ folders: [archive] })
  test.each([
    ["read", "src/a.ts"],
    ["read", ".env.example"],
    ["glob", "*"],
    ["grep", "x"],
    ["external_directory", `${archive}/session.md`],
    ["mqtt_agent_send", "*"],
    ["mqtt_agent_inbox", "*"],
  ])("allows %s %s", (action, resource) => expect(effect(rules, action, resource)).toBe("allow"))
  test.each([
    ["shell", "ls"],
    ["edit", "a.ts"],
    ["webfetch", "https://example.com"],
    ["subagent", "general"],
    ["question", "*"],
    ["read", ".env"],
    ["read", "sub/.env.local"],
    ["external_directory", "/etc/passwd"],
    ["external_directory", "/state/exports/ses_2/session.md"],
    ["external_directory", "/state/exports/ses_10/session.md"],
    ["mqtt_mqtt_publish", "*"],
    ["mqtt_device_command", "*"],
    ["a_tool_of_a_later_version", "*"],
  ])("denies %s %s", (action, resource) => expect(effect(rules, action, resource)).toBe("deny"))
  test("allows no outside folder without an archive", () => {
    expect(effect(readOnly({ folders: [] }), "external_directory", `${archive}/session.md`)).toBe("deny")
  })
})

describe("a write turn", () => {
  const rules = write({ folders: [archive, "/shared"] })
  test.each([
    ["shell", "make"],
    ["edit", "a.ts"],
    ["external_directory", "/shared/x"],
    ["external_directory", `${archive}/session.md`],
  ])("allows %s %s", (action, resource) => expect(effect(rules, action, resource)).toBe("allow"))
  test.each([
    ["external_directory", "/etc/passwd"],
    ["external_directory", "/shared-not/x"],
    ["read", ".env"],
    ["question", "*"],
    ["opencode_api", "*"],
    ["opencode_session_create", "*"],
    ["mqtt_mqtt_publish", "*"],
    ["mqtt_device_command", "*"],
    ["mqtt_mcp_call", "*"],
  ])("denies %s %s", (action, resource) => expect(effect(rules, action, resource)).toBe("deny"))
})

test("nothing is ever left to ask", () => {
  const rules = [...readOnly({ folders: [archive] }), ...write({ folders: [] })]
  expect(rules.length).toBeGreaterThan(0)
  expect(rules.filter((rule) => rule.effect === "ask")).toEqual([])
})
