import { describe, expect, test } from "bun:test"
import type { SessionTransferData } from "@opencode/client/promise"
import path from "node:path"
import { markdown } from "../../src/mqtt/archive"
import { requireLoopback } from "../../src/mqtt/server"
import { unit } from "../../src/mqtt/unit"
import { renderHelp } from "../fixture/help"

describe("the archive of a Session", () => {
  const data = {
    info: { id: "ses_1", title: "Tidy up" },
    messages: [
      { id: "msg_1", type: "user", text: "first question", time: { created: 0 } },
      {
        id: "msg_2",
        type: "assistant",
        agent: "build",
        model: { providerID: "test", id: "model" },
        time: { created: 0 },
        content: [
          { type: "reasoning", text: "private thoughts" },
          { type: "text", text: "first answer\n```ts\nconst a = 1\n```" },
          {
            type: "tool",
            id: "call_1",
            name: "shell",
            time: { created: 0 },
            state: {
              status: "completed",
              input: { command: "make" },
              content: [{ type: "text", text: `BEGIN${"x".repeat(30_000)}END` }],
              metadata: {},
            },
          },
        ],
      },
      { id: "msg_3", type: "user", text: "second question\n## not a heading of ours", time: { created: 0 } },
    ],
  } as unknown as SessionTransferData

  test("keeps the words and the tools, not the reasoning, and cuts long outputs", () => {
    const text = markdown(data)
    expect(text).toContain("Tidy up")
    expect(text).toContain("first question")
    expect(text).toContain("const a = 1")
    expect(text).toContain("make")
    expect(text).toContain("BEGIN")
    expect(text).not.toContain("private thoughts")
    expect(text.match(/x{1000,}/g)!.join("").length).toBeLessThanOrEqual(20_000)
  })

  test("its table of contents gives the line of each question", () => {
    const lines = markdown(data).split("\n")
    for (const question of ["first question", "second question"]) {
      const entry = lines.find((line) => line.includes(question) && /\b\d+\b/.test(line))
      const target = Number(entry?.match(/\b(\d+)\b/)?.[1])
      const near = lines.slice(target - 1, target + 3).join("\n")
      expect(target).toBeGreaterThan(lines.indexOf(entry!) + 1)
      expect(near).toContain(question)
    }
  })
})

describe("the server", () => {
  test.each(["http://127.0.0.1:4096", "http://127.8.0.1:1", "http://localhost:4096", "http://[::1]:4096"])(
    "%s is accepted",
    (url) => expect(() => requireLoopback(url)).not.toThrow(),
  )
  test.each([
    "http://192.0.2.1:4096",
    "http://[2001:db8::1]:4096",
    "http://localhost.example.com",
    "http://127.0.0.1.example.com",
    "http://127.0.0.1@example.com",
    "http://0.0.0.0:4096",
    "not a url",
  ])("%s is refused", (url) => expect(() => requireLoopback(url)).toThrow())
  test("a refusal does not show credentials", () => {
    expect(() => requireLoopback("http://user:hunter2@example.com")).toThrow()
    expect(() => requireLoopback("http://user:hunter2@example.com")).not.toThrow(/hunter2/)
  })
})

describe("the systemd unit", () => {
  const lines = unit({ binary: "/opt/my tools/100%/opencode" }).split("\n")
  test.each([
    "Type=simple",
    "Restart=on-failure",
    "RestartSec=5",
    // The shared server is started by the listener: stopping one must not kill the other.
    "KillMode=process",
    "Environment=OPENCODE_DISABLE_AUTOUPDATE=1",
    "WantedBy=default.target",
    'ExecStart="/opt/my tools/100%%/opencode" mqtt run',
  ])("has %s", (line) => expect(lines).toContain(line))
})

test("the command lists its actions", async () => {
  const { stdout } = await renderHelp(["mqtt", "--help"])
  for (const name of ["run", "check", "status", "install", "uninstall"])
    expect(stdout).toMatch(new RegExp(`^\\s+${name}\\s`, "m"))
})

test("the listener depends on nothing new, and never on the server's internals", async () => {
  const root = path.resolve(import.meta.dir, "../../src")
  const imports = new Set<string>()
  for await (const file of new Bun.Glob("{mqtt,commands/handlers/mqtt}/**/*.ts").scan({ cwd: root })) {
    const source = await Bun.file(path.join(root, file)).text()
    for (const match of source.matchAll(/(?:from|import\()\s*["']([^."'][^"']*)["']/g)) imports.add(match[1]!)
  }
  expect([...imports].filter((name) => /^@opencode\/(core|server|protocol)\b|^mqtt/.test(name))).toEqual([])
  expect([...imports]).toContain("@opencode/client/promise")
})
