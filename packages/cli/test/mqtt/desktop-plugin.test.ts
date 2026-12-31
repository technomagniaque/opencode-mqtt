import { describe, expect, test } from "bun:test"
import { readdirSync, readFileSync } from "node:fs"
import path from "node:path"
import { job, nodes, output, PLUGIN, start, status, words, type Output } from "./desktop-plugin-host"

const shown = (app: ReturnType<typeof start>) => words(app.render()).join("\n")
const json = (extra?: Record<string, unknown>, code = 0) => output(JSON.stringify(status(extra)) + "\n", code)

async function open(command: string, answer?: (args: string[]) => Output | Promise<Output>, locale?: string) {
  const app = start({ answer, locale })
  app.command(command)
  await app.settle()
  return app
}

describe("what the Desktop's MQTT menu runs", () => {
  test("nothing runs until something is shown", async () => {
    const app = start()
    await app.settle()
    expect(app.runs).toEqual([])
    expect(app.timers.size).toBe(0)
  })

  test("the state is read with a list of arguments and a deadline", async () => {
    const app = await open("status")
    expect(app.runs).toHaveLength(1)
    expect(app.runs[0]).toMatchObject({ program: "opencode", args: ["mqtt", "status", "--json"] })
    expect(app.runs[0]!.timeout).toBeGreaterThan(0)
  })

  test("the state is read again while it is shown, and never after", async () => {
    const app = await open("status")
    app.tick()
    await app.settle()
    expect(app.runs).toHaveLength(2)
    app.closeDialog()
    app.tick()
    await app.settle()
    app.tick()
    expect(app.runs).toHaveLength(2)
    expect(app.timers.size).toBe(0)
  })

  test("a slow answer never makes readings pile up", async () => {
    const app = await open("status", () => new Promise(() => {}))
    app.tick()
    app.tick()
    app.tick()
    expect(app.runs).toHaveLength(1)
  })

  test("a window that goes away leaves no timer, and a late answer changes nothing", async () => {
    let finish = (_: Output) => {}
    const app = await open("status", () => new Promise((resolve) => (finish = resolve)))
    app.dispose()
    finish(json())
    await app.settle()
    expect(app.timers.size).toBe(0)
    expect(app.runs).toHaveLength(1)
  })

  test("a hidden window reads nothing until it is back", async () => {
    const app = await open("status")
    app.hide(true)
    app.tick()
    app.tick()
    expect(app.runs).toHaveLength(1)
    app.hide(false)
    app.tick()
    expect(app.runs).toHaveLength(2)
  })

  test("the panel and the settings page read the state too", async () => {
    const app = start()
    app.panel = "visible"
    app.renderPanel("mqtt")
    app.tick()
    await app.settle()
    expect(app.runs).toHaveLength(1)
    app.panel = "listed"
    app.tick()
    await app.settle()
    expect(app.runs).toHaveLength(1)
    app.route = { kind: "settings", settingsPage: "mqtt" }
    app.renderPage("mqtt")
    app.tick()
    await app.settle()
    expect(app.runs).toHaveLength(2)
  })
})

describe("what the state shows", () => {
  test("a running listener", async () => {
    const app = await open("status")
    expect(shown(app)).toContain("opencode-wake@example")
    expect(shown(app)).toContain("Connected")
    expect(shown(app)).toContain("Listening")
  })

  test("a bus that is cut is not shown as connected", async () => {
    const app = await open("status", () => json({ bus: { connected: false, since: null, outbox: 3, delayed: 2 } }))
    expect(shown(app)).toContain("Disconnected")
    expect(words(app.render())).not.toContain("Connected")
  })

  test("a stopped listener says how to start it", async () => {
    const app = await open("status", () => json({ bus: { connected: false }, server: { reachable: false } }, 1))
    expect(shown(app)).toContain("Not listening")
    expect(nodes(app.render()).some((node) => node.props.key === "mqtt-start")).toBe(true)
  })

  test("missing settings are named", async () => {
    const app = await open("status", () => json({ address: "", bus: { connected: false } }, 1))
    expect(shown(app)).toContain("mqtt.json")
  })

  const failures: Array<[string, Output, string]> = [
    ["no program", { ok: false, stdout: "", stderr: "", error: "not found", timedOut: false }, "could not be started"],
    ["a program without the mqtt commands", output("Usage: opencode", 1, "Unknown command: mqtt"), "does not have the MQTT commands"],
    ["invalid JSON", output("{"), "could not be read"],
    ["JSON that is not a state", output("[]"), "could not be read"],
    ["an unknown version", output(JSON.stringify(status({ v: 2 }))), "newer"],
    ["a deadline", { ok: false, stdout: "", stderr: "", timedOut: true }, "did not answer"],
  ]
  test.each(failures)("%s", async (_name, answer, expected) => {
    const app = await open("status", () => answer)
    expect(shown(app)).toContain(expected)
    expect(app.missing.size).toBe(0)
  })

  test("a failure replaces an older good state", async () => {
    const app = await open("status")
    app.answer = () => output("{")
    app.tick()
    await app.settle()
    expect(words(app.render())).not.toContain("Connected")
  })

  test("fields of the wrong type do not break the view", async () => {
    const wrong = { address: 5, roles: null, bus: "x", server: [], jobs: [null, 3, { thread: {}, relays: 4 }], pending: {} }
    for (const command of ["status", "jobs", "pending", "settings"]) {
      const app = await open(command, (args) => (args.includes("status") ? json(wrong) : output("")))
      expect(() => app.render()).not.toThrow()
      expect(shown(app)).not.toContain("[object Object]")
    }
  })
})

describe("jobs and waiting orders", () => {
  test("no job", async () => {
    expect(shown(await open("jobs"))).toContain("No job")
  })

  test("200 jobs, each with its own key", async () => {
    const jobs = Array.from({ length: 200 }, (_, index) => job({ thread: `thread-${index}` }))
    const list = nodes((await open("jobs", () => json({ jobs }))).render()).find((node) => node.type === "virtualList")!
    expect(list.props.count).toBe(200)
    expect(new Set(jobs.map((_, index) => list.props.rowKey(index))).size).toBe(200)
  })

  test("a job opens its Session on this computer's server", async () => {
    const app = await open("jobs", () => json({ jobs: [job()] }))
    app.press("mqtt-session-0")
    expect(app.tabs).toEqual([{ server: "local", sessionId: "ses_abc123", focus: true }])
  })

  test.each(["", "../../etc", "ses_a b", "ses_a;id"])("%p is not offered as a Session", async (session) => {
    const app = await open("jobs", () => json({ jobs: [job({ session })] }))
    expect(nodes(app.render()).some((node) => node.props.key === "mqtt-session-0")).toBe(false)
  })

  test("a waiting order shows its reason, and nothing offers to run it again", async () => {
    const pending = [{ id: "m1", thread: "thread-9", reason: "session_missing" }]
    const app = await open("pending", () => json({ pending }))
    expect(shown(app)).toContain("thread-9")
    expect(shown(app)).toContain("no longer exists")
    const list = nodes(app.render()).find((node) => node.type === "virtualList")!
    expect(nodes(list).some((node) => node.props.onPress)).toBe(false)
  })

  test("an unknown reason is shown as it is", async () => {
    const app = await open("pending", () => json({ pending: [{ id: "m1", thread: "t", reason: "brand_new" }] }))
    expect(shown(app)).toContain("brand_new")
  })
})

describe("hostile text", () => {
  const hostile = '$(touch /tmp/x); `id` && <img src=x onerror=1> **b**'

  test("is shown as plain text and never reaches a command", async () => {
    const app = await open("jobs", () => json({ address: hostile, jobs: [job({ title: hostile, thread: hostile, owner: hostile })] }))
    expect(words(app.render())).toContain(hostile)
    expect(nodes(app.render()).some((node) => ["markdown", "rich", "genUi"].includes(node.type))).toBe(false)
    expect(JSON.stringify(app.runs)).not.toContain("touch")
  })

  test("cannot add lines, reverse the reading order, or run on forever", async () => {
    const title = `first\nsecond\r\u202Ethird\u0007\u001b[31m${"x".repeat(5000)}`
    const app = await open("jobs", () => json({ jobs: [job({ title })] }))
    const text = words(app.render()).find((item) => item.startsWith("first"))!
    expect(text).not.toMatch(/[\u0000-\u001f\u007f-\u009f\u200e\u200f\u202a-\u202e\u2066-\u2069]/)
    expect(text).toContain("second")
    expect(text.length).toBeLessThan(400)
  })

  test("is not written to the console", async () => {
    const app = await open("status", () => output("secret-text", 1, "secret-text"))
    expect(app.logs.join()).not.toContain("secret-text")
    expect(shown(app)).not.toContain("secret-text")
  })
})

describe("check", () => {
  const report = "address: opencode-wake@example\ncoordinators: 1\npeers: 2\nroles: agent=true controller=false zoneMaster=false\nlistener: stopped\nwarning: Shared background server is not running\n"

  test("runs only when asked and shows each point", async () => {
    const app = await open("check", (args) => (args.includes("check") ? output(report, 1, "error: Invalid setting: model\n") : json()))
    expect(app.runs.filter((run) => run.args[1] === "check")).toHaveLength(1)
    app.tick()
    await app.settle()
    expect(app.runs.filter((run) => run.args[1] === "check")).toHaveLength(1)
    expect(shown(app)).toContain("Shared background server is not running")
    expect(shown(app)).toContain("Invalid setting: model")
    expect(shown(app)).toContain("Not listening")
    expect(shown(app)).not.toContain("agent=true")
  })

  test("a check without errors says so", async () => {
    const app = await open("check", (args) => (args.includes("check") ? output("listener: running\n") : json()))
    expect(shown(app)).toContain("No problem found")
  })

  test("a check that did not run is not a success", async () => {
    const app = await open("check", (args) => (args.includes("check") ? output("", 0) : json()))
    expect(shown(app)).not.toContain("No problem found")
  })
})

describe("starting and stopping", () => {
  const changes = (app: ReturnType<typeof start>) => app.runs.filter((run) => ["install", "uninstall"].includes(run.args[1]!))

  test.each([
    ["start", "install", "opencode-mqtt.service"],
    ["stop", "uninstall", "kept"],
  ])("%s asks first, says what changes, then runs %s once", async (command, verb, says) => {
    const app = await open(command)
    expect(app.dialog?.id).toBe("confirm")
    expect(changes(app)).toEqual([])
    expect(shown(app)).toContain(says)
    const confirm = nodes(app.render()).find((node) => node.props.key === "mqtt-confirm")!
    confirm.props.onPress({})
    confirm.props.onPress({})
    await app.settle()
    expect(changes(app).map((run) => run.args)).toEqual([["mqtt", verb]])
  })

  test("the program the service will run is shown before starting", async () => {
    expect(shown(await open("start"))).toContain("/usr/bin/opencode")
  })

  test.each(["start", "stop"])("%s: cancelling or closing runs nothing", async (command) => {
    const cancelled = await open(command)
    cancelled.press("mqtt-cancel")
    await cancelled.settle()
    expect(changes(cancelled)).toEqual([])
    const closed = await open(command)
    const confirm = nodes(closed.render()).find((node) => node.props.key === "mqtt-confirm")!
    closed.closeDialog()
    confirm.props.onPress({})
    await closed.settle()
    expect(changes(closed)).toEqual([])
  })

  test("the button that has the focus is Cancel", async () => {
    const focused = nodes((await open("start")).render()).filter((node) => node.props.autofocus)
    expect(focused.map((node) => node.props.key)).toEqual(["mqtt-cancel"])
  })

  test("a refusal is shown, and never forced", async () => {
    const app = await open("start", (args) => (args[1] === "install" ? output("", 1, "Refusing to overwrite existing different unit at /x; pass --force.\n") : json()))
    app.press("mqtt-confirm")
    await app.settle()
    expect(shown(app)).toContain("Refusing to overwrite")
    expect(app.runs.flatMap((run) => run.args)).not.toContain("--force")
  })

  test("a deadline is shown as unknown, not as done", async () => {
    const app = await open("stop", (args) => (args[1] === "uninstall" ? { ...output("", 1), timedOut: true } : json()))
    app.press("mqtt-confirm")
    await app.settle()
    expect(shown(app)).toContain("did not answer")
  })
})

describe("settings and roles", () => {
  const answer = (args: string[]) => (args[0] === "debug" ? output("/home/user/.config/opencode\n") : args[1] === "check" ? output("coordinators: 1\npeers: 2\n") : json())

  test("the settings are shown and their folder can be opened", async () => {
    const app = await open("settings", answer)
    expect(shown(app)).toContain("/home/user/.config/opencode/mqtt.json")
    app.press("mqtt-reveal")
    expect(app.revealed).toEqual(["/home/user/.config/opencode/mqtt.json"])
  })

  test("no control writes anything, a role above all", async () => {
    const app = await open("settings", answer)
    const inputs = ["switch", "checkbox", "field", "select", "segmented", "slider", "radio", "listbox"]
    for (const tree of [app.render(), app.renderPage("mqtt"), app.renderPage("zone"), app.renderPanel("mqtt"), app.renderPanel("zone")]) {
      expect(nodes(tree).filter((node) => inputs.includes(node.type))).toEqual([])
    }
  })

  test("the only commands the plugin knows", () => {
    const source = readdirSync(PLUGIN).filter((name) => name.endsWith(".js")).map((name) => readFileSync(path.join(PLUGIN, name), "utf8")).join("\n")
    const lists = [...source.matchAll(/args: (\[[^\]]*\])/g)].map((match) => match[1])
    expect(lists.sort()).toEqual([
      '["debug", "paths", "config"]',
      '["mqtt", "check"]',
      '["mqtt", "install"]',
      '["mqtt", "status", "--json"]',
      '["mqtt", "uninstall"]',
    ])
    expect(source).not.toMatch(/--force|OpenExternal|WriteFile|Secrets|Terminal/)
  })
})

describe("zone administration", () => {
  test("says the role is off and how a person turns it on", async () => {
    const app = await open("zone")
    expect(shown(app)).toContain("/etc/opencode/mqtt.json")
    expect(shown(app)).toContain("zoneMaster")
  })

  test("with the role on, says what is missing instead of offering it", async () => {
    const app = await open("zone", () => json({ roles: { agent: true, controller: false, zoneMaster: true } }))
    expect(shown(app)).toContain("not available yet")
    const pressed = nodes(app.render()).filter((node) => node.type === "button")
    expect(pressed).toEqual([])
  })

  test("an unreadable state is not shown as a role that is off", async () => {
    const app = await open("zone", () => output("{"))
    expect(shown(app)).toContain("could not be read")
  })
})

describe("menus and languages", () => {
  test("the title bar has both entries, and a pick opens its view", async () => {
    const app = start()
    const buttons = nodes(app.renderSlot()).filter((node) => node.type === "button")
    expect(buttons.map((node) => node.props.key)).toEqual(["mqtt-menu", "mqtt-zone"])
    app.pick("jobs")
    await buttons[0]!.props.onPress({})
    expect(app.menu.anchorKey).toBe("mqtt-menu")
    await app.settle()
    expect(app.dialog?.id).toBe("main")
    expect(shown(app)).toContain("No job")
  })

  test("the button that acts at once has no ellipsis", async () => {
    const app = await open("start")
    const button = nodes(app.render()).find((node) => node.props.key === "mqtt-confirm")
    expect(button?.props.text).toBe("Start listening")
  })

  test("the zone help says that the system file also decides the controllers", async () => {
    const app = await open("zone")
    expect(shown(app)).toContain("must also list the allowed controllers")
  })

  test("the app menu opens its view in the window that has the focus only", async () => {
    const app = start()
    app.focus(false)
    app.clickAppMenu("zone")
    expect(app.dialog).toBeUndefined()
    app.focus(true)
    app.clickAppMenu("zone")
    expect(app.dialog?.id).toBe("zone")
  })

  test("English and French have the same messages and the same placeholders", () => {
    const read = (locale: string) => JSON.parse(readFileSync(path.join(PLUGIN, "locales", `${locale}.json`), "utf8"))
    const [english, french] = [read("en"), read("fr")]
    expect(Object.keys(french).sort()).toEqual(Object.keys(english).sort())
    const holes = (text: string) => (text.match(/{{\w+}}/g) ?? []).sort()
    for (const key of Object.keys(english)) expect(holes(french[key])).toEqual(holes(english[key]))
  })

  test.each(["en", "fr"])("no message is missing in any view (%s)", async (locale) => {
    const reasons = ["busy", "interrupted", "session_missing", "open_failed", "relay_limit", "relay_export", "timeout", "failed", "thread_owned_by_other", "invalid_order"]
    const jobs = ["idle", "running", "waiting", "held"].map((state, index) => job({ state, thread: `t${index}`, mode: index ? "auto" : "plan", reason: reasons[index] }))
    const pending = reasons.map((reason, index) => ({ id: `m${index}`, thread: "t", reason }))
    for (const command of ["status", "jobs", "pending", "check", "settings", "start", "stop", "zone"]) {
      const app = await open(command, (args) => (args.includes("status") ? json({ jobs, pending }) : output("listener: running\npeers: 1\n")), locale)
      app.render()
      if (app.dialog!.id === "confirm") {
        app.press("mqtt-confirm")
        await app.settle()
        app.render()
      }
      expect([...app.missing]).toEqual([])
    }
  })
})
