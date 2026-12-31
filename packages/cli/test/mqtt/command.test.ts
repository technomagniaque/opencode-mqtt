import { afterEach, describe, expect, test } from "bun:test"
import { chmod, mkdir, mkdtemp, readFile, realpath, rm, stat, writeFile } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { loadSettings } from "../../src/commands/handlers/mqtt/common"
import { unit } from "../../src/mqtt/unit"
import { order } from "./world"

const root = path.resolve(import.meta.dir, "../..")
const cleanups: (() => Promise<unknown> | void)[] = []

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).toReversed()) await cleanup()
})

/** A home of its own: the command never sees the account that runs the tests. */
async function home(settings?: Record<string, unknown>, extra: Record<string, string> = {}) {
  const dir = await realpath(await mkdtemp(path.join(os.tmpdir(), "opencode-mqtt-")))
  cleanups.push(() => rm(dir, { recursive: true, force: true }))
  const bin = path.join(dir, "bin")
  const config = path.join(dir, ".config", "opencode")
  await Promise.all(
    [bin, config, path.join(dir, "work"), path.join(dir, "inbox")].map((it) => mkdir(it, { recursive: true })),
  )
  await writeFile(path.join(bin, "systemctl"), `#!/bin/sh\necho "$*" >> "${dir}/systemctl.log"\n`)
  await chmod(path.join(bin, "systemctl"), 0o755)
  if (settings) await writeFile(path.join(config, "mqtt.json"), JSON.stringify(settings))
  const env = {
    PATH: `${bin}:${process.env.PATH}`,
    HOME: dir,
    XDG_CONFIG_HOME: path.join(dir, ".config"),
    XDG_STATE_HOME: path.join(dir, ".local", "state"),
    XDG_DATA_HOME: path.join(dir, ".local", "share"),
    XDG_CACHE_HOME: path.join(dir, ".cache"),
    OPENCODE_DISABLE_AUTOUPDATE: "1",
    OPENCODE_DISABLE_MODELS_FETCH: "1",
    RELAY_HOME: dir,
    ...extra,
  }
  const start = (...args: string[]) =>
    Bun.spawn([process.execPath, "src/index.ts", ...args], { cwd: root, env, stdout: "pipe", stderr: "pipe" })
  const run = async (...args: string[]) => {
    const child = start(...args)
    const [stdout, stderr, code] = await Promise.all([
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
      child.exited,
    ])
    return { stdout, stderr, code }
  }
  return { dir, config, start, run, unit: path.join(dir, ".config", "systemd", "user", "opencode-mqtt.service") }
}

const minimal = (dir: string) => ({ model: "fake/m", directory: path.join(dir, "work") })

describe("settings that cannot be used", () => {
  test("run names the wrong field, without a stack trace", async () => {
    const it = await home({ model: "fake/m" })
    const result = await it.run("mqtt", "run")
    expect(result.code).toBe(1)
    expect(result.stderr).toContain("Invalid setting: directory")
    expect(result.stderr).not.toMatch(/^\s+at /m)
  }, 30_000)

  test("check names the wrong field", async () => {
    const it = await home({ model: "fake/m" })
    const result = await it.run("mqtt", "check")
    expect(result.code).toBe(1)
    expect(result.stderr).toContain("Invalid setting: directory")
  }, 30_000)

  // Root owns whatever it writes, so there is nothing to tell apart.
  test.skipIf(process.getuid?.() === 0)("a system file this account can change does not decide roles", async () => {
    const it = await home()
    const userConfig = path.join(it.config, "mqtt.json")
    const systemConfig = path.join(it.dir, "system.json")
    await writeFile(userConfig, JSON.stringify(minimal(it.dir)))
    await writeFile(systemConfig, JSON.stringify({ roles: { controller: true }, coordinators: ["agent-lead"] }))
    const loaded = await loadSettings({
      userConfig,
      systemConfig,
      state: it.dir,
      socket: "",
      control: "",
      unit: "",
    }).catch(() => undefined)
    expect(loaded?.roles.controller ?? false).toBe(false)
  })
})

describe("install", () => {
  test("writes a unit that starts this command, or refuses", async () => {
    const it = await home()
    const result = await it.run("mqtt", "install")
    const unit = await readFile(it.unit, "utf8").catch(() => undefined)
    if (unit === undefined) return expect(result.code).not.toBe(0)
    // Run from source, the executable is Bun: without the entry point, the service would start Bun alone.
    expect(unit).toContain(path.join("src", "index.ts"))
  }, 30_000)

  test("with a new unit restarts a listener that runs the old one", async () => {
    const it = await home()
    await mkdir(path.dirname(it.unit), { recursive: true })
    await writeFile(it.unit, "[Service]\nExecStart=/old\n")
    const result = await it.run("mqtt", "install", "--force")
    const calls = await readFile(path.join(it.dir, "systemctl.log"), "utf8").catch(() => "")
    expect(result.code !== 0 || /restart/.test(calls)).toBe(true)
  }, 30_000)
})

test("stopping the service is not a failure", async () => {
  const it = await home()
  await writeFile(
    path.join(it.config, "mqtt.json"),
    JSON.stringify({ ...minimal(it.dir), hub: { command: ["/nonexistent"] } }),
  )
  cleanups.push(() => it.run("service", "stop"))
  const child = it.start("mqtt", "run")
  const socket = path.join(it.dir, ".local", "state", "opencode", "mqtt", "mqtt.sock")
  for (let round = 0; round < 60 && !(await stat(socket).catch(() => undefined)); round++) await Bun.sleep(250)
  await Bun.sleep(3_000)
  child.kill("SIGTERM")
  const code = await child.exited
  // systemd counts any exit code but 0 as a failure, unless the unit says otherwise.
  expect(code === 0 || unit({ binary: "/opencode" }).includes(`SuccessExitStatus=${code}`)).toBe(true)
}, 60_000)

describe("settings", () => {
  test("are shown without the hub command, and with who decides", async () => {
    const it = await home()
    const secret = { hub: { command: ["relay", "--password=hunter2"] }, coordinators: ["agent-lead"] }
    await writeFile(path.join(it.config, "mqtt.json"), JSON.stringify({ ...minimal(it.dir), ...secret }))
    const result = await it.run("mqtt", "settings", "--json")
    expect(result.code).toBe(0)
    expect(result.stdout).not.toMatch(/hub|relay|hunter2/)
    expect(JSON.parse(result.stdout)).toMatchObject({
      v: 1,
      files: {
        user: { path: path.join(it.config, "mqtt.json"), exists: true },
        system: { path: "/etc/opencode/mqtt.json", exists: false },
        roles: null,
        coordinators: "user",
      },
      settings: { directory: path.join(it.dir, "work"), model: "fake/m", coordinators: ["agent-lead"] },
      error: null,
    })
    expect((await it.run("mqtt", "settings")).stdout).not.toMatch(/hub|relay|hunter2/)
  }, 30_000)

  test("that are wrong still tell where the files are, and never a value", async () => {
    const it = await home({ model: "hunter2" })
    const result = await it.run("mqtt", "settings", "--json")
    expect(result.code).toBe(1)
    expect(JSON.parse(result.stdout)).toMatchObject({
      files: { user: { exists: true } },
      settings: null,
      error: "Invalid setting: model",
    })
    expect(result.stdout + result.stderr).not.toContain("hunter2")
  }, 30_000)
})

describe("release, without a listener", () => {
  const job = { thread: "--thread 1", direction: "in", owner: "agent-lead", peer: "x", session: "ses_1", mode: "plan" }
  async function stopped(extra?: Record<string, string>, orders = {}) {
    const it = await home(undefined, extra)
    const table = path.join(it.dir, ".local", "state", "opencode", "mqtt", "jobs.json")
    const rest = { turns: 1, maxTurns: 12, state: "idle", since: "2026-01-05T17:00:00Z", relays: [] }
    await mkdir(path.dirname(table), { recursive: true })
    await writeFile(
      table,
      JSON.stringify({ v: 1, jobs: [{ ...job, ...rest }], pending: [], orders, seen: [], outbox: [] }),
    )
    return { ...it, owner: async () => JSON.parse(await readFile(table, "utf8")).jobs[0].owner }
  }

  test("changes the table on disk, once a person has confirmed", async () => {
    const it = await stopped()
    const result = await it.run("mqtt", "release", "--yes", "--", job.thread)
    expect(result).toMatchObject({ code: 0, stdout: expect.stringContaining("agent-lead") })
    expect(await it.owner()).toBe("")
    expect((await it.run("mqtt", "release", "--yes", "--", job.thread)).code).toBe(1)
  }, 30_000)

  test("without a terminal or a confirmation, changes nothing", async () => {
    const it = await stopped()
    const result = await it.run("mqtt", "release", "--", job.thread)
    expect(result).toMatchObject({ code: 1, stderr: expect.stringContaining("person") })
    expect(await it.owner()).toBe("agent-lead")
  }, 30_000)

  test("from a command that a model runs, changes nothing", async () => {
    const it = await stopped({ OPENCODE_SESSION_ID: "ses_1" })
    const result = await it.run("mqtt", "release", "--yes", "--", job.thread)
    expect(result).toMatchObject({ code: 1, stderr: expect.stringContaining("Only a person") })
    expect(await it.owner()).toBe("agent-lead")
  }, 30_000)

  test("while a turn that can write was left unfinished, changes nothing", async () => {
    const it = await stopped({}, { o: { id: "o", kind: "order", thread: "other", mode: "auto", phase: "envoyé" } })
    expect((await it.run("mqtt", "release", "--yes", "--", job.thread)).code).toBe(1)
    expect(await it.owner()).toBe("agent-lead")
  }, 30_000)
})

describe("the shared server", () => {
  /** A model that answers at once, or after five seconds when asked to be slow. */
  function model() {
    const server = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      async fetch(request) {
        const slow = (await request.text()).includes("slowly")
        if (slow) await Bun.sleep(5_000)
        const chunk = (delta: object, finish_reason: string | null) =>
          `data: ${JSON.stringify({ id: "c", object: "chat.completion.chunk", created: 1, model: "m", choices: [{ index: 0, delta, finish_reason }] })}\n\n`
        return new Response(
          `${chunk({ role: "assistant", content: "answer" }, null)}${chunk({}, "stop")}data: [DONE]\n\n`,
          { headers: { "content-type": "text/event-stream" } },
        )
      },
    })
    cleanups.push(() => server.stop(true))
    return server.port
  }

  async function listening() {
    const it = await home()
    const relay = path.join(import.meta.dir, "fixture-relay-files.ts")
    await writeFile(
      path.join(it.config, "mqtt.json"),
      JSON.stringify({
        ...minimal(it.dir),
        host: "box",
        hub: { command: [process.execPath, relay] },
        coordinators: ["agent-lead"],
        timeout: 20,
      }),
    )
    await writeFile(
      path.join(it.config, "opencode.json"),
      JSON.stringify({
        update: "disable",
        model: "fake/m",
        providers: {
          fake: {
            name: "Fake",
            package: "aisdk:@ai-sdk/openai-compatible",
            settings: { baseURL: `http://127.0.0.1:${model()}/v1`, apiKey: "none" },
            models: { m: { name: "M" } },
          },
        },
      }),
    )
    cleanups.push(() => it.run("service", "stop"))
    const daemon = it.start("mqtt", "run")
    cleanups.push(async () => {
      daemon.kill()
      await daemon.exited
    })
    const send = (id: string, text: string) =>
      writeFile(
        path.join(it.dir, "inbox", `${Date.now()}-${id}.json`),
        JSON.stringify(order(id, { text, thread: `thread-${id}` })),
      )
    const answer = async (id: string) => {
      for (let round = 0; round < 90; round++) {
        const sent = await readFile(path.join(it.dir, "sent.jsonl"), "utf8").catch(() => "")
        const found = sent
          .split("\n")
          .filter(Boolean)
          .map((line) => JSON.parse(line) as { text: string; data?: Record<string, unknown> })
          .find((item) => item.data?.reply_to === id)
        if (found) return found
        await Bun.sleep(500)
      }
      return undefined
    }
    return { ...it, send, answer }
  }

  test("stopped between two orders is started again for the second", async () => {
    const it = await listening()
    await it.send("a", "first")
    expect(await it.answer("a")).toMatchObject({ data: { ok: true } })
    await it.run("service", "stop")
    await it.send("b", "second")
    expect(await it.answer("b")).toMatchObject({ data: { ok: true } })
  }, 120_000)

  test("the running listener releases a thread, and says that it can", async () => {
    const it = await listening()
    await it.send("a", "first")
    expect(await it.answer("a")).toMatchObject({ data: { ok: true } })
    const jobs = async () => JSON.parse((await it.run("mqtt", "status", "--json")).stdout)
    expect(await jobs()).toMatchObject({ can: ["release"], jobs: [{ thread: "thread-a", owner: "agent-lead" }] })
    expect(await it.run("mqtt", "release", "--yes", "--", "thread-a")).toMatchObject({ code: 0 })
    expect(await jobs()).toMatchObject({ jobs: [{ thread: "thread-a", owner: "" }] })
  }, 120_000)
})
