import { EOL } from "node:os"
import { Effect } from "effect"
import { Global } from "@opencode/util/global"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { files } from "../../../mqtt/store"
import { unit } from "../../../mqtt/unit"
import { mqttPaths, SERVICE_NAME } from "./common"

async function runSystemctl(args: string[]): Promise<{ code: number; stderr: string }> {
  const child = Bun.spawn(["systemctl", "--user", ...args], {
    stdout: "pipe",
    stderr: "pipe",
  })
  const [code, stderr] = await Promise.all([child.exited, new Response(child.stderr).text()])
  return { code, stderr: stderr.trim() }
}

export default Runtime.handler(
  Commands.commands.mqtt.commands.install,
  Effect.fn("cli.mqtt.install")(function* (input: Runtime.Input<typeof Commands.commands.mqtt.commands.install>) {
    if (process.platform !== "linux" || !Bun.which("systemctl")) {
      process.stderr.write("systemd user services are not available on this system; use `opencode mqtt run`." + EOL)
      process.exitCode = 1
      return
    }

    const global = yield* Global.Service
    const paths = mqttPaths(global)
    const content = unit({ binary: process.execPath })
    const existing = yield* Effect.promise(() => files.read(paths.unit))

    if (existing !== undefined && existing !== content) {
      if (!input.force) {
        process.stderr.write(`Refusing to overwrite existing different unit at ${paths.unit}; pass --force.` + EOL)
        process.exitCode = 1
        return
      }
      const backup = `${paths.unit}.bak-${Date.now()}`
      yield* Effect.promise(() => files.move(paths.unit, backup))
      process.stdout.write(`Saved previous unit to ${backup}${EOL}`)
    }

    yield* Effect.promise(() => files.write(paths.unit, content))
    const reload = yield* Effect.promise(() => runSystemctl(["daemon-reload"]))
    if (reload.code !== 0) {
      process.stderr.write(`systemctl --user daemon-reload failed: ${reload.stderr || reload.code}${EOL}`)
      process.exitCode = 1
      return
    }
    const enable = yield* Effect.promise(() => runSystemctl(["enable", "--now", SERVICE_NAME]))
    if (enable.code !== 0) {
      process.stderr.write(`systemctl --user enable --now failed: ${enable.stderr || enable.code}${EOL}`)
      process.exitCode = 1
      return
    }
    process.stdout.write(`Installed and started ${SERVICE_NAME}${EOL}`)
    process.stdout.write("Note: to keep listening without an open login session, run `loginctl enable-linger`." + EOL)
  }),
)
