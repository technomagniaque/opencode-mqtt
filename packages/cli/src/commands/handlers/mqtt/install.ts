import { EOL } from "node:os"
import { Effect } from "effect"
import { Global } from "@opencode/util/global"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { files } from "../../../mqtt/store"
import { unit } from "../../../mqtt/unit"
import { selfCommand } from "../../../util/process"
import { mqttPaths, SERVICE_NAME, toError } from "./common"

async function runSystemctl(args: string[]): Promise<{ code: number; stderr: string }> {
  const child = Bun.spawn(["systemctl", "--user", ...args], {
    stdout: "pipe",
    stderr: "pipe",
  })
  const [code, stderr] = await Promise.all([child.exited, new Response(child.stderr).text()])
  return { code, stderr: stderr.trim() }
}

const handler = Effect.fn("cli.mqtt.install")(function* (
  input: Runtime.Input<typeof Commands.commands.mqtt.commands.install>,
) {
  if (process.platform !== "linux" || !Bun.which("systemctl")) {
    process.stderr.write("systemd user services are not available on this system; use `opencode mqtt run`." + EOL)
    process.exitCode = 1
    return
  }

  const global = yield* Global.Service
  const paths = mqttPaths(global)
  const content = unit({ command: selfCommand() })
  const existing = yield* Effect.tryPromise({
    try: () => files.read(paths.unit),
    catch: toError,
  })
  const replaced = existing !== undefined && existing !== content

  if (replaced) {
    if (!input.force) {
      process.stderr.write(`Refusing to overwrite existing different unit at ${paths.unit}; pass --force.` + EOL)
      process.exitCode = 1
      return
    }
    const backup = `${paths.unit}.bak-${Date.now()}`
    yield* Effect.tryPromise({
      try: () => files.move(paths.unit, backup),
      catch: toError,
    })
    process.stdout.write(`Saved previous unit to ${backup}${EOL}`)
  }

  yield* Effect.tryPromise({
    try: () => files.write(paths.unit, content),
    catch: toError,
  })
  const reload = yield* Effect.tryPromise({
    try: () => runSystemctl(["daemon-reload"]),
    catch: toError,
  })
  if (reload.code !== 0) {
    process.stderr.write(`systemctl --user daemon-reload failed: ${reload.stderr || reload.code}${EOL}`)
    process.exitCode = 1
    return
  }
  const enableArgs = existing !== undefined ? ["enable", SERVICE_NAME] : ["enable", "--now", SERVICE_NAME]
  const enable = yield* Effect.tryPromise({
    try: () => runSystemctl(enableArgs),
    catch: toError,
  })
  if (enable.code !== 0) {
    process.stderr.write(`systemctl --user ${enableArgs.join(" ")} failed: ${enable.stderr || enable.code}${EOL}`)
    process.exitCode = 1
    return
  }
  if (existing !== undefined) {
    const restart = yield* Effect.tryPromise({
      try: () => runSystemctl(["restart", SERVICE_NAME]),
      catch: toError,
    })
    if (restart.code !== 0) {
      process.stderr.write(`systemctl --user restart failed: ${restart.stderr || restart.code}${EOL}`)
      process.exitCode = 1
      return
    }
  }
  process.stdout.write(`Installed and started ${SERVICE_NAME}${EOL}`)
  process.stdout.write("Note: to keep listening without an open login session, run `loginctl enable-linger`." + EOL)
})

export default Runtime.handler(Commands.commands.mqtt.commands.install, (input) =>
  handler(input).pipe(
    Effect.catch((error) =>
      Effect.sync(() => {
        process.stderr.write(toError(error).message + EOL)
        process.exitCode = 1
      }),
    ),
  ),
)
