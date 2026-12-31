import { lstat } from "node:fs/promises"
import { EOL } from "node:os"
import { Effect } from "effect"
import { Global } from "@opencode/util/global"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { visible } from "../../../mqtt/settings"
import { loadSettings, mqttPaths, toError } from "./common"

const exists = (file: string) =>
  Effect.promise(() =>
    lstat(file).then(
      () => true,
      () => false,
    ),
  )

const handler = Effect.fn("cli.mqtt.settings")(function* (
  input: Runtime.Input<typeof Commands.commands.mqtt.commands.settings>,
) {
  const paths = mqttPaths(yield* Global.Service)
  const user = { path: paths.userConfig, exists: yield* exists(paths.userConfig) }
  const system = { path: paths.systemConfig, exists: yield* exists(paths.systemConfig) }
  const files = {
    user,
    system,
    // Without the system file, the user's one still cannot turn a role on.
    roles: system.exists ? ("system" as const) : null,
    coordinators: system.exists ? ("system" as const) : ("user" as const),
  }
  // The error names a file or a field, never its value.
  const result = yield* Effect.tryPromise({
    try: async () => ({ settings: visible(await loadSettings(paths)), error: null }),
    catch: toError,
  }).pipe(Effect.catch((error) => Effect.succeed({ settings: null, error: error.message })))
  if (result.error !== null) process.exitCode = 1

  if (input.json) {
    process.stdout.write(JSON.stringify({ v: 1, files, ...result }) + EOL)
    return
  }
  const describe = (file: typeof user) => `${file.path}${file.exists ? "" : " (missing)"}`
  const lines = [
    `user file: ${describe(user)}`,
    `system file: ${describe(system)}`,
    `roles decided by: ${files.roles ?? "nothing; off without the system file"}`,
    `coordinators decided by: ${files.coordinators}`,
  ]
  if (result.settings) {
    lines.push(
      `directory: ${result.settings.directory}`,
      `directories: ${result.settings.directories.join(", ")}`,
      `write external directories: ${result.settings.write.externalDirectories.join(", ") || "none"}`,
      `model: ${result.settings.model}`,
      `models: ${result.settings.models.join(", ")}`,
      `coordinators: ${result.settings.coordinators.join(", ") || "none"}`,
      `peers: ${result.settings.peers.join(", ") || "none"}`,
    )
  }
  process.stdout.write(lines.join(EOL) + EOL)
  if (result.error !== null) process.stderr.write(`error: ${result.error}${EOL}`)
})

export default Runtime.handler(Commands.commands.mqtt.commands.settings, (input) => handler(input))
