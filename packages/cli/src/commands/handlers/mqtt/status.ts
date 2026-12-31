import { EOL } from "node:os"
import { Effect } from "effect"
import { Global } from "@opencode/util/global"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { ask } from "../../../mqtt/socket"
import { OPENCODE_VERSION } from "../../../version"
import { type FullStatus, listenerAddress, loadSettings, mqttPaths, toError } from "./common"

function offlineStatus(address: string, roles: { controller: boolean; zoneMaster: boolean }): FullStatus {
  return {
    v: 1,
    version: OPENCODE_VERSION,
    address,
    can: [],
    roles: { agent: true, ...roles },
    bus: { connected: false, since: null, outbox: 0, delayed: 0 },
    server: { reachable: false, version: null },
    jobs: [],
    pending: [],
    zone: null,
  }
}

const handler = Effect.fn("cli.mqtt.status")(function* (
  input: Runtime.Input<typeof Commands.commands.mqtt.commands.status>,
) {
  const global = yield* Global.Service
  const paths = mqttPaths(global)
  const answer = yield* Effect.tryPromise({
    try: () => ask(paths.socket),
    catch: toError,
  }).pipe(Effect.catch(() => Effect.succeed(undefined)))

  if (answer && typeof answer === "object") {
    if (input.json) {
      process.stdout.write(JSON.stringify(answer) + EOL)
      return
    }
    const status = answer as FullStatus
    process.stdout.write(
      [
        `listener: running (${status.address})`,
        `version: ${status.version}`,
        `roles: agent=true controller=${status.roles.controller} zoneMaster=${status.roles.zoneMaster}`,
        `bus: ${status.bus.connected ? "connected" : "disconnected"}${status.bus.since ? ` since ${status.bus.since}` : ""}${status.bus.delayed > 0 ? ` (${status.bus.delayed} delayed send(s))` : ""}`,
        `server: ${status.server.reachable ? `reachable (${status.server.version ?? "unknown"})` : "unreachable"}`,
        `jobs: ${status.jobs.length}`,
        `pending: ${status.pending.length}`,
      ].join(EOL) + EOL,
    )
    return
  }

  const settings = yield* Effect.tryPromise({
    try: () => loadSettings(paths),
    catch: toError,
  }).pipe(Effect.catch(() => Effect.succeed(undefined)))
  const fallback = offlineStatus(
    settings ? listenerAddress(settings) : "",
    settings ? settings.roles : { controller: false, zoneMaster: false },
  )
  process.exitCode = 1
  if (input.json) {
    process.stdout.write(JSON.stringify(fallback) + EOL)
    return
  }
  process.stdout.write(`listener: stopped${EOL}`)
})

export default Runtime.handler(Commands.commands.mqtt.commands.status, (input) =>
  handler(input).pipe(
    Effect.catch((error) =>
      Effect.sync(() => {
        process.stderr.write(toError(error).message + EOL)
        process.exitCode = 1
      }),
    ),
  ),
)
