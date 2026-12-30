import { EOL } from "node:os"
import { Effect } from "effect"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { SERVICE_NAME } from "./common"

async function runSystemctl(args: string[]): Promise<{ code: number; stderr: string }> {
  const child = Bun.spawn(["systemctl", "--user", ...args], {
    stdout: "pipe",
    stderr: "pipe",
  })
  const [code, stderr] = await Promise.all([child.exited, new Response(child.stderr).text()])
  return { code, stderr: stderr.trim() }
}

export default Runtime.handler(
  Commands.commands.mqtt.commands.uninstall,
  Effect.fn("cli.mqtt.uninstall")(function* () {
    if (process.platform !== "linux" || !Bun.which("systemctl")) {
      process.stderr.write("systemd user services are not available on this system." + EOL)
      process.exitCode = 1
      return
    }
    const result = yield* Effect.promise(() => runSystemctl(["disable", "--now", SERVICE_NAME]))
    if (result.code !== 0) {
      process.stderr.write(`systemctl --user disable --now failed: ${result.stderr || result.code}${EOL}`)
      process.exitCode = 1
      return
    }
    process.stdout.write(`Stopped and disabled ${SERVICE_NAME}. Settings, state, and archives were kept.${EOL}`)
  }),
)
