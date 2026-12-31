import { EOL } from "node:os"
import path from "node:path"
import { confirm, isCancel } from "@clack/prompts"
import { Effect } from "effect"
import { Global } from "@opencode/util/global"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { release, type ReleaseAnswer, type ReleaseRefusal } from "../../../mqtt/release"
import { AlreadyRunning, ask, listen } from "../../../mqtt/socket"
import { isValidStore, normalizeStore } from "../../../mqtt/state"
import { files } from "../../../mqtt/store"
import { type MqttPaths, mqttPaths, toError } from "./common"

const REFUSALS: Record<ReleaseRefusal, string> = {
  unknown_thread: "No job has this thread.",
  not_owned: "This thread has no owner already.",
  busy: "An order on this thread is not finished. Try again once it is.",
  write_running: "A job that can write is running. Try again once it is finished.",
}

function isAnswer(value: unknown): value is ReleaseAnswer {
  if (typeof value !== "object" || value === null || !("ok" in value)) return false
  if (value.ok === true) return "owner" in value && typeof value.owner === "string"
  return "reason" in value && typeof value.reason === "string" && Object.hasOwn(REFUSALS, value.reason)
}

/** With no listener, its lock is held for the time of the change so that none can start on the old state. */
async function releaseOffline(paths: MqttPaths, thread: string): Promise<ReleaseAnswer> {
  const table = path.join(paths.state, "jobs.json")
  if ((await files.read(table)) === undefined) return { ok: false, reason: "unknown_thread" }
  const lock = await listen(paths.socket, async () => {
    throw new Error("Not a listener")
  }).catch((error: unknown) => {
    throw error instanceof AlreadyRunning
      ? new Error("The running listener did not answer. If it is older than this command, restart it, then try again.")
      : error
  })
  try {
    const state = readTable((await files.read(table)) ?? "")
    const result = release(state, thread)
    if (!result.ok) return result
    await files.write(table, JSON.stringify(result.state))
    return { ok: true, owner: result.owner }
  } finally {
    await lock.close()
  }
}

function readTable(raw: string) {
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {}
  if (!isValidStore(parsed))
    throw new Error("The table of jobs is damaged, or from a later version. Nothing was changed.")
  return normalizeStore(parsed)
}

const handler = Effect.fn("cli.mqtt.release")(function* (
  input: Runtime.Input<typeof Commands.commands.mqtt.commands.release>,
) {
  // The shell tool sets it in every command a model runs.
  if (process.env.OPENCODE_SESSION_ID) {
    return yield* Effect.fail(new Error("Only a person can release a thread, from their own terminal or interface."))
  }
  if (!input.yes) {
    if (!process.stdin.isTTY || !process.stdout.isTTY) {
      return yield* Effect.fail(new Error("Releasing a thread needs a person to confirm it in a terminal."))
    }
    const agreed = yield* Effect.promise(() =>
      confirm({
        message: `Release ${JSON.stringify(input.thread)}? The next allowed controller to send an order on it takes over its conversation.`,
        initialValue: false,
      }),
    )
    if (isCancel(agreed) || !agreed) {
      process.exitCode = 1
      return
    }
  }
  const paths = mqttPaths(yield* Global.Service)
  const answer = yield* Effect.tryPromise({
    try: async () => {
      const answered = await ask(paths.control, { release: input.thread })
      return isAnswer(answered) ? answered : releaseOffline(paths, input.thread)
    },
    catch: toError,
  })
  if (!answer.ok) return yield* Effect.fail(new Error(REFUSALS[answer.reason]))
  process.stdout.write(`Released. ${answer.owner} no longer owns this thread.${EOL}`)
})

export default Runtime.handler(Commands.commands.mqtt.commands.release, (input) =>
  handler(input).pipe(
    Effect.catch((error) =>
      Effect.sync(() => {
        process.stderr.write(toError(error).message + EOL)
        process.exitCode = 1
      }),
    ),
  ),
)
