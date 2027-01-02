import { EOL } from "node:os"
import { Effect } from "effect"
import type { OpenCodeClient } from "@opencode/client/promise"
import { Global } from "@opencode/util/global"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { create } from "../../../mqtt/daemon"
import { connect } from "../../../mqtt/hub"
import { AlreadyRunning, listen, type Listener } from "../../../mqtt/socket"
import { files } from "../../../mqtt/store"
import {
  buildFullStatus,
  connectLocalServer,
  listenerAddress,
  loadSettings,
  mqttPaths,
  sleepWithAbort,
  toError,
} from "./common"

const INITIAL_BACKOFF_MS = 2_000
const MAX_BACKOFF_MS = 30_000
const POLL_INTERVAL_MS = 2_000

const handler = Effect.fn("cli.mqtt.run")(function* () {
  const global = yield* Global.Service
  const paths = mqttPaths(global)
  const connectEffect = connectLocalServer()
  const context = yield* Effect.context<Effect.Services<typeof connectEffect>>()
  const runEffect = Effect.runPromiseWith(context)

  const settings = yield* Effect.tryPromise({
    try: () => loadSettings(paths),
    catch: toError,
  })

  const address = listenerAddress(settings)
  let busSince: string | null = null
  let cachedClient: OpenCodeClient | undefined
  let serverState: { reachable: boolean; version: string | null } = { reachable: false, version: null }
  let announcedServerDown = false
  let announcedHubDown = false

  const reportServerDown = (reason: string) => {
    if (announcedServerDown) return
    announcedServerDown = true
    process.stderr.write(`Shared server unavailable: ${reason}${EOL}`)
  }

  const getClient = async (): Promise<OpenCodeClient> => {
    if (cachedClient) {
      try {
        const info = await cachedClient.server.info({ signal: AbortSignal.timeout(2_000) })
        serverState = { reachable: true, version: info.version }
        announcedServerDown = false
        return cachedClient
      } catch {
        cachedClient = undefined
        serverState = { reachable: false, version: null }
      }
    }
    try {
      const connected = await runEffect(connectEffect)
      cachedClient = connected.client
      const info = await cachedClient.server.info({ signal: AbortSignal.timeout(5_000) })
      serverState = { reachable: true, version: info.version }
      announcedServerDown = false
      return cachedClient
    } catch (error) {
      cachedClient = undefined
      serverState = { reachable: false, version: null }
      reportServerDown(toError(error).message)
      throw error
    }
  }

  const probeServer = async () => {
    if (!cachedClient) {
      serverState = { reachable: false, version: null }
      return serverState
    }
    try {
      const info = await cachedClient.server.info({ signal: AbortSignal.timeout(2_000) })
      serverState = { reachable: true, version: info.version }
    } catch {
      cachedClient = undefined
      serverState = { reachable: false, version: null }
    }
    return serverState
  }

  const daemon = create({
    settings,
    state: paths.state,
    hub: () =>
      connect({
        command: settings.hub.command,
        environment: {
          AGENT_KIND: settings.listener,
          AGENT_HOST: settings.host,
          AGENT_MCP_ENDPOINT: "0",
          OPENCODE_PASSWORD: undefined,
        },
      }),
    client: getClient,
    files,
    now: () => Date.now(),
    sleep: sleepWithAbort,
    onNotice: (message) => process.stderr.write(`Notice: ${message}${EOL}`),
  })

  yield* Effect.acquireUseRelease(
    Effect.tryPromise({
      try: () =>
        listen(paths.socket, async () =>
          buildFullStatus({
            status: await daemon.status(),
            address,
            busSince,
            server: await probeServer(),
          }),
        ),
      catch: (error) =>
        new Error(
          error instanceof AlreadyRunning
            ? "Another OpenCode MQTT listener is already running"
            : `Failed to open MQTT status socket: ${toError(error).message}`,
        ),
    }),
    () =>
      Effect.gen(function* () {
        const stop = new AbortController()
        const onSignal = () => stop.abort()
        process.once("SIGINT", onSignal)
        process.once("SIGTERM", onSignal)
        let control: Listener | undefined

        try {
          yield* Effect.tryPromise({
            try: () => daemon.start(),
            catch: toError,
          })
          control = yield* Effect.tryPromise({
            try: () =>
              listen(
                paths.control,
                async (request) => {
                  const thread =
                    typeof request === "object" && request !== null && "release" in request
                      ? request.release
                      : undefined
                  if (typeof thread !== "string") throw new Error("Unknown request")
                  return daemon.release(thread)
                },
                { request: true },
              ),
            catch: toError,
          })
          // Verify the local shared server configuration up front without printing credentials.
          yield* Effect.tryPromise({
            try: () => getClient(),
            catch: toError,
          }).pipe(
            Effect.catch((error) =>
              Effect.logWarning("shared server unavailable at startup", {
                reason: error.message,
              }),
            ),
          )
          yield* Effect.logInfo("mqtt listener started", { address })

          let backoff = INITIAL_BACKOFF_MS
          while (!stop.signal.aborted) {
            const connected = yield* Effect.tryPromise({
              try: () => daemon.receive(),
              catch: toError,
            }).pipe(Effect.catch(() => Effect.succeed(false)))
            if (connected) {
              if (announcedHubDown) {
                announcedHubDown = false
                process.stderr.write(`MQTT hub connected${EOL}`)
              }
              busSince ??= new Date().toISOString()
              backoff = INITIAL_BACKOFF_MS
              yield* Effect.promise(() => sleepWithAbort(POLL_INTERVAL_MS, stop.signal))
              continue
            }
            busSince = null
            if (!announcedHubDown) {
              announcedHubDown = true
              process.stderr.write(`MQTT hub unreachable; retrying in ${Math.round(backoff / 1_000)}s${EOL}`)
            }
            yield* Effect.logWarning("mqtt hub unreachable; retrying", { retryMs: backoff })
            yield* Effect.promise(() => sleepWithAbort(backoff, stop.signal))
            backoff = Math.min(MAX_BACKOFF_MS, backoff * 2)
          }
        } finally {
          stop.abort()
          yield* Effect.promise(() => daemon.close().catch(() => {}))
          if (control) yield* Effect.promise(() => control!.close().catch(() => {}))
          process.off("SIGINT", onSignal)
          process.off("SIGTERM", onSignal)
        }
      }),
    (socketListener) => Effect.promise(() => socketListener.close().catch(() => {})),
  )
})

export default Runtime.handler(Commands.commands.mqtt.commands.run, () =>
  handler().pipe(
    Effect.catch((error) =>
      Effect.sync(() => {
        process.stderr.write(toError(error).message + EOL)
        process.exitCode = 1
      }),
    ),
  ),
)
