import { EOL } from "node:os"
import { Effect } from "effect"
import type { OpenCodeClient } from "@opencode/client/promise"
import { Global } from "@opencode/util/global"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { create } from "../../../mqtt/daemon"
import { connect } from "../../../mqtt/hub"
import { AlreadyRunning, listen } from "../../../mqtt/socket"
import { files } from "../../../mqtt/store"
import { buildFullStatus, connectLocalServer, listenerAddress, loadSettings, mqttPaths, sleepWithAbort } from "./common"

const INITIAL_BACKOFF_MS = 2_000
const MAX_BACKOFF_MS = 30_000
const POLL_INTERVAL_MS = 2_000

export default Runtime.handler(
  Commands.commands.mqtt.commands.run,
  Effect.fn("cli.mqtt.run")(function* () {
    const global = yield* Global.Service
    const paths = mqttPaths(global)
    const connectEffect = connectLocalServer()
    const context = yield* Effect.context<Effect.Services<typeof connectEffect>>()
    const runEffect = Effect.runPromiseWith(context)

    let settings
    try {
      settings = yield* Effect.promise(() => loadSettings(paths))
    } catch (error) {
      process.stderr.write((error instanceof Error ? error.message : "Failed to load MQTT settings") + EOL)
      process.exitCode = 1
      return
    }

    const address = listenerAddress(settings)
    let busSince: string | null = null
    let cachedClient: OpenCodeClient | undefined
    let serverState: { reachable: boolean; version: string | null } = { reachable: false, version: null }

    const getClient = async (): Promise<OpenCodeClient> => {
      if (cachedClient) return cachedClient
      const connected = await runEffect(connectEffect)
      cachedClient = connected.client
      try {
        const info = await cachedClient.server.info({ signal: AbortSignal.timeout(5_000) })
        serverState = { reachable: true, version: info.version }
      } catch {
        serverState = { reachable: false, version: null }
      }
      return cachedClient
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
    })

    const socketListener = yield* Effect.tryPromise({
      try: () =>
        listen(paths.socket, async () =>
          buildFullStatus({
            status: await daemon.status(),
            address,
            busSince,
            server: await probeServer(),
          }),
        ),
      catch: (error) => error,
    }).pipe(
      Effect.catch((error) =>
        Effect.sync(() => {
          const message =
            error instanceof AlreadyRunning
              ? "Another OpenCode MQTT listener is already running"
              : "Failed to open MQTT status socket"
          process.stderr.write(message + EOL)
          process.exitCode = 1
          return undefined
        }),
      ),
    )
    if (!socketListener) return

    const stop = new AbortController()
    const onSignal = () => stop.abort()
    process.once("SIGINT", onSignal)
    process.once("SIGTERM", onSignal)

    try {
      yield* Effect.tryPromise(() => daemon.start())
      // Verify the local shared server configuration up front without printing credentials.
      yield* Effect.tryPromise(() => getClient()).pipe(
        Effect.catch((error) =>
          Effect.logWarning("shared server unavailable at startup", {
            reason: error instanceof Error ? error.message : "unknown",
          }),
        ),
      )
      yield* Effect.logInfo("mqtt listener started", { address })

      let backoff = INITIAL_BACKOFF_MS
      while (!stop.signal.aborted) {
        const connected = yield* Effect.promise(() => daemon.receive())
        if (connected) {
          busSince ??= new Date().toISOString()
          backoff = INITIAL_BACKOFF_MS
          yield* Effect.promise(() => sleepWithAbort(POLL_INTERVAL_MS, stop.signal))
          continue
        }
        busSince = null
        yield* Effect.logWarning("mqtt hub unreachable; retrying", { retryMs: backoff })
        yield* Effect.promise(() => sleepWithAbort(backoff, stop.signal))
        backoff = Math.min(MAX_BACKOFF_MS, backoff * 2)
      }
    } catch (error) {
      process.stderr.write((error instanceof Error ? error.message : "MQTT listener failed") + EOL)
      process.exitCode = 1
    } finally {
      process.off("SIGINT", onSignal)
      process.off("SIGTERM", onSignal)
      yield* Effect.promise(() => socketListener.close().catch(() => {}))
    }
  }),
)
