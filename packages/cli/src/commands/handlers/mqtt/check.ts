import { constants } from "node:fs"
import { access, readFile } from "node:fs/promises"
import { EOL } from "node:os"
import path from "node:path"
import { Effect } from "effect"
import { parse as parseJsonc, type ParseError } from "jsonc-parser"
import { Service } from "@opencode/client/effect/service"
import { OpenCode } from "@opencode/client/promise"
import { Global } from "@opencode/util/global"
import { Commands } from "../../commands"
import { Runtime } from "../../../framework/runtime"
import { requireLoopback } from "../../../mqtt/server"
import { ask } from "../../../mqtt/socket"
import { ServiceConfig } from "../../../services/service-config"
import { decodePolicy } from "../../../services/updater"
import { OPENCODE_VERSION } from "../../../version"
import { listenerAddress, loadSettings, mqttPaths, toError } from "./common"

const CONFIG_FILES = ["config.json", "opencode.json", "opencode.jsonc"] as const

function isFloatingPluginSpec(spec: string): boolean {
  const trimmed = spec.trim()
  if (trimmed.startsWith("file:") || path.isAbsolute(trimmed)) return false
  if (trimmed.startsWith("git+") || trimmed.startsWith("http://") || trimmed.startsWith("https://")) {
    return !/#[0-9a-f]{40}$/i.test(trimmed)
  }
  const slash = trimmed.lastIndexOf("/")
  const at = trimmed.lastIndexOf("@")
  if (at <= slash) return true
  const version = trimmed.slice(at + 1)
  return !/^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?$/.test(version)
}

async function inspectGlobalConfigs(
  configDir: string,
): Promise<{ updateDisabled: boolean; floatingPlugins: string[] }> {
  let policy: string | undefined
  const floatingPlugins: string[] = []
  for (const name of CONFIG_FILES) {
    let raw: string
    try {
      raw = await readFile(path.join(configDir, name), "utf8")
    } catch {
      continue
    }
    const foundPolicy = decodePolicy(raw)
    if (foundPolicy !== undefined) policy = foundPolicy
    const errors: ParseError[] = []
    const parsed: unknown = parseJsonc(raw, errors, { allowTrailingComma: true })
    if (errors.length > 0 || typeof parsed !== "object" || parsed === null) continue
    const record = parsed as { plugins?: unknown; plugin?: unknown }
    const plugins = Array.isArray(record.plugins)
      ? record.plugins
      : Array.isArray(record.plugin)
        ? record.plugin
        : undefined
    if (!plugins) continue
    for (const item of plugins) {
      const spec =
        typeof item === "string"
          ? item
          : typeof item === "object" && item !== null && "package" in item && typeof item.package === "string"
            ? item.package
            : undefined
      if (spec !== undefined && isFloatingPluginSpec(spec)) {
        floatingPlugins.push(name)
        break
      }
    }
  }
  return { updateDisabled: policy === "disable", floatingPlugins }
}

async function isCommandRunnable(binary: string): Promise<boolean> {
  if (binary.includes("/") || path.isAbsolute(binary)) {
    return access(binary, constants.X_OK).then(
      () => true,
      () => false,
    )
  }
  return Bun.which(binary) !== null
}

const handler = Effect.fn("cli.mqtt.check")(function* () {
  const global = yield* Global.Service
  const paths = mqttPaths(global)
  const errors: string[] = []
  const warnings: string[] = []

  const settings = yield* Effect.tryPromise({
    try: () => loadSettings(paths),
    catch: toError,
  }).pipe(
    Effect.catch((error) =>
      Effect.sync(() => {
        errors.push(error.message)
        return undefined
      }),
    ),
  )

  if (settings) {
    const hubExecutable = settings.hub.command[0]!
    const runnable = yield* Effect.tryPromise({
      try: () => isCommandRunnable(hubExecutable),
      catch: toError,
    }).pipe(Effect.catch(() => Effect.succeed(false)))
    if (!runnable) {
      errors.push(`Hub relay command not found or not executable: ${hubExecutable}`)
    }
  }

  const serviceConfig = yield* ServiceConfig.read().pipe(
    Effect.catch((error) =>
      Effect.sync(() => {
        errors.push(toError(error).message)
        return undefined
      }),
    ),
  )
  if (serviceConfig?.disabled === true) {
    errors.push("Background service is disabled")
  }

  const registration = yield* ServiceConfig.registrationFile().pipe(
    Effect.flatMap((file) => Service.discover({ file })),
    Effect.catch(() => Effect.succeed(undefined)),
  )
  let serverVersion: string | undefined
  if (registration) {
    try {
      requireLoopback(registration.url)
      const client = OpenCode.make({ baseUrl: registration.url, headers: Service.headers(registration) })
      const info = yield* Effect.tryPromise({
        try: () => client.server.info({ signal: AbortSignal.timeout(3_000) }),
        catch: toError,
      })
      serverVersion = info.version
      if (info.version !== OPENCODE_VERSION) {
        warnings.push(`Shared server version (${info.version}) differs from CLI (${OPENCODE_VERSION})`)
      }
    } catch (error) {
      errors.push(toError(error).message)
    }
  } else {
    warnings.push("Shared background server is not running")
  }

  const configAudit = yield* Effect.tryPromise({
    try: () => inspectGlobalConfigs(global.config),
    catch: toError,
  }).pipe(Effect.catch(() => Effect.succeed({ updateDisabled: false, floatingPlugins: [] })))
  if (!configAudit.updateDisabled) {
    warnings.push('Global config does not set "update": "disable"')
  }
  if (configAudit.floatingPlugins.length > 0) {
    warnings.push(`Unpinned plugin versions found in: ${configAudit.floatingPlugins.join(", ")}`)
  }

  const running =
    (yield* Effect.tryPromise({
      try: () => ask(paths.socket),
      catch: toError,
    }).pipe(Effect.catch(() => Effect.succeed(undefined)))) !== undefined

  if (settings) {
    process.stdout.write(`address: ${listenerAddress(settings)}${EOL}`)
    process.stdout.write(`coordinators: ${settings.coordinators.length}${EOL}`)
    process.stdout.write(`peers: ${settings.peers.length}${EOL}`)
    process.stdout.write(
      `roles: agent=true controller=${settings.roles.controller} zoneMaster=${settings.roles.zoneMaster}${EOL}`,
    )
  }
  process.stdout.write(`listener: ${running ? "running" : "stopped"}${EOL}`)
  if (serverVersion) process.stdout.write(`server version: ${serverVersion}${EOL}`)
  for (const warning of warnings) process.stdout.write(`warning: ${warning}${EOL}`)
  for (const error of errors) process.stderr.write(`error: ${error}${EOL}`)

  if (errors.length > 0) process.exitCode = 1
})

export default Runtime.handler(Commands.commands.mqtt.commands.check, () =>
  handler().pipe(
    Effect.catch((error) =>
      Effect.sync(() => {
        process.stderr.write(toError(error).message + EOL)
        process.exitCode = 1
      }),
    ),
  ),
)
