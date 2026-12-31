import { lstat, readFile } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { Effect } from "effect"
import { Service } from "@opencode/client/effect/service"
import { OpenCode, type OpenCodeClient } from "@opencode/client/promise"
import type { Global } from "@opencode/util/global"
import { parse, type Settings } from "../../../mqtt/settings"
import { requireLoopback } from "../../../mqtt/server"
import type { Status } from "../../../mqtt/daemon"
import { ServerConnection } from "../../../services/server-connection"
import { ServiceConfig } from "../../../services/service-config"
import { OPENCODE_VERSION } from "../../../version"

export const SYSTEM_CONFIG_PATH = "/etc/opencode/mqtt.json"
export const SERVICE_NAME = "opencode-mqtt.service"

export class ServiceDisabledError extends Error {
  readonly _tag = "ServiceDisabledError"
}

export type MqttPaths = {
  userConfig: string
  systemConfig: string
  state: string
  socket: string
  /** Requests that change something; the other socket only tells. */
  control: string
  unit: string
}

export type FullStatus = Omit<Status, "bus" | "jobs"> & {
  version: string
  address: string
  /** What the listener can be asked for, so that an interface never offers what an older one lacks. */
  can: string[]
  bus: { connected: boolean; since: string | null; outbox: number; delayed: number }
  server: { reachable: boolean; version: string | null }
  jobs: Array<Status["jobs"][number] & { reason: Status["pending"][number]["reason"] | null }>
}

export function mqttPaths(global: Global.Interface): MqttPaths {
  const state = path.join(global.state, "mqtt")
  return {
    userConfig: path.join(global.config, "mqtt.json"),
    systemConfig: SYSTEM_CONFIG_PATH,
    state,
    socket: path.join(state, "mqtt.sock"),
    control: path.join(state, "control.sock"),
    unit: path.join(global.home, ".config", "systemd", "user", SERVICE_NAME),
  }
}

export function shortHostname(): string {
  return os.hostname().split(".", 1)[0] || "localhost"
}

export function systemTimezone(): string {
  return Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC"
}

export function listenerAddress(settings: Settings): string {
  return `${settings.listener}@${settings.host}`
}

export function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error))
}

function errorCode(error: unknown): string | undefined {
  return typeof error === "object" && error !== null && "code" in error && typeof error.code === "string"
    ? error.code
    : undefined
}

async function assertSystemFileProtected(file: string): Promise<boolean> {
  let info
  try {
    info = await lstat(file)
  } catch (error) {
    if (errorCode(error) === "ENOENT") return false
    throw new Error(`Could not stat ${file}`)
  }
  if (!info.isFile() || info.uid !== 0 || (info.mode & 0o022) !== 0) {
    throw new Error(`System MQTT settings at ${file} must be a regular file owned by root and not writable by others`)
  }
  const parentInfo = await lstat(path.dirname(file)).catch(() => undefined)
  if (!parentInfo || !parentInfo.isDirectory() || parentInfo.uid !== 0 || (parentInfo.mode & 0o022) !== 0) {
    throw new Error(`System MQTT settings directory for ${file} must be owned by root and not writable by others`)
  }
  return true
}

async function readJsonFile(file: string, optional: boolean): Promise<unknown> {
  if (optional) {
    const present = await assertSystemFileProtected(file)
    if (!present) return undefined
  }
  let raw: string
  try {
    raw = await readFile(file, "utf8")
  } catch (error) {
    if (optional && errorCode(error) === "ENOENT") return undefined
    throw new Error(`Could not read ${file}`)
  }
  try {
    return JSON.parse(raw)
  } catch {
    throw new Error(`Invalid JSON in ${file}`)
  }
}

export async function loadSettings(paths: MqttPaths): Promise<Settings> {
  const user = await readJsonFile(paths.userConfig, false)
  const system = await readJsonFile(paths.systemConfig, true)
  return parse({
    user,
    system,
    hostname: shortHostname(),
    timezone: systemTimezone(),
  })
}

export const connectLocalServer = Effect.fn("cli.mqtt.connect-local-server")(function* () {
  const serviceConfig = yield* ServiceConfig.read()
  if (serviceConfig.disabled === true) {
    return yield* Effect.fail(
      new ServiceDisabledError("Background service is disabled; refusing to start a private server"),
    )
  }
  const resolved = yield* ServerConnection.resolve({ mismatch: "ignore" })
  requireLoopback(resolved.endpoint.url)
  const client: OpenCodeClient = OpenCode.make({
    baseUrl: resolved.endpoint.url,
    headers: Service.headers(resolved.endpoint),
  })
  return { url: resolved.endpoint.url, client }
})

export function buildFullStatus(input: {
  status: Status
  address: string
  busSince: string | null
  server: { reachable: boolean; version: string | null }
}): FullStatus {
  return {
    v: 1,
    version: OPENCODE_VERSION,
    address: input.address,
    can: ["release"],
    roles: input.status.roles,
    bus: {
      connected: input.status.bus.connected,
      since: input.busSince,
      outbox: input.status.bus.outbox ?? 0,
      delayed: input.status.bus.delayed ?? 0,
    },
    server: input.server,
    jobs: input.status.jobs.map((job) => ({
      ...job,
      reason: input.status.pending.findLast((item) => item.thread === job.thread)?.reason ?? null,
    })),
    pending: input.status.pending,
    zone: input.status.zone,
  }
}

export async function sleepWithAbort(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (milliseconds <= 0 || signal?.aborted) return
  await new Promise<void>((resolve) => {
    const onAbort = () => {
      clearTimeout(timer)
      resolve()
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort)
      resolve()
    }, milliseconds)
    signal?.addEventListener("abort", onAbort, { once: true })
  })
}
