import { expect, test } from "bun:test"
import { stat } from "node:fs/promises"
import path from "node:path"
import { AlreadyRunning, ask, listen } from "../../src/mqtt/socket"
import { tmpdir } from "../fixture/tmpdir"

test.skipIf(process.platform === "win32")("only one listener runs, and it answers with its status", async () => {
  await using directory = await tmpdir()
  const file = path.join(directory.path, "mqtt.sock")
  expect(await ask(file)).toBeUndefined()
  const first = await listen(file, async () => ({ v: 1 }))
  expect(await ask(file)).toEqual({ v: 1 })
  expect((await stat(file)).mode & 0o777).toBe(0o600)
  await expect(listen(file, async () => ({ v: 2 }))).rejects.toBeInstanceOf(AlreadyRunning)
  expect(await ask(file)).toEqual({ v: 1 })
  await first.close()
  const second = await listen(file, async () => ({ v: 2 }))
  expect(await ask(file)).toEqual({ v: 2 })
  await second.close()
})

test.skipIf(process.platform === "win32")("a socket left by a killed listener is replaced", async () => {
  await using directory = await tmpdir()
  const file = path.join(directory.path, "mqtt.sock")
  const script = `require("net").createServer().listen(${JSON.stringify(file)}, () => process.kill(process.pid, "SIGKILL"))`
  await Bun.spawn([process.execPath, "-e", script]).exited
  expect((await stat(file)).isSocket()).toBe(true)
  const listener = await listen(file, async () => ({ v: 1 }))
  expect(await ask(file)).toEqual({ v: 1 })
  await listener.close()
})

test.skipIf(process.platform === "win32")("a file that is not a socket is left alone", async () => {
  await using directory = await tmpdir()
  const file = path.join(directory.path, "mqtt.sock")
  await Bun.write(file, "precious")
  await expect(listen(file, async () => ({ v: 1 }))).rejects.toThrow()
  expect(await Bun.file(file).text()).toBe("precious")
})
