import { describe, expect, test } from "bun:test"
import { mkdir, readdir, stat, symlink } from "node:fs/promises"
import path from "node:path"
import { files } from "../../src/mqtt/store"
import { tmpdir } from "../fixture/tmpdir"

describe("files", () => {
  test("writes whole, for the owner only, and leaves nothing beside", async () => {
    await using directory = await tmpdir()
    const file = path.join(directory.path, "state", "jobs.json")
    await files.write(file, "one")
    await files.write(file, "two")
    expect(await files.read(file)).toBe("two")
    expect(await files.list(path.dirname(file))).toEqual(["jobs.json"])
    if (process.platform === "win32") return
    expect((await stat(file)).mode & 0o777).toBe(0o600)
    expect((await stat(path.dirname(file))).mode & 0o777).toBe(0o700)
  })

  test("a failed write keeps the previous text", async () => {
    await using directory = await tmpdir()
    const file = path.join(directory.path, "jobs.json")
    await mkdir(path.join(file, "occupied"), { recursive: true })
    await expect(files.write(file, "x")).rejects.toThrow()
    expect(await readdir(file)).toEqual(["occupied"])
    expect(await readdir(directory.path)).toEqual(["jobs.json"])
  })

  test("missing is not the same as unreadable", async () => {
    await using directory = await tmpdir()
    expect(await files.read(path.join(directory.path, "none"))).toBeUndefined()
    expect(await files.list(path.join(directory.path, "none"))).toEqual([])
    // A folder where a file is expected: an error, never "no file".
    await expect(files.read(directory.path)).rejects.toThrow()
  })

  test("moves aside, and resolves links", async () => {
    await using directory = await tmpdir()
    const from = path.join(directory.path, "a")
    await files.write(from, "text")
    await files.move(from, path.join(directory.path, "b"))
    expect(await files.list(directory.path)).toEqual(["b"])
    if (process.platform !== "win32") await symlink("/", path.join(directory.path, "link"))
    if (process.platform !== "win32") expect(await files.resolve(path.join(directory.path, "link"))).toBe("/")
    expect(await files.resolve(path.join(directory.path, "none"))).toBeUndefined()
  })
})
