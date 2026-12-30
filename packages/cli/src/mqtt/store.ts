import { randomBytes } from "node:crypto"
import { mkdir, open, readdir, readFile, realpath, rename, unlink } from "node:fs/promises"
import path from "node:path"

/** Every disk access of the listener goes through here. */
export interface Files {
  /** `undefined` only when the file does not exist; any other failure throws. */
  read(file: string): Promise<string | undefined>
  /** All or nothing, 0600, in folders made 0700. */
  write(file: string, text: string): Promise<void>
  /** Names in a folder, sorted; empty when it does not exist. */
  list(directory: string): Promise<string[]>
  move(from: string, to: string): Promise<void>
  /** Absolute path with links resolved; `undefined` when it does not exist. */
  resolve(target: string): Promise<string | undefined>
}

function errorCode(error: unknown): string | undefined {
  return typeof error === "object" && error !== null && "code" in error && typeof error.code === "string"
    ? error.code
    : undefined
}

export const files: Files = {
  async read(file) {
    try {
      return await readFile(file, "utf8")
    } catch (error) {
      if (errorCode(error) === "ENOENT") return undefined
      throw error
    }
  },

  async write(file, text) {
    const directory = path.dirname(file)
    await mkdir(directory, { recursive: true, mode: 0o700 })
    const temporary = path.join(
      directory,
      `.${path.basename(file)}.${process.pid}.${randomBytes(8).toString("hex")}.tmp`,
    )
    const handle = await open(temporary, "wx", 0o600)
    try {
      await handle.writeFile(text, "utf8")
      await handle.chmod(0o600)
      await handle.sync()
    } catch (error) {
      await handle.close().catch(() => {})
      await unlink(temporary).catch(() => {})
      throw error
    }
    await handle.close()
    try {
      await rename(temporary, file)
    } catch (error) {
      await unlink(temporary).catch(() => {})
      throw error
    }
  },

  async list(directory) {
    try {
      const entries = await readdir(directory)
      return entries.toSorted()
    } catch (error) {
      if (errorCode(error) === "ENOENT") return []
      throw error
    }
  },

  async move(from, to) {
    await mkdir(path.dirname(to), { recursive: true, mode: 0o700 })
    await rename(from, to)
  },

  async resolve(target) {
    try {
      return await realpath(target)
    } catch (error) {
      if (errorCode(error) === "ENOENT") return undefined
      throw error
    }
  },
}
