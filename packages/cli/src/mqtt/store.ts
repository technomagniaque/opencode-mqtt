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

export const files: Files = {
  read: async () => undefined,
  write: async () => {},
  list: async () => [],
  move: async () => {},
  resolve: async () => undefined,
}
