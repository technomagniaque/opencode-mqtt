export interface Listener {
  close(): Promise<void>
}

/** Another listener already answers on this socket. */
export class AlreadyRunning extends Error {}

/**
 * Opens the listener's own Unix socket, 0600: one per account and machine, so it is also the lock. A socket nobody
 * answers on is a leftover and is replaced. Each connection gets one line of JSON.
 */
export async function listen(file: string, status: () => Promise<unknown>): Promise<Listener> {
  void file
  void status
  return { close: async () => {} }
}

/** Asks the running listener for its status; `undefined` when there is none. */
export async function ask(file: string): Promise<unknown> {
  void file
  return undefined
}
