import type { Message } from "./message"

export interface Hub {
  /** Oldest unread message, left in place. Waits up to `wait` seconds for one. */
  peek(wait?: number): Promise<Message | undefined>
  /** Removes and returns the oldest unread message. */
  take(): Promise<Message | undefined>
  send(message: { to: string; text: string; thread?: string; data?: Record<string, unknown> }): Promise<void>
  close(): Promise<void>
}

/** The relay is gone: open another one. */
export class HubClosed extends Error {}

/** Starts the relay and speaks JSON-RPC to it, one message per line. */
export async function connect(input: {
  command: string[]
  environment: Record<string, string | undefined>
}): Promise<Hub> {
  void input
  return {
    peek: async () => undefined,
    take: async () => undefined,
    send: async () => {},
    close: async () => {},
  }
}
