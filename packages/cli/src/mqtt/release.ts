import type { StoreState } from "./state"

export type ReleaseRefusal = "unknown_thread" | "not_owned" | "busy" | "write_running"

/** What the listener answers; `owner` is the certificate that no longer owns the thread. */
export type ReleaseAnswer = { ok: true; owner: string } | { ok: false; reason: ReleaseRefusal }

/**
 * Removes the owner of a thread, for a controller that is gone. The Session, its turns and the orders kept for review
 * stay: the next allowed controller that sends an order on the thread owns it and goes on with it.
 *
 * Refused while any turn can write. Such a turn has a shell and could run the command itself: an order must not be able
 * to take a thread from another controller.
 */
export function release(
  state: StoreState,
  thread: string,
): { ok: true; owner: string; state: StoreState } | { ok: false; reason: ReleaseRefusal } {
  const job = state.jobs.find((item) => item.thread === thread)
  const orders = Object.values(state.orders)
  if (orders.some((order) => order.thread === thread)) return { ok: false, reason: "busy" }
  if (!job) return { ok: false, reason: "unknown_thread" }
  if (!job.owner) return { ok: false, reason: "not_owned" }
  if (orders.some((order) => order.mode === "auto" && order.phase !== "reçu")) {
    return { ok: false, reason: "write_running" }
  }
  return {
    ok: true,
    owner: job.owner,
    state: { ...state, jobs: state.jobs.map((item) => (item === job ? { ...item, owner: "" } : item)) },
  }
}
