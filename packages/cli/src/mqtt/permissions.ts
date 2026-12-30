export type Rule = { action: string; resource: string; effect: "allow" | "deny" | "ask" }

/**
 * Read-only turn: a list of what is allowed, everything else refused. The last matching rule wins. `folders` are the
 * only ones outside the project that may be read.
 */
export function readOnly(input: { folders: string[] }): Rule[] {
  void input
  return []
}

/** Write turn, for a signed order asking for it. `folders` are the only ones outside the project it may use. */
export function write(input: { folders: string[] }): Rule[] {
  void input
  return []
}
