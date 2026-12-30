export type Rule = { action: string; resource: string; effect: "allow" | "deny" | "ask" }

/** Read-only turn: a list of what is allowed, everything else refused. The last matching rule wins. */
export function readOnly(input: { archive?: string }): Rule[] {
  void input
  return []
}

/** Write turn, for a signed order asking for it. */
export function write(input: { archive?: string; externalDirectories: string[] }): Rule[] {
  void input
  return []
}
