export type Rule = { action: string; resource: string; effect: "allow" | "deny" | "ask" }

const ALLOWED_BUS_TOOLS = [
  "mqtt_agent_inbox",
  "mqtt_agent_send",
  "mqtt_agent_reply",
  "mqtt_agent_set_status",
  "mqtt_agents_list",
  "mqtt_bus_status",
] as const

const CONTROLLER_DENIED_BUS_TOOLS = ["mqtt_agent_send", "mqtt_agent_reply"] as const

const DENIED_BUS_TOOLS = ["mqtt_device_command", "mqtt_mqtt_publish", "mqtt_mcp_call"] as const

function folderRules(folders: string[]): Rule[] {
  const unique = [...new Set(folders.map((folder) => (folder === "/" ? "/" : folder.replace(/\/+$/, ""))))]
  return unique.map((folder) => ({
    action: "external_directory",
    resource: folder === "/" ? "/*" : `${folder}/*`,
    effect: "allow",
  }))
}

function envRules(): Rule[] {
  return [
    { action: "read", resource: "*.env", effect: "deny" },
    { action: "read", resource: "*.env.*", effect: "deny" },
    { action: "read", resource: "*.env.example", effect: "allow" },
  ]
}

/**
 * Read-only turn: a list of what is allowed, everything else refused. The last matching rule wins. `folders` are the
 * only ones outside the project that may be read.
 */
export function readOnly(input: { folders: string[]; controller?: boolean }): Rule[] {
  return [
    { action: "*", resource: "*", effect: "deny" },
    { action: "read", resource: "*", effect: "allow" },
    { action: "glob", resource: "*", effect: "allow" },
    { action: "grep", resource: "*", effect: "allow" },
    // Restored after `read * -> allow`, which would otherwise bypass the default ask rule on env files.
    ...envRules(),
    { action: "external_directory", resource: "*", effect: "deny" },
    ...folderRules(input.folders),
    ...ALLOWED_BUS_TOOLS.map((action) => ({ action, resource: "*", effect: "allow" as const })),
    ...(input.controller
      ? CONTROLLER_DENIED_BUS_TOOLS.map((action) => ({ action, resource: "*", effect: "deny" as const }))
      : []),
    ...DENIED_BUS_TOOLS.map((action) => ({ action, resource: "*", effect: "deny" as const })),
  ]
}

/** Write turn, for a signed order asking for it. `folders` are the only ones outside the project it may use. */
export function write(input: { folders: string[] }): Rule[] {
  return [
    { action: "*", resource: "*", effect: "allow" },
    { action: "external_directory", resource: "*", effect: "deny" },
    ...folderRules(input.folders),
    ...envRules(),
    { action: "question", resource: "*", effect: "deny" },
    { action: "opencode_api", resource: "*", effect: "deny" },
    { action: "opencode_session_*", resource: "*", effect: "deny" },
    ...DENIED_BUS_TOOLS.map((action) => ({ action, resource: "*", effect: "deny" as const })),
  ]
}
