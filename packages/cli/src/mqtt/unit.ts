function escapeExecStartArg(value: string): string {
  const escaped = value.replaceAll("\\", "\\\\").replaceAll('"', '\\"').replaceAll("%", "%%").replaceAll("$", "$$")
  return `"${escaped}"`
}

/** systemd user unit that runs `opencode mqtt run`. */
export function unit(input: { binary: string } | { command: ReadonlyArray<string> }): string {
  const parts = "command" in input ? input.command : [input.binary]
  if (parts.length === 0) throw new Error("Command for systemd unit must not be empty")
  const execStart = `${parts.map(escapeExecStartArg).join(" ")} mqtt run`
  return [
    "[Unit]",
    "Description=OpenCode MQTT listener",
    "After=network-online.target",
    "",
    "[Service]",
    "Type=simple",
    `ExecStart=${execStart}`,
    "Restart=on-failure",
    "RestartSec=5",
    "SuccessExitStatus=143",
    // The shared server is started by the listener: stopping one must not kill the other.
    "KillMode=process",
    "Environment=OPENCODE_DISABLE_AUTOUPDATE=1",
    "",
    "[Install]",
    "WantedBy=default.target",
    "",
  ].join("\n")
}
