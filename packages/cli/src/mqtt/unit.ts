function escapeExecStartArg(binary: string): string {
  const escaped = binary.replaceAll("\\", "\\\\").replaceAll('"', '\\"').replaceAll("%", "%%").replaceAll("$", "$$")
  return `"${escaped}"`
}

/** systemd user unit that runs `opencode mqtt run`. */
export function unit(input: { binary: string }): string {
  return [
    "[Unit]",
    "Description=OpenCode MQTT listener",
    "After=network-online.target",
    "",
    "[Service]",
    "Type=simple",
    `ExecStart=${escapeExecStartArg(input.binary)} mqtt run`,
    "Restart=on-failure",
    "RestartSec=5",
    // The shared server is started by the listener: stopping one must not kill the other.
    "KillMode=process",
    "Environment=OPENCODE_DISABLE_AUTOUPDATE=1",
    "",
    "[Install]",
    "WantedBy=default.target",
    "",
  ].join("\n")
}
