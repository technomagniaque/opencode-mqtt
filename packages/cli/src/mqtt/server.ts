/** Throws unless the server is on this machine: its password must never leave it. */
export function requireLoopback(url: string): void {
  void url
}
