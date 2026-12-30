function isLoopbackIPv4(hostname: string): boolean {
  const match = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(hostname)
  if (!match) return false
  return match.slice(1).every((part) => Number(part) <= 255)
}

/** Throws unless the server is on this machine: its password must never leave it. */
export function requireLoopback(url: string): void {
  let parsed: URL
  try {
    parsed = new URL(url)
  } catch {
    throw new Error("Server URL is invalid")
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error("Server URL must use http or https")
  }
  if (parsed.username !== "" || parsed.password !== "") {
    throw new Error("Server URL must not include credentials")
  }
  const hostname = parsed.hostname.toLowerCase()
  if (hostname === "localhost" || hostname === "[::1]" || hostname === "::1" || isLoopbackIPv4(hostname)) return
  throw new Error("Server URL must point to loopback")
}
