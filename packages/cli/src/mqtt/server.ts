function isLoopbackIPv4(hostname: string): boolean {
  const match = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(hostname)
  if (!match) return false
  return match.slice(1).every((part) => Number(part) <= 255)
}

function isLoopbackIPv6(hostname: string): boolean {
  const bare = hostname.startsWith("[") && hostname.endsWith("]") ? hostname.slice(1, -1) : hostname
  if (bare === "::1") return true
  // WHATWG URL canonicalizes ::ffff:127.x.y.z to ::ffff:7fXX:YYYY.
  return /^::ffff:7f[0-9a-f]{2}:[0-9a-f]{1,4}$/.test(bare)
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
  const normalized = hostname.replace(/\.$/, "")
  if (normalized === "localhost" || isLoopbackIPv6(hostname) || isLoopbackIPv4(hostname)) return
  throw new Error("Server URL must point to loopback")
}
