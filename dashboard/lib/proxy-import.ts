// Proxy import module: one place for line parsing, credential stripping,
// masking, defaults precedence, and batch import bookkeeping. The page only
// renders the dialog and progress.

export const IMPORT_PROTOCOLS = ["http", "https", "socks4", "socks4a", "socks5"] as const
export type ProxyImportProtocol = (typeof IMPORT_PROTOCOLS)[number]

// One parsed import line. `address` is always bare host:port with any
// credentials stripped out into their own fields; `protocol` is null
// for plain lines (the dialog's protocol then applies at import time).
export interface ParsedImportLine {
  address: string
  protocol: ProxyImportProtocol | null
  username?: string
  password?: string
  masked: string
}

export interface ProxyImportDefaults {
  protocol: ProxyImportProtocol
  username?: string
  password?: string
}

export interface ProxyImportPayload {
  address: string
  protocol: ProxyImportProtocol
  username?: string
  password?: string
}

export interface ProxyImportProgress {
  current: number
  total: number
  success: number
  failed: number
  skipped: number
}

export type ProxyImportStatus = "success" | "skipped" | "failed"

export interface ProxyImportResult {
  address: string
  status: ProxyImportStatus
  error?: string
}

export interface ProxyImportState {
  results: ProxyImportResult[]
  progress: ProxyImportProgress
}

function maskedImportLine(address: string, username?: string, password?: string): string {
  return [address, username, password ? "***" : undefined].filter(Boolean).join(":")
}

function validPort(port: string): boolean {
  if (!/^\d+$/.test(port)) return false
  const n = Number(port)
  return n >= 1 && n <= 65535
}

// Parses one import line. Supported forms:
//   ip:port
//   ip:port:username
//   ip:port:username:password   (password may contain colons)
//   [ipv6]:port[:username[:password]]
//   protocol://[username[:password]@]host:port
// Returns null for lines that do not parse (callers skip them).
export function parseProxyImportLine(raw: string): ParsedImportLine | null {
  const line = raw.trim()
  if (!line || line.startsWith("#")) return null

  if (line.includes("://")) {
    try {
      const u = new URL(line)
      const protocol = u.protocol.replace(/:$/, "").toLowerCase()
      if (!(IMPORT_PROTOCOLS as readonly string[]).includes(protocol)) return null
      if (!u.hostname || !validPort(u.port)) return null
      const host = u.hostname.includes(":") ? `[${u.hostname}]` : u.hostname
      const address = `${host}:${u.port}`
      const username = u.username ? decodeURIComponent(u.username) : undefined
      const password = u.password ? decodeURIComponent(u.password) : undefined
      return {
        address,
        protocol: protocol as ProxyImportProtocol,
        username,
        password,
        masked: maskedImportLine(address, username, password),
      }
    } catch {
      return null
    }
  }

  let host: string
  let port: string
  let rest: string | undefined
  const bracket = line.match(/^\[([^\]]+)]:(\d+)(?::(.*))?$/)
  if (bracket) {
    host = `[${bracket[1]}]`
    port = bracket[2]
    rest = bracket[3]
  } else {
    const parts = line.split(":")
    if (parts.length < 2) return null
    host = parts[0]
    port = parts[1]
    rest = parts.length > 2 ? line.slice(host.length + port.length + 2) : undefined
  }
  if (!host || /\s/.test(host) || !validPort(port)) return null

  let username: string | undefined
  let password: string | undefined
  if (rest) {
    const ci = rest.indexOf(":")
    if (ci >= 0) {
      username = rest.slice(0, ci) || undefined
      password = rest.slice(ci + 1) || undefined
    } else {
      username = rest || undefined
    }
  }
  const address = `${host}:${port}`
  return {
    address,
    protocol: null,
    username,
    password,
    masked: maskedImportLine(address, username, password),
  }
}

// Parses multi-line text into valid import lines, skipping blanks,
// comments, and lines that do not parse.
export function parseProxyImportText(text: string): ParsedImportLine[] {
  return text
    .split("\n")
    .map(parseProxyImportLine)
    .filter((p): p is ParsedImportLine => p !== null)
}

// Resolves per-line protocol/credentials over dialog defaults.
export function buildProxyImportPayload(line: ParsedImportLine, defaults: ProxyImportDefaults): ProxyImportPayload {
  return {
    address: line.address,
    protocol: line.protocol ?? defaults.protocol,
    username: line.username ?? (defaults.username || undefined),
    password: line.password ?? (defaults.password || undefined),
  }
}

// Imports parsed lines one at a time and reports progress after each line.
// Per-line failures are classified (already exists -> skipped, otherwise
// failed) and never abort the batch.
export async function importProxyLines(
  lines: ParsedImportLine[],
  defaults: ProxyImportDefaults,
  addProxy: (payload: ProxyImportPayload) => Promise<unknown>,
  onUpdate?: (state: ProxyImportState) => void,
): Promise<ProxyImportState> {
  const results: ProxyImportResult[] = []
  const progress: ProxyImportProgress = {
    current: 0,
    total: lines.length,
    success: 0,
    failed: 0,
    skipped: 0,
  }
  onUpdate?.({ results: [], progress: { ...progress } })

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]
    const address = line.address
    try {
      await addProxy(buildProxyImportPayload(line, defaults))
      progress.success++
      results.push({ address, status: "success" })
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error"
      if (message.includes("already exists")) {
        progress.skipped++
        results.push({ address, status: "skipped", error: "Already exists" })
      } else {
        progress.failed++
        results.push({ address, status: "failed", error: message })
      }
    }
    progress.current = i + 1
    onUpdate?.({ results: [...results], progress: { ...progress } })
  }

  return { results: [...results], progress: { ...progress } }
}
