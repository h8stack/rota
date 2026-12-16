import { test } from "node:test"
import assert from "node:assert/strict"

import {
  buildProxyImportPayload,
  importProxyLines,
  parseProxyImportLine,
  parseProxyImportText,
  type ProxyImportState,
  type ProxyImportPayload,
} from "./proxy-import.ts"

test("parses plain, credentialed, IPv6, and URL import forms", () => {
  assert.deepEqual(parseProxyImportLine("1.2.3.4:8080"), {
    address: "1.2.3.4:8080",
    protocol: null,
    username: undefined,
    password: undefined,
    masked: "1.2.3.4:8080",
  })

  assert.deepEqual(parseProxyImportLine("  5.6.7.8:3128:user:pa:ss  "), {
    address: "5.6.7.8:3128",
    protocol: null,
    username: "user",
    password: "pa:ss",
    masked: "5.6.7.8:3128:user:***",
  })

  assert.deepEqual(parseProxyImportLine("[2001:db8::1]:1080:alice:secret"), {
    address: "[2001:db8::1]:1080",
    protocol: null,
    username: "alice",
    password: "secret",
    masked: "[2001:db8::1]:1080:alice:***",
  })

  assert.deepEqual(parseProxyImportLine("socks5://user:p%40ss@host.example:1080"), {
    address: "host.example:1080",
    protocol: "socks5",
    username: "user",
    password: "p@ss",
    masked: "host.example:1080:user:***",
  })
})

test("rejects blank, comment, invalid port, and unsupported protocol lines", () => {
  assert.equal(parseProxyImportLine(""), null)
  assert.equal(parseProxyImportLine("   "), null)
  assert.equal(parseProxyImportLine("# comment"), null)
  assert.equal(parseProxyImportLine("1.2.3.4"), null)
  assert.equal(parseProxyImportLine("1.2.3.4:0"), null)
  assert.equal(parseProxyImportLine("1.2.3.4:65536"), null)
  assert.equal(parseProxyImportLine("ftp://1.2.3.4:21"), null)
  assert.equal(parseProxyImportLine("http://1.2.3.4"), null)
})

test("parseProxyImportText keeps valid lines and skips invalid ones", () => {
  const lines = parseProxyImportText("1.1.1.1:80\n\n# note\nbad\n2.2.2.2:443:u:p\n")
  assert.deepEqual(
    lines.map((l) => l.address),
    ["1.1.1.1:80", "2.2.2.2:443"],
  )
})

test("payload per-line protocol and credentials override dialog defaults", () => {
  const withOwn = parseProxyImportLine("socks5://lineuser:linepass@1.2.3.4:1080")
  assert.ok(withOwn)
  assert.deepEqual(
    buildProxyImportPayload(withOwn, { protocol: "http", username: "default", password: "secret" }),
    { address: "1.2.3.4:1080", protocol: "socks5", username: "lineuser", password: "linepass" },
  )

  const plain = parseProxyImportLine("1.2.3.4:8080")
  assert.ok(plain)
  assert.deepEqual(buildProxyImportPayload(plain, { protocol: "https", username: "default", password: "" }), {
    address: "1.2.3.4:8080",
    protocol: "https",
    username: "default",
    password: undefined,
  })
})

test("importProxyLines classifies each line and reports incremental progress", async () => {
  const lines = parseProxyImportText("1.1.1.1:80\n2.2.2.2:80:u:p\n3.3.3.3:80")
  const payloads: ProxyImportPayload[] = []
  const updates: ProxyImportState[] = []

  const finalState = await importProxyLines(
    lines,
    { protocol: "http" },
    async (payload) => {
      payloads.push(payload)
      if (payload.address === "2.2.2.2:80") throw new Error("proxy already exists")
      if (payload.address === "3.3.3.3:80") throw new Error("server rejected proxy")
      return { ok: true }
    },
    (state) => updates.push(state),
  )

  assert.deepEqual(payloads, [
    { address: "1.1.1.1:80", protocol: "http", username: undefined, password: undefined },
    { address: "2.2.2.2:80", protocol: "http", username: "u", password: "p" },
    { address: "3.3.3.3:80", protocol: "http", username: undefined, password: undefined },
  ])
  assert.deepEqual(finalState.progress, { current: 3, total: 3, success: 1, failed: 1, skipped: 1 })
  assert.deepEqual(finalState.results, [
    { address: "1.1.1.1:80", status: "success" },
    { address: "2.2.2.2:80", status: "skipped", error: "Already exists" },
    { address: "3.3.3.3:80", status: "failed", error: "server rejected proxy" },
  ])
  assert.equal(updates[0].progress.current, 0)
  assert.deepEqual(
    updates.map((u) => u.progress.current),
    [0, 1, 2, 3],
  )
  assert.deepEqual(updates.at(-1), finalState)
})
