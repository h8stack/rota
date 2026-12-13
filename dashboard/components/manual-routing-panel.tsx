"use client"

import { useCallback, useEffect, useRef, useState } from "react"
import { ChevronLeft, ChevronRight, Copy } from "lucide-react"
import { toast } from "@/lib/toast"
import { api } from "@/lib/api"
import { PROXY_PORT } from "@/lib/config"
import { count, ms, percent } from "@/lib/format"
import {
  ManualRoutingResponse,
  ManualRoutingState,
  PoolProxy,
  ProxyPool,
  ProxyUser,
} from "@/lib/types"
import { Button } from "@/components/ui/button"
import { Label } from "@/components/ui/label"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Switch } from "@/components/ui/switch"
import { ProxyStatus, Tag, WarnStatus } from "@/components/status"

const ROTATION_LABELS: Record<string, string> = {
  roundrobin: "Round robin",
  random: "Random",
  stick: "Sticky",
}

/**
 * Automatic/manual routing controls for one pool.
 *
 * Automatic mode keeps the pool's rotation strategy. Manual mode pins
 * exactly one upstream: every new client connection through a gateway
 * user of this pool uses it until the operator clicks Next/Previous or
 * selects another proxy. The gateway endpoint (host:port and the
 * client's own credentials) never changes. Reloading the pools list is
 * delegated to onChanged so badges/details stay in sync.
 */
export function ManualRoutingPanel({
  pool,
  onChanged,
}: {
  pool: ProxyPool
  onChanged?: () => void
}) {
  const [routing, setRouting] = useState<ManualRoutingState | null>(null)
  const [members, setMembers] = useState<PoolProxy[]>([])
  const [users, setUsers] = useState<ProxyUser[]>([])
  const [usersLoaded, setUsersLoaded] = useState(false)
  const [loading, setLoading] = useState(true)
  const [busy, setBusy] = useState(false)
  const [selected, setSelected] = useState<string>("")

  // Guards against stale responses when the pool changes while a
  // request is in flight: only the latest load for the current pool
  // may write state. (The pools page also keys this panel by pool id,
  // remounting it on switch; this keeps the panel correct standalone.)
  const poolIdRef = useRef(pool.id)
  const loadSeqRef = useRef(0)
  useEffect(() => {
    poolIdRef.current = pool.id
  }, [pool.id])

  const load = useCallback(async () => {
    const pid = pool.id
    const seq = ++loadSeqRef.current
    const current = () => loadSeqRef.current === seq && poolIdRef.current === pid
    // Independent settling: a members/users failure must not blank
    // the routing state (and vice versa).
    const [stateRes, membersRes, usersRes] = await Promise.allSettled([
      api.getPoolRouting(pid),
      api.getPoolProxies(pid, 0, 200),
      api.getProxyUsers(),
    ])
    if (!current()) return
    if (stateRes.status === "fulfilled") {
      setRouting(stateRes.value)
      setSelected(stateRes.value.manual_active_proxy_id ? String(stateRes.value.manual_active_proxy_id) : "")
    } else {
      toast.error(stateRes.reason instanceof Error ? stateRes.reason.message : "Failed to load routing state")
    }
    if (membersRes.status === "fulfilled") {
      // Sorted by proxy id to match the server-side traversal order.
      setMembers([...membersRes.value.proxies].sort((x, y) => x.proxy_id - y.proxy_id))
    } else {
      setMembers([])
      toast.error("Failed to load pool members")
    }
    if (usersRes.status === "fulfilled") {
      setUsers(usersRes.value.users)
      setUsersLoaded(true)
    } else {
      setUsers([])
      setUsersLoaded(false)
    }
    setLoading(false)
  }, [pool.id])

  useEffect(() => {
    // Reset previous pool's state immediately on switch so its
    // controls are never shown (or acted on) for the new pool.
    setRouting(null)
    setMembers([])
    setUsers([])
    setUsersLoaded(false)
    setSelected("")
    setLoading(true)
    load()
  }, [load])

  const apply = useCallback(
    (resp: ManualRoutingResponse) => {
      setRouting(resp)
      setSelected(resp.manual_active_proxy_id ? String(resp.manual_active_proxy_id) : "")
      onChanged?.()
    },
    [onChanged]
  )

  const run = async (op: () => Promise<ManualRoutingResponse>, success: string) => {
    const pid = pool.id
    setBusy(true)
    try {
      const resp = await op()
      if (poolIdRef.current !== pid) return // pool switched mid-operation; drop the stale response
      apply(resp)
      toast.success(success)
      if (resp.terminated_connections > 0) {
        toast.success(
          `${count(resp.terminated_connections)} existing connection${resp.terminated_connections === 1 ? "" : "s"} terminated`
        )
      }
    } catch (err) {
      if (poolIdRef.current === pid) {
        toast.error(err instanceof Error ? err.message : "Operation failed")
      }
    } finally {
      if (poolIdRef.current === pid) {
        setBusy(false)
      }
    }
  }

  const changeMode = (mode: "automatic" | "manual") => {
    if (!routing || mode === routing.routing_mode) return
    run(
      () => api.setPoolRoutingMode(pool.id, { mode }),
      mode === "manual" ? "Manual routing enabled — pinned to one proxy" : "Automatic rotation enabled"
    )
  }

  const toggleForceDisconnect = (checked: boolean) => {
    if (!routing) return
    run(
      () => api.setPoolRoutingMode(pool.id, { mode: routing.routing_mode, force_disconnect: checked }),
      checked ? "Existing connections will be terminated on switch" : "Existing connections will be kept on switch"
    )
  }

  const gatewayUsers = users.filter((u) => u.main_pool_id === pool.id)
  const copyGatewayEndpoint = () => {
    const user = gatewayUsers[0]
    if (!user) {
      toast.error("No proxy user has this pool as its main pool")
      return
    }
    const host = window.location.hostname
    // Same convention as the Users page: the password is bcrypt-hashed
    // server-side and never exposed, so *** stands in for it.
    navigator.clipboard.writeText(`http://${user.username}:***@${host}:${PROXY_PORT}`)
    toast.success("Gateway endpoint copied", `For ${user.username} — replace *** with the user's password`)
  }

  const active = routing?.active_proxy ?? null
  const manual = routing?.routing_mode === "manual"

  return (
    <div className="border-border border-b px-4 py-5 md:px-6">
      <div className="mb-3 flex items-baseline justify-between gap-4">
        <h3 className="label">Manual routing</h3>
        {routing && <Tag strong={manual}>{manual ? "Manual" : "Automatic"}</Tag>}
      </div>

      {loading && !routing ? (
        <p className="text-muted-foreground py-2">Loading routing state…</p>
      ) : !routing ? (
        <p className="text-muted-foreground py-2">Routing state unavailable.</p>
      ) : (
        <div className="space-y-4">
          <div className="flex flex-wrap items-end gap-x-6 gap-y-3">
            <div className="space-y-1.5">
              <Label htmlFor="pool-routing-mode">Routing mode</Label>
              <Select value={routing.routing_mode} onValueChange={(v) => changeMode(v as "automatic" | "manual")} disabled={busy}>
                <SelectTrigger id="pool-routing-mode" className="w-56">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="automatic">Automatic rotation</SelectItem>
                  <SelectItem value="manual">Manual (pinned proxy)</SelectItem>
                </SelectContent>
              </Select>
            </div>
            {!manual && (
              <p className="text-muted-foreground pb-1 text-[0.75rem] leading-4">
                Automatic: {ROTATION_LABELS[pool.rotation_method] || pool.rotation_method}
                {pool.rotation_method === "stick" ? ` · ${count(pool.stick_count)} requests per proxy` : ""}. Configure it in Edit.
              </p>
            )}
            <Button variant="outline" size="sm" onClick={copyGatewayEndpoint} disabled={busy || !usersLoaded || gatewayUsers.length === 0} className="mb-0.5">
              <Copy aria-hidden /> Copy gateway endpoint
            </Button>
          </div>

          {usersLoaded && gatewayUsers.length === 0 && (
            <p className="text-muted-foreground text-[0.75rem] leading-4">
              No proxy user has this pool as its main pool yet — assign one on the Users page, then its clients use this gateway.
            </p>
          )}

          {manual && (
            <>
              <div className="space-y-2">
                {active ? (
                  <div className="flex flex-wrap items-center gap-x-4 gap-y-1">
                    <span className="font-mono text-[0.8125rem] font-medium">
                      {active.address}
                      <span className="text-muted-foreground ml-2 text-[0.6875rem]">{active.protocol}</span>
                    </span>
                    <ProxyStatus status={active.status} />
                    <span className="num text-muted-foreground">{active.avg_response_time ? ms(active.avg_response_time) : "—"}</span>
                    <span className="text-muted-foreground">
                      {percent(active.success_rate)} · {active.city_name || active.country_name || "—"}
                    </span>
                  </div>
                ) : (
                  <p className="text-muted-foreground text-[0.8125rem]">
                    {routing.manual_active_proxy_id
                      ? `Pinned proxy #${routing.manual_active_proxy_id} is not in this pool anymore.`
                      : "No proxy pinned yet."}
                  </p>
                )}
                {manual && routing.manual_active_proxy_id != null && !routing.active_available && (
                  <WarnStatus>
                    The pinned proxy is not currently routable — requests through this gateway will fail (no silent fallback).
                    Switch or select another proxy.
                  </WarnStatus>
                )}
              </div>

              <div className="flex flex-wrap items-center gap-2">
                <Button
                  variant="outline"
                  size="sm"
                  disabled={busy || members.length === 0}
                  onClick={() => run(() => api.previousPoolProxy(pool.id), "Switched to previous proxy")}
                >
                  <ChevronLeft aria-hidden /> Previous proxy
                </Button>
                <Button
                  variant="outline"
                  size="sm"
                  disabled={busy || members.length === 0}
                  onClick={() => run(() => api.nextPoolProxy(pool.id), "Switched to next proxy")}
                >
                  Next proxy <ChevronRight aria-hidden />
                </Button>
                <div className="w-full space-y-1.5 sm:w-auto sm:min-w-56 sm:flex-1 sm:max-w-xs">
                  <Select
                    value={selected}
                    onValueChange={(v) => {
                      setSelected(v)
                      run(() => api.selectPoolProxy(pool.id, { proxy_id: parseInt(v, 10) }), "Active proxy updated")
                    }}
                    disabled={busy || members.length === 0}
                  >
                    <SelectTrigger aria-label="Select active proxy" className="w-full">
                      <SelectValue placeholder="Select a proxy…" />
                    </SelectTrigger>
                    <SelectContent>
                      {members.map((m) => (
                        <SelectItem key={m.proxy_id} value={String(m.proxy_id)}>
                          {m.address} · {m.protocol} · {m.status}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              </div>

              <div className="flex items-start justify-between gap-6">
                <div>
                  <Label htmlFor="manual-force-disconnect" className="text-foreground cursor-pointer">
                    Force disconnect existing connections
                  </Label>
                  <p className="text-muted-foreground mt-0.5 text-[0.6875rem] leading-4">
                    Terminate this pool&apos;s live CONNECT tunnels on switch, so clients reconnect through the new proxy immediately.
                  </p>
                </div>
                <Switch
                  id="manual-force-disconnect"
                  checked={routing.manual_force_disconnect}
                  onCheckedChange={toggleForceDisconnect}
                  disabled={busy}
                />
              </div>
            </>
          )}
        </div>
      )}
    </div>
  )
}
