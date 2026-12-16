# Rota

Rota routes client HTTP and HTTPS traffic through upstream proxies, either from a pool assigned to an authenticated proxy user or from the global inventory.

## Language

**Pool**:
A named set of upstream proxies that provides candidates for routing. Membership is manual or synced from geo, ISP, and tag filters.
_Avoid_: group, rotation group

**Pool chain**:
The ordered list of pools assigned to a proxy user: a main pool followed by optional fallback pools.
_Avoid_: pool list, route

**Global rotation**:
The routing path for requests without a pool, which selects from the whole active proxy inventory using the global rotation settings.
_Avoid_: legacy path, default pool

**Manual routing**:
A pool mode in which one pinned proxy serves every new connection; no rotation, fallback, or automatic pin eviction occurs until the operator switches.
_Avoid_: static mode, sticky proxy

**Pinned proxy**:
The one proxy selected as the manual upstream of a pool. It is also called the manual active proxy.
_Avoid_: active proxy, selected node

**Routing snapshot**:
The routable member proxies and rotation/manual-routing state loaded for one pool at a point in time.
_Avoid_: cache, pool state

**Upstream attempt**:
One try of a client request or CONNECT tunnel through one selected upstream proxy, including its per-proxy retries.
_Avoid_: request try, hop

**Outcome record**:
The persisted result of an upstream attempt: proxy, URL, method, success, response time, status code, and error.
_Avoid_: proxy log, usage row

**Proxy probe**:
One health check of a proxy against a target URL, classifying the proxy as active or failed and updating its recorded status.
_Avoid_: health test, ping

**Proxy import**:
Turning pasted or uploaded proxy text into validated proxies and creating them one batch at a time.
_Avoid_: bulk add, upload parse
