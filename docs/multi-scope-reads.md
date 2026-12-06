# Comparing certified rankings across scopes

A read handle fixes one UTC interval and one immutable revision per scope. Use it when comparing independently updated sources or when a point lookup must explain a previously returned leaderboard. Two query pods that share the PostgreSQL registry can serve the same handle.

## Resolve the scope set

Send 1–16 scope names and an explicit millisecond-aligned RFC3339 interval. The gateway sorts the names and collapses duplicates. The start is inclusive and the end is exclusive.

```sh
curl -sS http://localhost:8090/v2/handles \
  -H 'Content-Type: application/json' \
  -d '{"scopes":["fabric-east","fabric-west"],"start":"2026-12-06T10:00:00.125Z","end":"2026-12-06T10:15:00Z"}'
```

The response includes `complete`, `members`, `start` and `end`. Every member reports its scope and status. A covered member includes its immutable revision, ownership epoch, logical membership generation and certified coverage (metric ID, history floor, exclusive end, watermark and expiry). HTTP 200 includes a reusable `handle` and its earliest member expiry. A missing or lagging member prevents issuance.

The resolver selects the most recently registered, unexpired certificate in the active epoch that covers the full interval. A single PostgreSQL statement captures the scope vector. The source offset vectors, clocks and producers are independent. This gives repeatable reads of the selected certificates. Equal timestamps do not establish causal ordering or a shared source commit. Applications needing a coordinated cross-source cut must coordinate those inputs upstream.

## Replay a handle

Use the returned `handle` value for any number of ranking or point reads. Both return one result per scope in sorted order. The optional `group` selects the same group within each scope. Omit it for the all-groups rollup.

```sh
curl -G http://localhost:8090/v2/handles/top \
  --data-urlencode "handle=$handle" --data-urlencode k=10
curl -G http://localhost:8090/v2/handles/point \
  --data-urlencode "handle=$handle" --data-urlencode key=flow-17
```

A covered, empty scope has `status:"covered"` and `result.entries:[]`. A point for an absent key has `result.found:false`. An observed zero has `result.found:true` and an entry with score zero. Always check the envelope's `complete` before comparing scopes.

| Member status | Interpretation |
| --- | --- |
| `covered` | The stored certificate covers the interval. On replay, the worker also certified the requested answer. |
| `behind` | The source watermark or serving replica has insufficient coverage. |
| `unavailable` | A required owner or the registry is unavailable, or the pinned ownership/membership has changed. |
| `expired` | The member expired or its retained coverage starts after the requested start. |
| `handle_expired` | Another member reached its expiry. The entire handle has expired. |
| `busy` | Strict query admission is full. Retry the same handle. |

An incomplete response has HTTP 409 for lag, 429 for admission, 503 for unavailability, or 410 for expiry. During an outage a covered member can still report its certified result alongside the failing member's status. The envelope remains `complete:false`. At the handle deadline all results are withheld. Invalid handles or parameters receive HTTP 400.

## Corrections, failover and deployment

Publishing a correction, including one at the same event-time endpoint, creates a new revision. Resolving again can see the correction. Retrying the original handle always asks for the original revision. Re-registering an identical certificate keeps its original publication order. For databases upgraded from a release that did not record publication order, the resolver breaks ties among pre-upgrade covering certificates using total certified partition offset, then revision ID.

A replacement process can serve the same cut if it is ready and can reconstruct it. Adding or retiring a logical shard, or activating a new ownership epoch, invalidates the affected member of an existing handle. Resolve the scope set again to use the new membership. The gateway checks all pinned ownership epochs, membership generations and deadlines together after collecting results. Each gateway admits eight handle requests at once and visits scopes in order under one request deadline. A leaderboard uses the normal bounded fan-out within each scope; a point contacts only the key's owner within each scope.

The versioned handle carries its scope and revision vector and an HMAC. It requires no per-handle database records. Preserve the registry's private `chronorank_registry.handle_signer` row when migrating a deployment. Its key is loaded at gateway startup. Treat handle contents as readable and use the deployment's ordinary authorization controls for access.

[Two-scope HA diagram](ha-query.svg) · [Millisecond Top-K and single-key walkthrough](architecture.md#managed-query-consistency) · [Single-scope certified queries](certified-queries.md)
