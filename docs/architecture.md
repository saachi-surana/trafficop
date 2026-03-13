# Architecture: Circuit Breaker State Machine

Each backend in the load balancer has an independent circuit breaker that protects the system from cascading failures when an upstream server becomes unreliable.

## State Machine

```
                         ┌─────────────────────────────────────────┐
                         │                                         │
                         ▼                                         │
              ┌─────────────────────┐                             │
              │                     │                             │
              │       CLOSED        │◄────── RecordSuccess() ─────┤
              │   (normal traffic)  │        (HalfOpen only)      │
              │                     │                             │
              └─────────┬───────────┘                             │
                        │                                         │
              5 consecutive failures                              │
              (RecordFailure called                               │
               after all proxy retries                           │
               are exhausted)                                    │
                        │                                         │
                        ▼                                         │
              ┌─────────────────────┐                             │
              │                     │                             │
              │        OPEN         │   30 seconds elapse         │
              │   (circuit tripped, ├────────────────────────────►│
              │    no traffic sent) │                             │
              │                     │                             │
              └─────────────────────┘                   ┌─────────┴───────────┐
                        ▲                               │                     │
                        │                               │     HALF-OPEN       │
                        │                               │  (trial probe:      │
                        └──── RecordFailure() ──────────┤   one request let   │
                               (trial failed)           │   through to test   │
                                                        │   recovery)         │
                                                        └─────────────────────┘
```

## States

| State | Description | Entry Condition | Traffic |
|---|---|---|---|
| **Closed** | Normal operation | Initial state, or successful HalfOpen trial | All requests routed |
| **Open** | Circuit tripped | 5 consecutive proxy failures | Backend skipped entirely |
| **HalfOpen** | Recovery probe | 30 seconds after entering Open | Requests allowed through |

## Transitions

| From | To | Trigger |
|---|---|---|
| Closed | Open | `RecordFailure()` called when `consecutiveFailures >= 5` |
| Open | HalfOpen | `GetCircuitState()` called after `cbRecoveryWindow` (30s) has elapsed |
| HalfOpen | Closed | `RecordSuccess()` — upstream responded with any HTTP response |
| HalfOpen | Open | `RecordFailure()` — trial request failed to connect |

## Integration Points

### `RecordFailure()` — called in `ErrorHandler` after all proxy retries are exhausted

```
Client Request
    │
    └──► proxy.ServeHTTP()
              │
              ├── retry 1 (10ms delay)
              ├── retry 2 (10ms delay)
              ├── retry 3 (10ms delay)
              └── all failed ──► b.RecordFailure()
                                 serverPool.MarkBackendStatus(dead)
                                 lb() with next peer
```

### `RecordSuccess()` — called in `proxy.ModifyResponse` when any HTTP response is received

```
Client Request
    │
    └──► proxy.ServeHTTP()
              │
              └── upstream responds (any status code)
                       │
                       └──► ModifyResponse ──► b.RecordSuccess()
```

### `GetCircuitState()` — called in `GetNextPeer()` before every request dispatch

```
GetNextPeer()
    │
    └── for each backend:
            │
            ├── b.IsAlive() == false → skip
            ├── b.GetCircuitState() == Open → skip
            │        │
            │        └── if 30s elapsed: CAS Open→HalfOpen, return HalfOpen
            │
            └── IsAlive && !Open → return this backend
```

## Concurrency Model

The circuit breaker uses two synchronisation primitives:

1. **`sync/atomic` on `cbState` (int32) and `cbFailures` (int32)** — all state reads and the CAS transitions are lock-free, keeping the hot request path free of mutex contention.

2. **`sync.RWMutex` (shared with `Alive` field) on `cbOpenedAt` (time.Time)** — `time.Time` is not atomically readable on all platforms (it is a 24-byte struct), so it is protected by the backend's existing mutex. The write lock is held only during the Open transition; the read lock is held during the Open→HalfOpen check.

## Why Not Use a Mutex for Everything?

A single mutex on the circuit breaker would create contention on every request going through the load balancer. With thousands of concurrent requests all hitting `GetNextPeer()`, that mutex becomes a bottleneck. The hybrid atomic + coarse-lock approach keeps the common path (`StateClosed`, `StateHalfOpen` — no `cbOpenedAt` needed) entirely lock-free.
