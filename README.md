# HTTP Load Balancer in Go

A production-grade, round-robin HTTP load balancer built in pure Go with active health checking, automatic failover, per-backend circuit breakers, Prometheus metrics, Grafana dashboards, per-IP rate limiting, and a live admin API.

## Run with Docker

```bash
docker-compose up --build
```

| Service | URL |
|---|---|
| Load Balancer | http://localhost:8090 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin / admin) |
| Backend 1–3 | http://localhost:8081–8083 |

---

## How It Works

- **Round-Robin Routing**: Uses an atomic counter (`sync/atomic`) to distribute requests evenly across all registered backends without locks on the hot path.
- **Active Health Checking**: A background goroutine pings each backend via TCP every 20 seconds and marks it alive or dead, preventing traffic from reaching unreachable servers.
- **Automatic Failover**: Each backend's `ReverseProxy` has a custom `ErrorHandler` that retries up to 3 times on the same backend, then marks it dead and re-invokes the load balancer to try the next available peer — tracked via request context to prevent infinite loops.

---

## Feature 1 — Circuit Breaker (per Backend)

Each backend has an independent circuit breaker with three states:

```
Closed  ──[5 consecutive failures]──►  Open  ──[30s elapsed]──►  HalfOpen
  ▲                                                                    │
  └──────────────────[trial succeeds]──────────────────────────────────┘
                      [trial fails] ──────────────────────────────► Open
```

| State | Behaviour |
|---|---|
| **Closed** | Normal — all requests routed through |
| **Open** | Tripped — backend skipped entirely, no traffic sent |
| **HalfOpen** | Recovery probe — requests allowed through; success resets, failure re-opens |

Every state transition is logged:

```
[backend1:80] Circuit breaker: Closed -> Open
[backend1:80] Circuit breaker: Open -> HalfOpen
[backend1:80] Circuit breaker: HalfOpen -> Closed
```

The current state is included in `GET /admin/status` as `circuit_state` and exposed as the Prometheus metric `lb_circuit_breaker_state` (0=Closed, 1=Open, 2=HalfOpen).

See [`docs/architecture.md`](docs/architecture.md) for the full state machine diagram.

---

## Feature 2 — Prometheus Metrics (`/metrics`)

The load balancer exposes a standard Prometheus scrape endpoint at `GET /metrics`.

| Metric | Type | Description |
|---|---|---|
| `lb_requests_total` | Counter | Total client requests received |
| `lb_backend_requests_total{backend}` | Counter | Requests forwarded to each backend |
| `lb_backend_alive{backend}` | Gauge | 1 = alive, 0 = dead |
| `lb_request_duration_seconds{backend}` | Histogram | End-to-end latency per backend |
| `lb_circuit_breaker_state{backend}` | Gauge | 0=Closed, 1=Open, 2=HalfOpen |

```bash
curl http://localhost:8090/metrics
```

---

## Feature 3 — Rate Limiting (per IP)

Each unique client IP is limited to **100 requests per minute** (token bucket, burst of 100). Requests exceeding the limit receive `429 Too Many Requests`. Stale IP entries are evicted from memory every 3 minutes.

```bash
for i in $(seq 1 110); do
  curl -s -o /dev/null -w "Request $i: %{http_code}\n" http://localhost:8090
done
```

---

## Feature 4 — Admin API

All `/admin` routes require HTTP Basic Auth: **user `admin`, password `secret`**.

### GET /admin/status — list all backends

```bash
curl -u admin:secret http://localhost:8090/admin/status
```

```json
[
  {"url":"http://backend1:80","alive":true,"request_count":14,"circuit_state":"Closed"},
  {"url":"http://backend2:80","alive":true,"request_count":15,"circuit_state":"Closed"},
  {"url":"http://backend3:80","alive":false,"request_count":8,"circuit_state":"Open"}
]
```

### POST /admin/backends — add a backend at runtime

```bash
curl -u admin:secret -X POST http://localhost:8090/admin/backends \
  -H "Content-Type: application/json" \
  -d '{"url": "http://backend4:80"}'
```

### DELETE /admin/backends — remove a backend at runtime

```bash
curl -u admin:secret -X DELETE \
  "http://localhost:8090/admin/backends?url=http://backend3:80"
```

---

## Monitoring — Grafana Dashboard

Open **http://localhost:3000** and log in with `admin / admin`. The **Load Balancer** dashboard is pre-provisioned automatically.

![Dashboard](docs/dashboard.png)

### Dashboard Panels

| Panel | Query | What it shows |
|---|---|---|
| **Total Requests (req/s)** | `rate(lb_requests_total[1m])` | Overall throughput over time |
| **Requests per Backend (req/s)** | `rate(lb_backend_requests_total[1m])` | Per-backend load distribution |
| **Request Latency p50/p95/p99** | `histogram_quantile(...)` | Tail latency across all backends |
| **Backend Alive / Dead Status** | `lb_backend_alive` | Green = alive, Red = dead |
| **Circuit Breaker State** | `lb_circuit_breaker_state` | Green=Closed, Red=Open, Orange=HalfOpen |

Prometheus scrapes the `/metrics` endpoint every **5 seconds**. The dashboard auto-refreshes every **5 seconds**.

---

## Test round-robin distribution

```bash
for i in $(seq 1 9); do curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8090; done
```

## Simulate a backend failure and watch the circuit breaker trip

```bash
# Stop backend2 — after 5 failed requests its circuit will open
docker stop backend2

# Watch circuit breaker transitions in real time
docker-compose logs -f load-balancer

# Confirm Open state in admin API
curl -u admin:secret http://localhost:8090/admin/status
```

---

## Hard Problems Solved

**1. Lock-free atomic round-robin**

`ServerPool.current` is a `uint64` updated exclusively via `atomic.AddUint64`. No mutex on the counter — the CPU handles it with a single atomic instruction.

**2. Mutex layering — pool slice vs. backend fields**

`ServerPool` has its own `sync.RWMutex` protecting the backends slice (mutable via admin API). Each `Backend` has a second `sync.RWMutex` for its `Alive` flag and `cbOpenedAt`. The circuit state integer uses atomic operations to avoid any lock on the hot path.

**3. Circuit breaker Open→HalfOpen race**

Multiple goroutines can race to transition a circuit from Open to HalfOpen when the recovery window elapses. A single `atomic.CompareAndSwapInt32` ensures exactly one goroutine logs the transition, while all concurrent callers correctly observe the HalfOpen state regardless of which one won the CAS.
