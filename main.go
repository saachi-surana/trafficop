package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/time/rate"
)

// Context keys for retry/attempt tracking.
const (
	Attempts int = iota
	Retry
)

// ---- Prometheus metrics -------------------------------------------------------

var (
	metricTotalRequests = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lb_requests_total",
		Help: "Total number of client requests received by the load balancer.",
	})

	metricRequestsPerBackend = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lb_backend_requests_total",
		Help: "Total number of requests forwarded to each backend.",
	}, []string{"backend"})

	metricBackendAlive = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "lb_backend_alive",
		Help: "Current liveness of each backend: 1 = alive, 0 = dead.",
	}, []string{"backend"})

	metricRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "lb_request_duration_seconds",
		Help:    "End-to-end request latency per backend.",
		Buckets: prometheus.DefBuckets,
	}, []string{"backend"})

	metricCircuitState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "lb_circuit_breaker_state",
		Help: "Circuit breaker state per backend: 0=Closed, 1=Open, 2=HalfOpen.",
	}, []string{"backend"})
)

// ---- Circuit Breaker ---------------------------------------------------------

type CircuitState int32

const (
	StateClosed   CircuitState = 0
	StateOpen     CircuitState = 1
	StateHalfOpen CircuitState = 2

	cbFailureThreshold = 5
	cbRecoveryWindow   = 30 * time.Second
)

func (s CircuitState) String() string {
	switch s {
	case StateClosed:
		return "Closed"
	case StateOpen:
		return "Open"
	case StateHalfOpen:
		return "HalfOpen"
	default:
		return "Unknown"
	}
}

// ---- Backend -----------------------------------------------------------------

// Backend represents a single upstream server.
type Backend struct {
	URL          *url.URL
	Alive        bool
	mux          sync.RWMutex
	ReverseProxy *httputil.ReverseProxy
	RequestCount uint64 // accessed atomically

	// Circuit breaker fields
	cbState    int32     // CircuitState, accessed atomically
	cbFailures int32     // consecutive failures, accessed atomically
	cbOpenedAt time.Time // when circuit last opened, protected by mux
}

func (b *Backend) SetAlive(alive bool) {
	b.mux.Lock()
	b.Alive = alive
	b.mux.Unlock()

	val := 0.0
	if alive {
		val = 1.0
	}
	metricBackendAlive.WithLabelValues(b.URL.String()).Set(val)
}

func (b *Backend) IsAlive() bool {
	b.mux.RLock()
	alive := b.Alive
	b.mux.RUnlock()
	return alive
}

func (b *Backend) incrementRequests() {
	atomic.AddUint64(&b.RequestCount, 1)
}

func (b *Backend) getRequestCount() uint64 {
	return atomic.LoadUint64(&b.RequestCount)
}

// GetCircuitState returns the current circuit state, automatically transitioning
// Open → HalfOpen when the recovery window has elapsed.
func (b *Backend) GetCircuitState() CircuitState {
	state := CircuitState(atomic.LoadInt32(&b.cbState))
	if state != StateOpen {
		return state
	}

	b.mux.RLock()
	openedAt := b.cbOpenedAt
	b.mux.RUnlock()

	if time.Since(openedAt) >= cbRecoveryWindow {
		// Only one goroutine wins the CAS; all see HalfOpen regardless.
		if atomic.CompareAndSwapInt32(&b.cbState, int32(StateOpen), int32(StateHalfOpen)) {
			log.Printf("[%s] Circuit breaker: Open -> HalfOpen\n", b.URL.Host)
			metricCircuitState.WithLabelValues(b.URL.String()).Set(float64(StateHalfOpen))
		}
		return StateHalfOpen
	}
	return StateOpen
}

// RecordSuccess resets the failure counter and closes a HalfOpen circuit.
func (b *Backend) RecordSuccess() {
	state := CircuitState(atomic.LoadInt32(&b.cbState))
	switch state {
	case StateHalfOpen:
		atomic.StoreInt32(&b.cbFailures, 0)
		if atomic.CompareAndSwapInt32(&b.cbState, int32(StateHalfOpen), int32(StateClosed)) {
			log.Printf("[%s] Circuit breaker: HalfOpen -> Closed\n", b.URL.Host)
			metricCircuitState.WithLabelValues(b.URL.String()).Set(float64(StateClosed))
		}
	case StateClosed:
		atomic.StoreInt32(&b.cbFailures, 0)
	}
}

// RecordFailure increments consecutive failures and trips the circuit when the
// threshold is reached, or re-opens a HalfOpen circuit.
func (b *Backend) RecordFailure() {
	state := CircuitState(atomic.LoadInt32(&b.cbState))
	switch state {
	case StateHalfOpen:
		b.mux.Lock()
		b.cbOpenedAt = time.Now()
		b.mux.Unlock()
		if atomic.CompareAndSwapInt32(&b.cbState, int32(StateHalfOpen), int32(StateOpen)) {
			log.Printf("[%s] Circuit breaker: HalfOpen -> Open\n", b.URL.Host)
			metricCircuitState.WithLabelValues(b.URL.String()).Set(float64(StateOpen))
		}
	case StateClosed:
		failures := atomic.AddInt32(&b.cbFailures, 1)
		if int(failures) >= cbFailureThreshold {
			b.mux.Lock()
			b.cbOpenedAt = time.Now()
			b.mux.Unlock()
			if atomic.CompareAndSwapInt32(&b.cbState, int32(StateClosed), int32(StateOpen)) {
				log.Printf("[%s] Circuit breaker: Closed -> Open\n", b.URL.Host)
				metricCircuitState.WithLabelValues(b.URL.String()).Set(float64(StateOpen))
			}
		}
	}
}

// ---- ServerPool --------------------------------------------------------------

// ServerPool holds all backends and the atomic round-robin counter.
// mu guards the backends slice itself; individual Backend fields use their own locks.
type ServerPool struct {
	mu       sync.RWMutex
	backends []*Backend
	current  uint64
}

// GetNextPeer returns the next alive backend with a closed/half-open circuit,
// via round-robin. Returns nil if no suitable backend is available.
func (s *ServerPool) GetNextPeer() *Backend {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n := len(s.backends)
	if n == 0 {
		return nil
	}

	next := int(atomic.AddUint64(&s.current, 1) % uint64(n))
	for i := next; i < n+next; i++ {
		idx := i % n
		b := s.backends[idx]
		if b.IsAlive() && b.GetCircuitState() != StateOpen {
			if i != next {
				atomic.StoreUint64(&s.current, uint64(idx))
			}
			return b
		}
	}
	return nil
}

// MarkBackendStatus updates the alive state of the backend matching backendUrl.
func (s *ServerPool) MarkBackendStatus(backendUrl *url.URL, alive bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, b := range s.backends {
		if b.URL.String() == backendUrl.String() {
			b.SetAlive(alive)
			return
		}
	}
}

// HealthCheck pings every backend and updates its status.
func (s *ServerPool) HealthCheck() {
	s.mu.RLock()
	snapshot := make([]*Backend, len(s.backends))
	copy(snapshot, s.backends)
	s.mu.RUnlock()

	for _, b := range snapshot {
		alive := isBackendAlive(b.URL)
		b.SetAlive(alive)
		status := "alive"
		if !alive {
			status = "dead"
		}
		log.Printf("[%s] %s is %s\n", time.Now().Format("2006-01-02 15:04:05"), b.URL, status)
	}
}

// AddBackend appends a new backend to the pool.
func (s *ServerPool) AddBackend(b *Backend) {
	s.mu.Lock()
	s.backends = append(s.backends, b)
	s.mu.Unlock()
	metricBackendAlive.WithLabelValues(b.URL.String()).Set(1)
	metricCircuitState.WithLabelValues(b.URL.String()).Set(float64(StateClosed))
}

// RemoveBackend removes the backend matching rawURL and returns true if found.
func (s *ServerPool) RemoveBackend(rawURL string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, b := range s.backends {
		if b.URL.String() == rawURL {
			s.backends = append(s.backends[:i], s.backends[i+1:]...)
			atomic.StoreUint64(&s.current, 0)
			metricBackendAlive.DeleteLabelValues(b.URL.String())
			metricCircuitState.DeleteLabelValues(b.URL.String())
			return true
		}
	}
	return false
}

// ---- Global pool -------------------------------------------------------------

var serverPool ServerPool

// ---- Backend factory ---------------------------------------------------------

// newBackend constructs a Backend with a reverse proxy, error handler, and
// circuit breaker hooks wired up.
func newBackend(serverUrl *url.URL) *Backend {
	proxy := httputil.NewSingleHostReverseProxy(serverUrl)
	b := &Backend{
		URL:          serverUrl,
		Alive:        true,
		ReverseProxy: proxy,
	}

	// RecordSuccess on any upstream HTTP response (connectivity succeeded).
	proxy.ModifyResponse = func(resp *http.Response) error {
		b.RecordSuccess()
		return nil
	}

	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, e error) {
		log.Printf("[%s] proxy error: %s\n", serverUrl, e.Error())

		retries := GetRetryFromContext(r)
		if retries < 3 {
			<-time.After(10 * time.Millisecond)
			ctx := context.WithValue(r.Context(), Retry, retries+1)
			proxy.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		// All retries on this backend exhausted — record failure and try next peer.
		b.RecordFailure()
		serverPool.MarkBackendStatus(serverUrl, false)
		attempts := GetAttemptsFromContext(r)
		log.Printf("%s(%s) Attempting next peer, attempt %d\n", r.RemoteAddr, r.URL.Path, attempts)
		ctx := context.WithValue(r.Context(), Attempts, attempts+1)
		lb(w, r.WithContext(ctx))
	}
	return b
}

// ---- Core load-balancer handler ----------------------------------------------

func lb(w http.ResponseWriter, r *http.Request) {
	attempts := GetAttemptsFromContext(r)
	if attempts > 3 {
		log.Printf("%s(%s) Max attempts reached, terminating\n", r.RemoteAddr, r.URL.Path)
		http.Error(w, "Service not available", http.StatusServiceUnavailable)
		return
	}

	// Count each unique client request once (not retries).
	if attempts == 1 {
		metricTotalRequests.Inc()
	}

	peer := serverPool.GetNextPeer()
	if peer == nil {
		http.Error(w, "Service not available", http.StatusServiceUnavailable)
		return
	}

	log.Printf("Routing request %s to backend %s\n", r.URL.Path, peer.URL)
	peer.incrementRequests()
	metricRequestsPerBackend.WithLabelValues(peer.URL.String()).Inc()

	start := time.Now()
	peer.ReverseProxy.ServeHTTP(w, r)
	metricRequestDuration.WithLabelValues(peer.URL.String()).Observe(time.Since(start).Seconds())
}

// ---- Health check ------------------------------------------------------------

func isBackendAlive(u *url.URL) bool {
	conn, err := net.DialTimeout("tcp", u.Host, 2*time.Second)
	if err != nil {
		log.Println("Site unreachable, error:", err)
		return false
	}
	conn.Close()
	return true
}

func healthCheck() {
	t := time.NewTicker(20 * time.Second)
	for range t.C {
		log.Println("Starting health check...")
		serverPool.HealthCheck()
		log.Println("Health check completed")
	}
}

// ---- Per-IP rate limiting ----------------------------------------------------

type ipEntry struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

var (
	ipLimiters   = make(map[string]*ipEntry)
	ipLimitersMu sync.Mutex
)

func getLimiter(ip string) *rate.Limiter {
	ipLimitersMu.Lock()
	defer ipLimitersMu.Unlock()

	if e, ok := ipLimiters[ip]; ok {
		e.lastSeen = time.Now()
		return e.limiter
	}
	// 100 requests/minute, burst of 100.
	l := rate.NewLimiter(rate.Limit(100.0/60.0), 100)
	ipLimiters[ip] = &ipEntry{limiter: l, lastSeen: time.Now()}
	return l
}

func cleanupLimiters() {
	t := time.NewTicker(3 * time.Minute)
	for range t.C {
		ipLimitersMu.Lock()
		for ip, e := range ipLimiters {
			if time.Since(e.lastSeen) > 3*time.Minute {
				delete(ipLimiters, ip)
			}
		}
		ipLimitersMu.Unlock()
	}
}

func rateLimitMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}
		if !getLimiter(ip).Allow() {
			http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
			return
		}
		next(w, r)
	}
}

// ---- Basic auth middleware ---------------------------------------------------

func basicAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "admin" || pass != "secret" {
			w.Header().Set("WWW-Authenticate", `Basic realm="admin"`)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

// ---- Admin handlers ----------------------------------------------------------

func adminStatus(w http.ResponseWriter, r *http.Request) {
	type backendStatus struct {
		URL          string `json:"url"`
		Alive        bool   `json:"alive"`
		RequestCount uint64 `json:"request_count"`
		CircuitState string `json:"circuit_state"`
	}

	serverPool.mu.RLock()
	result := make([]backendStatus, len(serverPool.backends))
	for i, b := range serverPool.backends {
		result[i] = backendStatus{
			URL:          b.URL.String(),
			Alive:        b.IsAlive(),
			RequestCount: b.getRequestCount(),
			CircuitState: b.GetCircuitState().String(),
		}
	}
	serverPool.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func adminAddBackend(w http.ResponseWriter, r *http.Request) {
	var body struct {
		URL string `json:"url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.URL == "" {
		http.Error(w, "Invalid request body: expected {\"url\": \"http://host:port\"}", http.StatusBadRequest)
		return
	}
	serverUrl, err := url.Parse(strings.TrimSpace(body.URL))
	if err != nil || serverUrl.Host == "" {
		http.Error(w, "Invalid URL", http.StatusBadRequest)
		return
	}
	b := newBackend(serverUrl)
	serverPool.AddBackend(b)
	log.Printf("Admin: added backend %s\n", serverUrl)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, `{"added":%q}`+"\n", serverUrl.String())
}

func adminRemoveBackend(w http.ResponseWriter, r *http.Request) {
	rawURL := r.URL.Query().Get("url")
	if rawURL == "" {
		http.Error(w, "Missing ?url= query parameter", http.StatusBadRequest)
		return
	}
	if serverPool.RemoveBackend(rawURL) {
		log.Printf("Admin: removed backend %s\n", rawURL)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"removed":%q}`+"\n", rawURL)
		return
	}
	http.Error(w, "Backend not found", http.StatusNotFound)
}

// adminRouter dispatches /admin/* requests by method and path.
func adminRouter(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/admin/status" && r.Method == http.MethodGet:
		adminStatus(w, r)
	case r.URL.Path == "/admin/backends" && r.Method == http.MethodPost:
		adminAddBackend(w, r)
	case r.URL.Path == "/admin/backends" && r.Method == http.MethodDelete:
		adminRemoveBackend(w, r)
	default:
		http.NotFound(w, r)
	}
}

// ---- Context helpers ---------------------------------------------------------

func GetAttemptsFromContext(r *http.Request) int {
	if v, ok := r.Context().Value(Attempts).(int); ok {
		return v
	}
	return 1
}

func GetRetryFromContext(r *http.Request) int {
	if v, ok := r.Context().Value(Retry).(int); ok {
		return v
	}
	return 0
}

// ---- Main --------------------------------------------------------------------

func main() {
	var serverList string
	flag.StringVar(&serverList, "backends", "", "Comma-separated list of backend URLs (e.g. http://localhost:8081,http://localhost:8082)")
	flag.Parse()

	if serverList == "" {
		log.Fatal("Please provide one or more backends to load balance")
	}

	for _, tok := range strings.Split(serverList, ",") {
		serverUrl, err := url.Parse(strings.TrimSpace(tok))
		if err != nil || serverUrl.Host == "" {
			log.Fatalf("Invalid backend URL %q: %v", tok, err)
		}
		serverPool.AddBackend(newBackend(serverUrl))
		log.Printf("Configured backend: %s\n", serverUrl)
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/admin/", basicAuth(adminRouter))
	mux.HandleFunc("/", rateLimitMiddleware(lb))

	go healthCheck()
	go cleanupLimiters()

	server := http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	log.Printf("Load Balancer started at :8080\n")
	if err := server.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
