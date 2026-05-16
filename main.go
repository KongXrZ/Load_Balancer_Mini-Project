package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type backendNode struct {
	ID           int
	Port         int
	URL          *url.URL
	alive        bool
	requestCount uint64
	lastMethod   string
	lastPath     string
	lastSeenAt   time.Time
	server       *http.Server
	stopCh       chan struct{}
	doneCh       chan struct{}
}

func (n *backendNode) shutdown(ctx context.Context) error {
	select {
	case <-n.stopCh:
	default:
		close(n.stopCh)
	}

	select {
	case <-n.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type nodeStatus struct {
	ID           int    `json:"id"`
	Port         int    `json:"port"`
	URL          string `json:"url"`
	Alive        bool   `json:"alive"`
	RequestCount uint64 `json:"requestCount"`
	LastMethod   string `json:"lastMethod,omitempty"`
	LastPath     string `json:"lastPath,omitempty"`
	LastSeenAt   string `json:"lastSeenAt,omitempty"`
}

type loadBalancer struct {
	mu             sync.RWMutex
	scaleMu        sync.Mutex
	eventsMu       sync.Mutex
	nodes          map[int]*backendNode
	order          []int
	events         []string
	maxEvents      int
	nextNodeID     int
	nextPort       int
	rrCounter      uint64
	totalRequests  uint64
	healthInterval time.Duration
	healthClient   *http.Client
}

func newLoadBalancer(workerBasePort int, healthInterval time.Duration) *loadBalancer {
	return &loadBalancer{
		nodes:          make(map[int]*backendNode),
		order:          make([]int, 0),
		events:         make([]string, 0, 12),
		maxEvents:      12,
		nextNodeID:     1,
		nextPort:       workerBasePort,
		healthInterval: healthInterval,
		healthClient: &http.Client{
			Timeout: 2 * time.Second,
		},
	}
}

func (lb *loadBalancer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", lb.loadBalancerHealthHandler)
	mux.HandleFunc("/nodes", lb.nodesHandler)
	mux.HandleFunc("/scale", lb.scaleHandler)
	mux.HandleFunc("/", lb.proxyHandler)
	return mux
}

func (lb *loadBalancer) scaleHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "use POST /scale?count=<number>",
		})
		return
	}

	countText := r.URL.Query().Get("count")
	count, err := strconv.Atoi(countText)
	if err != nil || count < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "count must be a non-negative integer",
		})
		return
	}

	scaleCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := lb.scaleTo(scaleCtx, count); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": err.Error(),
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"desiredCount": count,
		"nodes":        lb.nodeStatuses(),
	})
}

func (lb *loadBalancer) nodesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "use GET /nodes",
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"nodes": lb.nodeStatuses(),
	})
}

func (lb *loadBalancer) loadBalancerHealthHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "use GET /health",
		})
		return
	}

	total, alive := lb.healthSummary()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"totalNodes":   total,
		"healthyNodes": alive,
	})
}

func (lb *loadBalancer) proxyHandler(w http.ResponseWriter, r *http.Request) {
	node, err := lb.nextAliveNode()
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "no healthy worker nodes available",
		})
		return
	}

	lb.recordRequest(node.ID, r.Method, r.URL.Path)

	proxy := httputil.NewSingleHostReverseProxy(node.URL)
	proxy.ModifyResponse = func(resp *http.Response) error {
		resp.Header.Set("X-Backend-Node-ID", strconv.Itoa(node.ID))
		resp.Header.Set("X-Backend-Port", strconv.Itoa(node.Port))
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		lb.addEventf("proxy error -> node-%d: %v", node.ID, err)
		lb.setNodeAlive(node.ID, false)
		writeJSON(w, http.StatusBadGateway, map[string]string{
			"error": "backend request failed",
		})
	}

	r.Header.Set("X-Forwarded-By", "go-load-balancer")
	proxy.ServeHTTP(w, r)
}

func (lb *loadBalancer) scaleTo(ctx context.Context, desiredCount int) error {
	lb.scaleMu.Lock()
	defer lb.scaleMu.Unlock()

	currentCount := lb.nodeCount()

	switch {
	case desiredCount > currentCount:
		for currentCount < desiredCount {
			if err := ctx.Err(); err != nil {
				return err
			}

			nodeID, port := lb.allocateNodeIdentity()
			node, err := startWorkerNode(nodeID, port)
			if err != nil {
				return fmt.Errorf("start worker on port %d: %w", port, err)
			}

			lb.registerNode(node)
			currentCount++
			lb.addEventf("scale up -> node-%d started on :%d", node.ID, node.Port)
		}

	case desiredCount < currentCount:
		nodesToStop := lb.detachLastNodes(currentCount - desiredCount)

		for _, node := range nodesToStop {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := node.shutdown(shutdownCtx)
			cancel()
			if err != nil {
				return fmt.Errorf("shutdown worker node %d: %w", node.ID, err)
			}

			lb.addEventf("scale down -> node-%d stopped on :%d", node.ID, node.Port)
		}
	}

	return nil
}

func (lb *loadBalancer) allocateNodeIdentity() (int, int) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	id := lb.nextNodeID
	port := lb.nextPort
	lb.nextNodeID++
	lb.nextPort++
	return id, port
}

func (lb *loadBalancer) registerNode(node *backendNode) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	lb.nodes[node.ID] = node
	lb.order = append(lb.order, node.ID)
}

func (lb *loadBalancer) detachLastNodes(count int) []*backendNode {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	if count > len(lb.order) {
		count = len(lb.order)
	}

	detached := make([]*backendNode, 0, count)
	for i := 0; i < count; i++ {
		lastIndex := len(lb.order) - 1
		nodeID := lb.order[lastIndex]
		lb.order = lb.order[:lastIndex]

		if node, ok := lb.nodes[nodeID]; ok {
			detached = append(detached, node)
			delete(lb.nodes, nodeID)
		}
	}

	return detached
}

func (lb *loadBalancer) detachAllNodes() []*backendNode {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	nodes := make([]*backendNode, 0, len(lb.order))
	for _, nodeID := range lb.order {
		if node, ok := lb.nodes[nodeID]; ok {
			nodes = append(nodes, node)
		}
	}

	lb.nodes = make(map[int]*backendNode)
	lb.order = nil
	return nodes
}

func (lb *loadBalancer) nodeCount() int {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return len(lb.order)
}

func (lb *loadBalancer) nextAliveNode() (*backendNode, error) {
	nodes := lb.aliveNodesSnapshot()
	if len(nodes) == 0 {
		return nil, errors.New("no healthy nodes")
	}

	index := int((atomic.AddUint64(&lb.rrCounter, 1) - 1) % uint64(len(nodes)))
	return nodes[index], nil
}

func (lb *loadBalancer) aliveNodesSnapshot() []*backendNode {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	aliveNodes := make([]*backendNode, 0, len(lb.order))
	for _, nodeID := range lb.order {
		node, ok := lb.nodes[nodeID]
		if ok && node.alive {
			aliveNodes = append(aliveNodes, node)
		}
	}

	return aliveNodes
}

func (lb *loadBalancer) allNodesSnapshot() []*backendNode {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	nodes := make([]*backendNode, 0, len(lb.order))
	for _, nodeID := range lb.order {
		if node, ok := lb.nodes[nodeID]; ok {
			nodes = append(nodes, node)
		}
	}

	return nodes
}

func (lb *loadBalancer) nodeStatuses() []nodeStatus {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	statuses := make([]nodeStatus, 0, len(lb.order))
	for _, nodeID := range lb.order {
		node, ok := lb.nodes[nodeID]
		if !ok {
			continue
		}

		statuses = append(statuses, nodeStatus{
			ID:           node.ID,
			Port:         node.Port,
			URL:          node.URL.String(),
			Alive:        node.alive,
			RequestCount: node.requestCount,
			LastMethod:   node.lastMethod,
			LastPath:     node.lastPath,
			LastSeenAt:   formatClock(node.lastSeenAt),
		})
	}

	return statuses
}

func (lb *loadBalancer) healthSummary() (total int, alive int) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	total = len(lb.order)
	for _, nodeID := range lb.order {
		if node, ok := lb.nodes[nodeID]; ok && node.alive {
			alive++
		}
	}

	return total, alive
}

func (lb *loadBalancer) setNodeAlive(nodeID int, alive bool) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	node, ok := lb.nodes[nodeID]
	if !ok {
		return
	}

	if node.alive != alive {
		state := "dead"
		if alive {
			state = "alive"
		}
		lb.addEventf("health -> node-%d marked %s", node.ID, state)
	}

	node.alive = alive
}

func (lb *loadBalancer) recordRequest(nodeID int, method string, path string) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	node, ok := lb.nodes[nodeID]
	if !ok {
		return
	}

	node.requestCount++
	node.lastMethod = method
	node.lastPath = path
	node.lastSeenAt = time.Now()
	lb.totalRequests++

	lb.addEventf("%s %s -> node-%d :%d", method, path, node.ID, node.Port)
}

func (lb *loadBalancer) startHealthChecker(ctx context.Context) {
	ticker := time.NewTicker(lb.healthInterval)

	go func() {
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				lb.checkAllNodes()
			}
		}
	}()
}

func (lb *loadBalancer) checkAllNodes() {
	nodes := lb.allNodesSnapshot()
	for _, node := range nodes {
		lb.setNodeAlive(node.ID, lb.isNodeHealthy(node))
	}
}

func (lb *loadBalancer) isNodeHealthy(node *backendNode) bool {
	healthURL := *node.URL
	healthURL.Path = "/health"
	healthURL.RawQuery = ""

	req, err := http.NewRequest(http.MethodGet, healthURL.String(), nil)
	if err != nil {
		return false
	}

	resp, err := lb.healthClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	return resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices
}

func (lb *loadBalancer) shutdownWorkers(ctx context.Context) {
	for _, node := range lb.detachAllNodes() {
		if err := node.shutdown(ctx); err != nil {
			log.Printf("[shutdown] worker node %d: %v", node.ID, err)
		}
	}
}

func (lb *loadBalancer) addEventf(format string, args ...any) {
	entry := fmt.Sprintf("%s | %s", time.Now().Format("15:04:05"), fmt.Sprintf(format, args...))

	lb.eventsMu.Lock()
	defer lb.eventsMu.Unlock()

	lb.events = append(lb.events, entry)
	if len(lb.events) > lb.maxEvents {
		lb.events = lb.events[len(lb.events)-lb.maxEvents:]
	}
}

func (lb *loadBalancer) recentEvents() []string {
	lb.eventsMu.Lock()
	defer lb.eventsMu.Unlock()

	events := make([]string, len(lb.events))
	copy(events, lb.events)
	return events
}

type dashboardSnapshot struct {
	TotalNodes     int
	HealthyNodes   int
	TotalRequests  uint64
	RoundRobinTick uint64
	Nodes          []nodeStatus
	Events         []string
}

func (lb *loadBalancer) snapshot() dashboardSnapshot {
	totalNodes, healthyNodes := lb.healthSummary()

	lb.mu.RLock()
	totalRequests := lb.totalRequests
	lb.mu.RUnlock()
	roundRobinTick := atomic.LoadUint64(&lb.rrCounter)

	return dashboardSnapshot{
		TotalNodes:     totalNodes,
		HealthyNodes:   healthyNodes,
		TotalRequests:  totalRequests,
		RoundRobinTick: roundRobinTick,
		Nodes:          lb.nodeStatuses(),
		Events:         lb.recentEvents(),
	}
}

func (lb *loadBalancer) startDashboard(ctx context.Context, lbPort int) {
	ticker := time.NewTicker(1 * time.Second)

	go func() {
		defer ticker.Stop()

		for {
			lb.renderDashboard(lbPort)

			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (lb *loadBalancer) renderDashboard(lbPort int) {
	snapshot := lb.snapshot()

	var builder strings.Builder
	builder.WriteString("\033[H\033[2J")
	builder.WriteString("=============================================\n")
	builder.WriteString("      GO LOAD BALANCER LIVE DASHBOARD\n")
	builder.WriteString("=============================================\n")
	builder.WriteString(fmt.Sprintf("LB Endpoint     : http://localhost:%d\n", lbPort))
	builder.WriteString("Scale Endpoint  : POST /scale?count=N\n")
	builder.WriteString("Nodes Endpoint  : GET  /nodes\n")
	builder.WriteString("Health Endpoint : GET  /health\n")
	builder.WriteString(fmt.Sprintf("Updated At      : %s\n\n", time.Now().Format("15:04:05")))

	builder.WriteString("Summary\n")
	builder.WriteString(fmt.Sprintf("  Nodes Alive   : %d / %d\n", snapshot.HealthyNodes, snapshot.TotalNodes))
	builder.WriteString(fmt.Sprintf("  Total Requests: %d\n", snapshot.TotalRequests))
	builder.WriteString(fmt.Sprintf("  RR Counter    : %d\n\n", snapshot.RoundRobinTick))

	builder.WriteString("Current Nodes\n")
	builder.WriteString("  ID   Port   Status   Requests   Last Request            Last Seen\n")
	builder.WriteString("  ---------------------------------------------------------------\n")
	if len(snapshot.Nodes) == 0 {
		builder.WriteString("  -    -      -        -          no worker nodes\n")
	} else {
		for _, node := range snapshot.Nodes {
			status := "DEAD"
			if node.Alive {
				status = "ALIVE"
			}

			lastRequest := "-"
			if node.LastMethod != "" || node.LastPath != "" {
				lastRequest = strings.TrimSpace(node.LastMethod + " " + node.LastPath)
			}

			builder.WriteString(fmt.Sprintf(
				"  %-4d %-6d %-7s %-10d %-22s %s\n",
				node.ID,
				node.Port,
				status,
				node.RequestCount,
				truncate(lastRequest, 22),
				fallback(node.LastSeenAt, "-"),
			))
		}
	}

	builder.WriteString("\nRecent Events\n")
	builder.WriteString("  ---------------------------------------------------------------\n")
	if len(snapshot.Events) == 0 {
		builder.WriteString("  waiting for traffic...\n")
	} else {
		for _, event := range snapshot.Events {
			builder.WriteString("  " + event + "\n")
		}
	}

	builder.WriteString("\nTry This\n")
	builder.WriteString(fmt.Sprintf("  curl http://localhost:%d/\n", lbPort))
	builder.WriteString(fmt.Sprintf("  curl http://localhost:%d/demo\n", lbPort))
	builder.WriteString(fmt.Sprintf("  curl -X POST \"http://localhost:%d/scale?count=5\"\n", lbPort))
	builder.WriteString("\nPress Ctrl+C to stop.\n")

	fmt.Print(builder.String())
}

func truncate(value string, width int) string {
	if len(value) <= width {
		return value
	}

	if width <= 3 {
		return value[:width]
	}

	return value[:width-3] + "..."
}

func fallback(value string, defaultValue string) string {
	if value == "" {
		return defaultValue
	}
	return value
}

func formatClock(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format("15:04:05")
}

func startWorkerNode(id int, port int) (*backendNode, error) {
	targetURL, err := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", port))
	if err != nil {
		return nil, err
	}

	node := &backendNode{
		ID:     id,
		Port:   port,
		URL:    targetURL,
		alive:  true,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"nodeID": node.ID,
			"status": "alive",
		})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"message": "request served by worker node",
			"nodeID":  node.ID,
			"port":    node.Port,
			"method":  r.Method,
			"path":    r.URL.Path,
		})
	})

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: mux,
	}
	node.server = server

	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return nil, err
	}

	go func() {
		<-node.stopCh
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := node.server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[worker %d] shutdown error: %v", node.ID, err)
		}
	}()

	go func() {
		defer close(node.doneCh)
		if err := node.server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[worker %d] serve error: %v", node.ID, err)
		}
	}()

	return node, nil
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[http] write response error: %v", err)
	}
}

func main() {
	initialNodes := flag.Int("nodes", 3, "initial number of worker nodes")
	loadBalancerPort := flag.Int("lb-port", 8000, "port for the load balancer")
	workerBasePort := flag.Int("worker-base-port", 8081, "first port for worker nodes")
	healthInterval := flag.Duration("health-interval", 5*time.Second, "health check interval")
	dashboardEnabled := flag.Bool("dashboard", true, "show live terminal dashboard")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	lb := newLoadBalancer(*workerBasePort, *healthInterval)
	if err := lb.scaleTo(context.Background(), *initialNodes); err != nil {
		log.Fatalf("boot worker nodes: %v", err)
	}
	lb.addEventf("system boot -> load balancer starting with %d nodes", *initialNodes)

	lb.startHealthChecker(ctx)
	if *dashboardEnabled {
		lb.startDashboard(ctx, *loadBalancerPort)
	}

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", *loadBalancerPort),
		Handler: lb.routes(),
	}

	go func() {
		<-ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[shutdown] load balancer: %v", err)
		}

		lb.addEventf("system shutdown -> stopping all worker nodes")
		lb.shutdownWorkers(shutdownCtx)
	}()

	lb.addEventf("load balancer listening on %s", server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("load balancer error: %v", err)
	}

	fmt.Print("\033[H\033[2J")
	log.Println("load balancer stopped")
}
