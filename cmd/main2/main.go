package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type BackendNode struct {
	ID     int
	Port   int
	URL    *url.URL
	Server *http.Server
	Alive  bool
	stopCh chan struct{}
	doneCh chan struct{}
}

func (n *BackendNode) Shutdown(ctx context.Context) error {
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

type NodeStatus struct {
	ID    int    `json:"id"`
	Port  int    `json:"port"`
	URL   string `json:"url"`
	Alive bool   `json:"alive"`
}

type LoadBalancer struct {
	mu           sync.RWMutex
	scaleMu      sync.Mutex
	backends     []*BackendNode
	counter      uint64
	nextID       int
	nextPort     int
	healthClient *http.Client
}

func NewLoadBalancer(startPort int) *LoadBalancer {
	return &LoadBalancer{
		backends: make([]*BackendNode, 0),
		nextID:   1,
		nextPort: startPort,
		healthClient: &http.Client{
			Timeout: 2 * time.Second,
		},
	}
}

func (lb *LoadBalancer) Scale(targetCount int) error {
	lb.scaleMu.Lock()
	defer lb.scaleMu.Unlock()

	currentCount := lb.nodeCount()
	log.Printf("[Scale] changing scale from %d to %d nodes", currentCount, targetCount)

	switch {
	case targetCount > currentCount:
		for currentCount < targetCount {
			node, err := startWorkerNode(lb.nextID, lb.nextPort)
			if err != nil {
				return fmt.Errorf("start worker node %d on port %d: %w", lb.nextID, lb.nextPort, err)
			}

			lb.mu.Lock()
			lb.backends = append(lb.backends, node)
			lb.nextID++
			lb.nextPort++
			lb.mu.Unlock()

			currentCount++
			log.Printf("[Scale] added node-%d on :%d", node.ID, node.Port)
		}

	case targetCount < currentCount:
		nodesToStop := lb.detachLastNodes(currentCount - targetCount)
		for _, node := range nodesToStop {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := node.Shutdown(shutdownCtx)
			cancel()
			if err != nil {
				return fmt.Errorf("shutdown node-%d: %w", node.ID, err)
			}

			log.Printf("[Scale] removed node-%d on :%d", node.ID, node.Port)
		}
	}

	return nil
}

func (lb *LoadBalancer) HandleRequest(w http.ResponseWriter, r *http.Request) {
	targetNode, err := lb.nextAliveBackend()
	if err != nil {
		http.Error(w, "Service Unavailable (No active nodes)", http.StatusServiceUnavailable)
		return
	}

	log.Printf("[LB] routing %s %s to node-%d (%s)", r.Method, r.URL.Path, targetNode.ID, targetNode.URL.String())

	proxy := httputil.NewSingleHostReverseProxy(targetNode.URL)
	proxy.ModifyResponse = func(resp *http.Response) error {
		resp.Header.Set("X-Backend-Node-ID", strconv.Itoa(targetNode.ID))
		resp.Header.Set("X-Backend-Port", strconv.Itoa(targetNode.Port))
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("[LB] proxy error to node-%d: %v", targetNode.ID, err)
		lb.setBackendAlive(targetNode.ID, false)
		http.Error(w, "Bad Gateway", http.StatusBadGateway)
	}

	proxy.ServeHTTP(w, r)
}

func (lb *LoadBalancer) HandleScaleAPI(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Use POST /scale?count=<number>", http.StatusMethodNotAllowed)
		return
	}

	countStr := r.URL.Query().Get("count")
	count, err := strconv.Atoi(countStr)
	if err != nil || count < 0 {
		http.Error(w, "Invalid count parameter", http.StatusBadRequest)
		return
	}

	if err := lb.Scale(count); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"desiredCount": count,
		"nodes":        lb.nodeStatuses(),
	})
}

func (lb *LoadBalancer) HandleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Use GET /nodes", http.StatusMethodNotAllowed)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"nodes": lb.nodeStatuses(),
	})
}

func (lb *LoadBalancer) HandleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Use GET /health", http.StatusMethodNotAllowed)
		return
	}

	total, alive := lb.healthSummary()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"totalNodes":   total,
		"healthyNodes": alive,
	})
}

func (lb *LoadBalancer) StartHealthCheck(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)

	go func() {
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				nodes := lb.snapshotBackends()
				for _, node := range nodes {
					lb.setBackendAlive(node.ID, lb.isHealthy(node))
				}
			}
		}
	}()
}

func (lb *LoadBalancer) isHealthy(node *BackendNode) bool {
	healthURL := *node.URL
	healthURL.Path = "/health"
	healthURL.RawQuery = ""

	resp, err := lb.healthClient.Get(healthURL.String())
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	return resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices
}

func (lb *LoadBalancer) nextAliveBackend() (*BackendNode, error) {
	active := lb.activeBackends()
	if len(active) == 0 {
		return nil, errors.New("no active backends")
	}

	index := int((atomic.AddUint64(&lb.counter, 1) - 1) % uint64(len(active)))
	return active[index], nil
}

func (lb *LoadBalancer) activeBackends() []*BackendNode {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	active := make([]*BackendNode, 0, len(lb.backends))
	for _, node := range lb.backends {
		if node.Alive {
			active = append(active, node)
		}
	}

	return active
}

func (lb *LoadBalancer) snapshotBackends() []*BackendNode {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	nodes := make([]*BackendNode, len(lb.backends))
	copy(nodes, lb.backends)
	return nodes
}

func (lb *LoadBalancer) detachLastNodes(count int) []*BackendNode {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	if count > len(lb.backends) {
		count = len(lb.backends)
	}

	start := len(lb.backends) - count
	nodes := append([]*BackendNode(nil), lb.backends[start:]...)
	lb.backends = lb.backends[:start]
	return nodes
}

func (lb *LoadBalancer) shutdownAll(ctx context.Context) {
	for _, node := range lb.detachLastNodes(lb.nodeCount()) {
		if err := node.Shutdown(ctx); err != nil {
			log.Printf("[Shutdown] node-%d: %v", node.ID, err)
		}
	}
}

func (lb *LoadBalancer) setBackendAlive(nodeID int, alive bool) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	for _, node := range lb.backends {
		if node.ID != nodeID {
			continue
		}

		if node.Alive != alive {
			state := "DOWN"
			if alive {
				state = "UP"
			}
			log.Printf("[HealthCheck] node-%d (%s) is %s", node.ID, node.URL.String(), state)
		}

		node.Alive = alive
		return
	}
}

func (lb *LoadBalancer) nodeCount() int {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return len(lb.backends)
}

func (lb *LoadBalancer) nodeStatuses() []NodeStatus {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	statuses := make([]NodeStatus, 0, len(lb.backends))
	for _, node := range lb.backends {
		statuses = append(statuses, NodeStatus{
			ID:    node.ID,
			Port:  node.Port,
			URL:   node.URL.String(),
			Alive: node.Alive,
		})
	}

	return statuses
}

func (lb *LoadBalancer) healthSummary() (total int, alive int) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	total = len(lb.backends)
	for _, node := range lb.backends {
		if node.Alive {
			alive++
		}
	}

	return total, alive
}

func startWorkerNode(id int, port int) (*BackendNode, error) {
	targetURL, err := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", port))
	if err != nil {
		return nil, err
	}

	node := &BackendNode{
		ID:     id,
		Port:   port,
		URL:    targetURL,
		Alive:  true,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(1 * time.Second)
		fmt.Fprintf(w, "Hello from node-%d on port %d\n", node.ID, node.Port)
	})

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: mux,
	}
	node.Server = server

	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return nil, err
	}

	go func() {
		<-node.stopCh
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := node.Server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[Worker %d] shutdown error: %v", node.ID, err)
		}
	}()

	go func() {
		defer close(node.doneCh)
		if err := node.Server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[Worker %d] serve error: %v", node.ID, err)
		}
	}()

	return node, nil
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[HTTP] write response error: %v", err)
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	lb := NewLoadBalancer(8081)
	if err := lb.Scale(3); err != nil {
		log.Fatalf("boot worker nodes: %v", err)
	}

	lb.StartHealthCheck(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", lb.HandleHealth)
	mux.HandleFunc("/nodes", lb.HandleNodes)
	mux.HandleFunc("/scale", lb.HandleScaleAPI)
	mux.HandleFunc("/", lb.HandleRequest)

	server := &http.Server{
		Addr:    ":8000",
		Handler: mux,
	}

	go func() {
		<-ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[Shutdown] load balancer: %v", err)
		}

		lb.shutdownAll(shutdownCtx)
	}()

	log.Println("[LB] Load Balancer started on :8000")
	log.Println("[LB] try GET /, GET /nodes, POST /scale?count=5")
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("[LB] server error: %v", err)
	}
}
