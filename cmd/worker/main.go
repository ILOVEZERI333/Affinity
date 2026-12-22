package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/affinity/distriscrape/internal/metrics"
	"github.com/affinity/distriscrape/internal/scraper"
	"github.com/affinity/distriscrape/internal/worker"
)

// Config is read from the environment. The operator sets these on the
// worker StatefulSet's pod template from the DistributedScraper spec.
type Config struct {
	ClusterID        string // CR namespace/name, stamped on every log line and metric
	NodeID           string // usually the pod name (ordinal-stable via StatefulSet)
	BindAddr         string // Raft transport listen address
	AdvertiseAddr    string // stable address peers use to reach this node's Raft transport
	APIBindAddr      string // peer API (join/handoff) listen address
	MetricsAddr      string // isolated Prometheus /metrics listen address
	PeerAddrs        []string
	Bootstrap        bool // true for pod ordinal 0 only
	DataDir          string
	TargetsFile      string // newline-separated target IDs (operator's mounted ConfigMap)
	SyncInterval     time.Duration
	DeadVoterTimeout time.Duration
	WebhookURL       string
	SourceURL        string // chapter-list endpoint, "{target}" is substituted
}

func loadConfig() Config {
	interval, err := time.ParseDuration(getenv("SYNC_INTERVAL", "30s"))
	if err != nil {
		fatal("invalid SYNC_INTERVAL", err)
	}

	deadVoterTimeout, err := time.ParseDuration(getenv("DEAD_VOTER_TIMEOUT", worker.DefaultDeadVoterTimeout.String()))
	if err != nil {
		fatal("invalid DEAD_VOTER_TIMEOUT", err)
	}

	var peers []string
	if raw := os.Getenv("PEER_ADDRS"); raw != "" {
		peers = strings.Split(raw, ",")
	}

	nodeID := getenv("NODE_ID", os.Getenv("POD_NAME"))
	bindAddr := getenv("BIND_ADDR", ":7946")

	return Config{
		ClusterID:        getenv("CLUSTER_ID", "local"),
		NodeID:           nodeID,
		BindAddr:         bindAddr,
		AdvertiseAddr:    getenv("ADVERTISE_ADDR", advertiseAddrFor(nodeID, bindAddr, peers)),
		APIBindAddr:      getenv("API_BIND_ADDR", ":7947"),
		MetricsAddr:      getenv("METRICS_ADDR", ":9090"),
		PeerAddrs:        peers,
		Bootstrap:        bootstrapFromEnv(),
		DataDir:          getenv("DATA_DIR", "/data/raft"),
		TargetsFile:      getenv("TARGETS_FILE", "/etc/affinity/targets.yaml"),
		SyncInterval:     interval,
		DeadVoterTimeout: deadVoterTimeout,
		WebhookURL:       os.Getenv("WEBHOOK_URL"),
		SourceURL:        os.Getenv("SOURCE_URL"),
	}
}

// advertiseAddrFor finds this node's own entry in PEER_ADDRS (the operator
// builds each as "{pod}.{svc}.{ns}.svc.cluster.local:{port}"), which is its
// stable headless-Service DNS name. Outside Kubernetes there is no such
// entry, so fall back to localhost on the bind port.
func advertiseAddrFor(nodeID, bindAddr string, peers []string) string {
	for _, p := range peers {
		if strings.HasPrefix(p, nodeID+".") {
			return p
		}
	}
	_, port, err := net.SplitHostPort(bindAddr)
	if err != nil {
		return bindAddr
	}
	return net.JoinHostPort("localhost", port)
}

// metricsHandler isolates Prometheus scrapes on a dedicated port.
func metricsHandler(h http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", h)
	return mux
}

// fatal logs a startup error and exits.
func fatal(msg string, err error) {
	slog.Error(msg, "action", "startup", "status", "error", "error", err)
	os.Exit(1)
}

// setupLogging makes structured logs (JSON unless LOG_FORMAT=text) the default,
// stamping node and cluster on every line.
func setupLogging(cluster, node string) {
	var h slog.Handler = slog.NewJSONHandler(os.Stderr, nil)
	if os.Getenv("LOG_FORMAT") == "text" {
		h = slog.NewTextHandler(os.Stderr, nil)
	}
	slog.SetDefault(slog.New(h).With("cluster", cluster, "node", node))
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// bootstrapFromEnv honors BOOTSTRAP when set; otherwise ordinal-0 pods bootstrap
// (StatefulSet pod names end with "-0").
func bootstrapFromEnv() bool {
	switch os.Getenv("BOOTSTRAP") {
	case "true":
		return true
	case "false":
		return false
	default:
		podName := getenv("NODE_ID", os.Getenv("POD_NAME"))
		return strings.HasSuffix(podName, "-0")
	}
}

// maintainMembership keeps this node in the cluster. A node with no known
// leader is either brand new or was evicted as a dead voter while it was down,
// so it asks the cluster to (re)add it. Joining is idempotent. The leader
// never needs to join: it already is the cluster.
//
// A node cut off from the leader for longer than DeadVoterTimeout has likely
// been evicted, and its targets reassigned, so it stops scraping (zombie
// handling, Phase 9). The leader re-hands it targets once it rejoins.
func maintainMembership(ctx context.Context, n *worker.RaftNode, cfg Config, stopScraping func()) {
	var leaderlessSince time.Time
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if n.IsLeader() || n.LeaderAddr() != "" {
			leaderlessSince = time.Time{}
			continue
		}
		if leaderlessSince.IsZero() {
			leaderlessSince = time.Now()
		} else if time.Since(leaderlessSince) > cfg.DeadVoterTimeout {
			stopScraping()
		}
		if err := worker.JoinCluster(ctx, cfg.PeerAddrs, cfg.NodeID, cfg.AdvertiseAddr); err != nil {
			slog.Warn("join failed", "action", "join", "status", "error", "error", err)
			continue
		}
		slog.Info("joined cluster", "action", "join", "status", "ok")
	}
}

func main() {
	cfg := loadConfig()
	setupLogging(cfg.ClusterID, cfg.NodeID)
	if cfg.NodeID == "" {
		fatal("NODE_ID (or POD_NAME) must be set", nil)
	}
	m := metrics.New(cfg.ClusterID, cfg.NodeID)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	exitCode := 0
	defer func() { // registered before the raft shutdown defer, so it runs after it
		if exitCode != 0 {
			os.Exit(exitCode)
		}
	}()

	raftNode, err := worker.NewRaftNode(worker.RaftNodeConfig{
		NodeID:           cfg.NodeID,
		BindAddr:         cfg.BindAddr,
		AdvertiseAddr:    cfg.AdvertiseAddr,
		DataDir:          cfg.DataDir,
		Bootstrap:        cfg.Bootstrap,
		DeadVoterTimeout: cfg.DeadVoterTimeout,
	})
	if err != nil {
		fatal("failed to start raft node", err)
	}
	defer func() {
		if err := raftNode.Shutdown(); err != nil {
			slog.Error("raft shutdown failed", "action", "shutdown", "status", "error", "error", err)
		}
	}()
	raftNode.SetMetrics(m)

	// The ring starts empty: on the leader, the placer fills it from the Raft
	// voters each tick. Followers never consult it.
	ring := worker.NewHashRing(64)

	peerServer := worker.NewServer(cfg.APIBindAddr, raftNode, ring)
	peerServer.SetMetrics(m)
	engine := scraper.NewEngine(cfg.WebhookURL)
	engine.Metrics = m
	engine.SourceURL = cfg.SourceURL
	// Delivery state (pending notifications and high-water marks) is replicated
	// through Raft, so it follows a target when the ring moves it and survives
	// this node dying. Writes are fenced by the epoch of our latest handoff.
	engine.Outbox = worker.NewOutboxClient(raftNode, peerServer.Epoch)

	// Accepted handoffs replace the engine's target set. Every node does this;
	// only the leader runs the placer that sends them.
	peerServer.SetTargetSink(engine.SetTargets)
	placer := worker.NewPlacer(raftNode, ring, worker.FileTargets(cfg.TargetsFile))
	placer.Metrics = m
	peerServer.Placer = placer
	prober := worker.NewProber(worker.SelfCheck(cfg.APIBindAddr), m)
	peerServer.Prober = prober
	go placer.Run(ctx)
	go prober.Run(ctx, worker.ProbeInterval)

	go func() {
		if err := peerServer.ListenAndServe(ctx); err != nil {
			slog.Error("peer server stopped", "action", "serve", "status", "error", "error", err)
		}
	}()

	// Kubernetes liveness probe target (httpGet /healthz). It intentionally
	// ignores Raft state: failure *detection* of peers is Raft's job, and tying
	// the probe to it would make Kubernetes restart healthy pods during an election.
	healthSrv := &http.Server{
		Addr:              getenv("HEALTH_ADDR", ":8080"),
		Handler:           worker.HealthHandler(func() bool { return peerServer.Status().Ready() }, m.Handler()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	healthErr := make(chan error, 1)
	go func() {
		if err := healthSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			healthErr <- err
		}
	}()
	go func() {
		<-ctx.Done()
		_ = healthSrv.Close()
	}()

	// Isolated Prometheus metrics server so scrapes stay off the main data path.
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           metricsHandler(m.Handler()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	metricsErr := make(chan error, 1)
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			metricsErr <- err
		}
	}()
	go func() {
		select {
		case err := <-metricsErr:
			// Do not tear down Raft or scraping if only the optional dedicated
			// metrics port fails to bind; :8080/metrics remains available.
			slog.Error("metrics server failed", "action", "serve", "status", "error", "error", err)
		case <-ctx.Done():
		}
	}()
	go func() {
		<-ctx.Done()
		_ = metricsSrv.Close()
	}()

	go engine.Run(ctx, cfg.SyncInterval)
	go maintainMembership(ctx, raftNode, cfg, func() {
		slog.Warn("cut off from leader; dropping targets", "action", "zombie_stop", "status", "ok")
		engine.SetTargets(nil)
	})

	slog.Info("worker ready", "action", "start", "status", "ok", "bind", cfg.BindAddr)
	select {
	case <-ctx.Done():
	case err := <-healthErr:
		// Without a probe target Kubernetes would kill the pod anyway; exit visibly.
		slog.Error("health server failed", "action", "serve", "status", "error", "error", err)
		exitCode = 1
	}
	slog.Info("worker shutting down", "action", "shutdown", "status", "ok")
}
