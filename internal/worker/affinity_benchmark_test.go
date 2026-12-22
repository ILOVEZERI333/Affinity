package worker

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/affinity/distriscrape/internal/metrics"
	"github.com/affinity/distriscrape/internal/scraper"
)

func TestBenchmarkConsistentHashingScale(t *testing.T) {
	const initialN = 3
	const totalT = 120
	targets := make([]string, totalT)
	for i := range targets {
		targets[i] = fmt.Sprintf("series-%d", i)
	}

	r := NewHashRing(64)
	for i := 0; i < initialN; i++ {
		r.AddNode(fmt.Sprintf("w-%d", i))
	}
	before := map[string]string{}
	for _, tgt := range targets {
		before[tgt], _ = r.Get(tgt)
	}

	// Add 1 worker (N -> N+1).
	r.AddNode("w-3")
	afterAdd := r.Assign(targets)
	movedAdd := 0
	maxLoad, minLoad := 0, totalT
	for workerID, ts := range afterAdd {
		if len(ts) > maxLoad {
			maxLoad = len(ts)
		}
		if len(ts) < minLoad {
			minLoad = len(ts)
		}
		for _, tgt := range ts {
			if before[tgt] != workerID {
				movedAdd++
			}
		}
	}

	// Remove 1 worker (N+1 -> N).
	beforeRemove := map[string]string{}
	for workerID, ts := range afterAdd {
		for _, tgt := range ts {
			beforeRemove[tgt] = workerID
		}
	}
	r.RemoveNode("w-3")
	afterRemove := r.Assign(targets)
	movedRemove := 0
	for workerID, ts := range afterRemove {
		for _, tgt := range ts {
			if beforeRemove[tgt] != workerID {
				movedRemove++
			}
		}
	}

	theoretical := 100.0 / float64(initialN+1)
	addPct := 100.0 * float64(movedAdd) / float64(totalT)
	remPct := 100.0 * float64(movedRemove) / float64(totalT)
	t.Logf("Test B | N=%d T=%d | theoretical=%.1f%% | add_moved=%d/%d (%.1f%%) | remove_moved=%d/%d (%.1f%%) | skew max=%d min=%d",
		initialN, totalT, theoretical, movedAdd, totalT, addPct, movedRemove, totalT, remPct, maxLoad, minLoad)

	if movedAdd == 0 || movedRemove == 0 {
		t.Fatalf("expected non-zero key movement on scale events: add=%d remove=%d", movedAdd, movedRemove)
	}
	if maxLoad < minLoad {
		t.Fatalf("invalid load bounds: max=%d min=%d", maxLoad, minLoad)
	}
}

func TestBenchmarkLeaderKillFailover(t *testing.T) {
	const trials = 3
	var electionTimes, reassignTimes []time.Duration

	for trial := 1; trial <= trials; trial++ {
		ports := freePorts(t, 3)
		ids := []string{"w-0", "w-1", "w-2"}
		nodes := make([]*testNode, 3)
		for i := range nodes {
			nodes[i] = startNode(t, ids[i], ports[i], t.TempDir(), i == 0)
		}
		peers := []string{nodes[0].addr, nodes[1].addr, nodes[2].addr}
		eventually(t, 10*time.Second, "w-0 leader", nodes[0].raft.IsLeader)
		joinRetry(t, peers, ids[1], nodes[1].addr)
		joinRetry(t, peers, ids[2], nodes[2].addr)

		targets := make([]string, 12)
		for i := range targets {
			targets[i] = fmt.Sprintf("manhwa-%d", i)
		}
		ctx, cancel := context.WithCancel(context.Background())
		for _, n := range nodes {
			p := NewPlacer(n.raft, n.ring, func() ([]string, error) { return targets, nil })
			p.interval = 50 * time.Millisecond
			go p.Run(ctx)
		}
		eventually(t, 10*time.Second, "initial placement", func() bool {
			return ownedOnce(nodes, targets)
		})

		// Identify and kill the active leader.
		leaderIdx := -1
		for i, n := range nodes {
			if n.raft.IsLeader() {
				leaderIdx = i
				break
			}
		}
		if leaderIdx < 0 {
			cancel()
			t.Fatal("no leader found")
		}
		killAt := time.Now()
		nodes[leaderIdx].stop()
		nodes[leaderIdx] = nil

		// Measure leader election time on survivors.
		var electDur time.Duration
		eventually(t, 10*time.Second, "new leader elected", func() bool {
			for _, n := range nodes {
				if n != nil && n.raft.IsLeader() {
					electDur = time.Since(killAt)
					return true
				}
			}
			return false
		})

		// Measure full reassignment time (all targets owned once by survivors).
		var reassignDur time.Duration
		eventually(t, 15*time.Second, "full reassignment on survivors", func() bool {
			for _, n := range nodes {
				if n != nil && len(n.raft.Voters()) != 2 {
					return false
				}
			}
			if ownedOnce(nodes, targets) {
				reassignDur = time.Since(killAt)
				return true
			}
			return false
		})

		electionTimes = append(electionTimes, electDur)
		reassignTimes = append(reassignTimes, reassignDur)
		t.Logf("Test A | Trial %d | election=%s | full_reassignment=%s",
			trial, electDur.Round(time.Millisecond), reassignDur.Round(time.Millisecond))

		cancel()
		for _, n := range nodes {
			if n != nil {
				n.stop()
			}
		}
	}

	sort.Slice(electionTimes, func(i, j int) bool { return electionTimes[i] < electionTimes[j] })
	sort.Slice(reassignTimes, func(i, j int) bool { return reassignTimes[i] < reassignTimes[j] })
	t.Logf("Test A | MEDIAN (n=%d) | election=%s (range %s..%s) | full_reassignment=%s (range %s..%s)",
		trials,
		electionTimes[1].Round(time.Millisecond), electionTimes[0].Round(time.Millisecond), electionTimes[2].Round(time.Millisecond),
		reassignTimes[1].Round(time.Millisecond), reassignTimes[0].Round(time.Millisecond), reassignTimes[2].Round(time.Millisecond))
}

func TestBenchmarkDownstreamFailureInjection(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	wh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			time.Sleep(150 * time.Millisecond) // trigger timeout
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer wh.Close()

	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"number":"1"},{"number":"2"}]`))
	}))
	defer src.Close()

	e := scraper.NewEngine(wh.URL)
	m := metrics.New("bench", "w-0")
	e.Metrics = m
	e.HTTPClient = &http.Client{Timeout: 40 * time.Millisecond}
	e.BackoffBase = 1 * time.Millisecond
	e.SourceURL = src.URL + "/series/" + scraper.TargetPlaceholder
	e.SetTargets([]string{"solo"})
	_ = e.Outbox.Baseline(context.Background(), "solo", 1)

	e.Run(func() context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		t.Cleanup(cancel)
		return ctx
	}(), 5*time.Millisecond)

	// One retry after backoff should deliver cleanly.
	time.Sleep(5 * time.Millisecond)
	e.Run(func() context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		t.Cleanup(cancel)
		return ctx
	}(), 5*time.Millisecond)

	_, _, timeoutCount := gatherMetricValue(t, m, "affinity_webhook_delivery_duration_seconds", map[string]string{"status_class": "timeout"})
	retried, _, _ := gatherMetricValue(t, m, "affinity_webhook_events_total", map[string]string{"outcome": "retried"})
	delivered, _, _ := gatherMetricValue(t, m, "affinity_webhook_events_total", map[string]string{"outcome": "delivered"})
	pending := e.Outbox.(*scraper.LocalOutbox).Pending()
	hw, ok := e.Outbox.HighWater("solo")
	t.Logf("Test C | timeout_hist_count=%d | retried=%v | delivered=%v | pending=%d | high_water=%v", timeoutCount, retried, delivered, len(pending), hw)
	if timeoutCount < 1 || retried < 1 || delivered < 1 {
		t.Fatalf("expected timeout>=1 retried>=1 delivered>=1, got timeout=%d retried=%v delivered=%v",
			timeoutCount, retried, delivered)
	}
	if len(pending) != 0 || !ok || hw != 2 {
		t.Fatalf("expected recovered outbox ack (pending=0, high_water=2), got pending=%d ok=%v high_water=%v",
			len(pending), ok, hw)
	}
}
