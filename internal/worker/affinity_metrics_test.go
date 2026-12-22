package worker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/affinity/distriscrape/internal/metrics"
	dto "github.com/prometheus/client_model/go"
)

func gatherMetricValue(t *testing.T, m *metrics.M, name string, labels map[string]string) (counter, gauge float64, histCount uint64) {
	t.Helper()
	fams, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range fams {
		if fam.GetName() != name {
			continue
		}
		for _, metric := range fam.GetMetric() {
			if matchMetricLabels(metric.GetLabel(), labels) {
				if metric.Counter != nil {
					counter = metric.GetCounter().GetValue()
				}
				if metric.Gauge != nil {
					gauge = metric.GetGauge().GetValue()
				}
				if metric.Histogram != nil {
					histCount = metric.GetHistogram().GetSampleCount()
				}
				return
			}
		}
	}
	return
}

func matchMetricLabels(pairs []*dto.LabelPair, want map[string]string) bool {
	for k, v := range want {
		found := false
		for _, p := range pairs {
			if p.GetName() == k && p.GetValue() == v {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func TestRaftLeaderChangesMetricIncrementsOnElection(t *testing.T) {
	m := metrics.New("test", "w-0")
	n := startNode(t, "w-0", freePorts(t, 1)[0], t.TempDir(), true)
	t.Cleanup(n.stop)
	n.raft.SetMetrics(m)

	eventually(t, 10*time.Second, "w-0 leader", n.raft.IsLeader)
	eventually(t, 5*time.Second, "leader change metric incremented", func() bool {
		c, _, _ := gatherMetricValue(t, m, "affinity_raft_leader_changes_total", map[string]string{"node_id": "w-0"})
		return c >= 1
	})
}

func TestPlacerRecordsRebalanceAssignedAndMovedMetrics(t *testing.T) {
	ports := freePorts(t, 2)
	n0 := startNode(t, "w-0", ports[0], t.TempDir(), true)
	n1 := startNode(t, "w-1", ports[1], t.TempDir(), false)
	t.Cleanup(func() {
		n1.stop()
		n0.stop()
	})
	eventually(t, 10*time.Second, "w-0 leader", n0.raft.IsLeader)

	targets := make([]string, 20)
	for i := range targets {
		targets[i] = fmt.Sprintf("series-%d", i)
	}

	m := metrics.New("test", "w-0")
	p := NewPlacer(n0.raft, n0.ring, func() ([]string, error) { return targets, nil })
	p.Metrics = m
	p.push = func(context.Context, string, handoffRequest) error { return nil }

	// Initial placement with 1 node.
	p.Reconcile(context.Background())
	_, g0, _ := gatherMetricValue(t, m, "affinity_ring_targets_assigned", map[string]string{"worker_id": "w-0"})
	if g0 != float64(len(targets)) {
		t.Fatalf("initial w-0 assigned = %v, want %d", g0, len(targets))
	}

	// Join second worker -> trigger="join", targets move from w-0 to w-1.
	joinRetry(t, []string{n0.addr}, "w-1", n1.addr)
	p.Reconcile(context.Background())

	_, g0After, _ := gatherMetricValue(t, m, "affinity_ring_targets_assigned", map[string]string{"worker_id": "w-0"})
	_, g1After, _ := gatherMetricValue(t, m, "affinity_ring_targets_assigned", map[string]string{"worker_id": "w-1"})
	if g0After+g1After != float64(len(targets)) {
		t.Fatalf("assigned sum after join = %v + %v, want %d", g0After, g1After, len(targets))
	}
	if g1After == 0 {
		t.Fatalf("expected w-1 to receive some targets after join, got 0")
	}

	movedJoin, _, _ := gatherMetricValue(t, m, "affinity_ring_targets_moved_total", map[string]string{"reason": "join"})
	if movedJoin != g1After {
		t.Fatalf("moved on join = %v, want %v (targets given to w-1)", movedJoin, g1After)
	}
	_, _, rebalJoin := gatherMetricValue(t, m, "affinity_rebalance_duration_seconds", map[string]string{"trigger": "join"})
	if rebalJoin != 1 {
		t.Fatalf("rebalance duration count for join = %d, want 1", rebalJoin)
	}

	// Remove second worker -> trigger="leave", targets move back to w-0.
	if err := n0.raft.Leave("w-1"); err != nil {
		t.Fatal(err)
	}
	p.Reconcile(context.Background())
	movedLeave, _, _ := gatherMetricValue(t, m, "affinity_ring_targets_moved_total", map[string]string{"reason": "leave"})
	if movedLeave != g1After {
		t.Fatalf("moved on leave = %v, want %v", movedLeave, g1After)
	}
	_, _, rebalLeave := gatherMetricValue(t, m, "affinity_rebalance_duration_seconds", map[string]string{"trigger": "leave"})
	if rebalLeave != 1 {
		t.Fatalf("rebalance duration count for leave = %d, want 1", rebalLeave)
	}
}

func TestPlacerUsesRaftOwnersBaselineOnFailoverAndDeletesGaugesOnLoss(t *testing.T) {
	n := startNode(t, "w-0", freePorts(t, 1)[0], t.TempDir(), true)
	t.Cleanup(n.stop)
	eventually(t, 10*time.Second, "w-0 leader", n.raft.IsLeader)

	targets := []string{"a", "b", "c"}
	// Seed replicated ownership claiming departed node "w-old" owns all targets.
	if err := n.raft.CommitAssignment("w-old", n.raft.Epoch(), targets); err != nil {
		t.Fatal(err)
	}

	m := metrics.New("test", "w-0")
	p := NewPlacer(n.raft, n.ring, func() ([]string, error) { return targets, nil })
	p.Metrics = m
	p.push = func(context.Context, string, handoffRequest) error { return nil }

	// First reconcile on a fresh leader uses replicated Owners() as baseline.
	p.Reconcile(context.Background())
	movedFailover, _, _ := gatherMetricValue(t, m, "affinity_ring_targets_moved_total", map[string]string{"reason": "failover"})
	if movedFailover != float64(len(targets)) {
		t.Fatalf("failover moved = %v, want %d", movedFailover, len(targets))
	}

	// Simulate an equal-count membership swap (1 joined, 1 left -> same length).
	p.prevMembers = map[string]string{"w-old": "127.0.0.1:9999"}
	p.Reconcile(context.Background())
	_, _, rebalSwap := gatherMetricValue(t, m, "affinity_rebalance_duration_seconds", map[string]string{"trigger": "membership_change"})
	if rebalSwap != 1 {
		t.Fatalf("rebalance duration count for membership_change = %d, want 1", rebalSwap)
	}

	// Shutdown removes leadership; Reconcile clears tracked assignment gauges.
	n.stop()
	p.Reconcile(context.Background())
	fams, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range fams {
		if fam.GetName() == "affinity_ring_targets_assigned" && len(fam.GetMetric()) != 0 {
			t.Fatalf("expected assignment gauge series deleted on leadership loss, got %d", len(fam.GetMetric()))
		}
	}
}

func TestLeaderKillIsRecordedAsFailoverThroughDeadVoterEviction(t *testing.T) {
	ports := freePorts(t, 3)
	ids := []string{"w-0", "w-1", "w-2"}
	nodes := make([]*testNode, 3)
	for i := range nodes {
		nodes[i] = startNode(t, ids[i], ports[i], t.TempDir(), i == 0)
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			if n != nil {
				n.stop()
			}
		}
	})
	eventually(t, 10*time.Second, "w-0 leader", nodes[0].raft.IsLeader)
	peers := []string{nodes[0].addr, nodes[1].addr, nodes[2].addr}
	joinRetry(t, peers, ids[1], nodes[1].addr)
	joinRetry(t, peers, ids[2], nodes[2].addr)

	targets := make([]string, 12)
	for i := range targets {
		targets[i] = fmt.Sprintf("series-%d", i)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	byNode := map[*testNode]*metrics.M{}
	for _, n := range nodes {
		p := NewPlacer(n.raft, n.ring, func() ([]string, error) { return targets, nil })
		p.interval = 50 * time.Millisecond
		p.Metrics = metrics.New("test", n.id)
		byNode[n] = p.Metrics
		go p.Run(ctx)
	}
	eventually(t, 10*time.Second, "initial placement replicated", func() bool {
		for _, n := range nodes {
			if len(n.raft.Owners()) != len(targets) {
				return false
			}
		}
		return ownedOnce(nodes, targets)
	})

	orphaned := 0
	for _, owner := range nodes[0].raft.Owners() {
		if owner == ids[0] {
			orphaned++
		}
	}
	if orphaned == 0 {
		t.Fatal("leader owns no targets; test cannot observe any movement")
	}
	nodes[0].stop()
	nodes[0] = nil

	var m *metrics.M
	eventually(t, 10*time.Second, "new leader elected", func() bool {
		for _, n := range nodes {
			if n != nil && n.raft.IsLeader() {
				m = byNode[n]
				return true
			}
		}
		return false
	})
	observed := func(trigger string) uint64 {
		_, _, c := gatherMetricValue(t, m, "affinity_rebalance_duration_seconds", map[string]string{"trigger": trigger})
		return c
	}
	eventually(t, 15*time.Second, "rebalance duration observed", func() bool {
		return observed("failover")+observed("leave") > 0
	})

	if f, l := observed("failover"), observed("leave"); f != 1 || l != 0 {
		t.Fatalf("observations: failover=%d leave=%d, want 1 and 0", f, l)
	}
	moved, _, _ := gatherMetricValue(t, m, "affinity_ring_targets_moved_total", map[string]string{"reason": "failover"})
	if moved != float64(orphaned) {
		t.Fatalf("failover moved = %v, want %d", moved, orphaned)
	}
}
