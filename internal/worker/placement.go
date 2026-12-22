package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/affinity/distriscrape/internal/metrics"
)

const (
	handoffPath = "/handoff"

	// DefaultPlaceInterval is how often the leader re-evaluates placement.
	DefaultPlaceInterval = time.Second

	// resyncInterval is how long the leader trusts that a worker still holds
	// what it was last sent. A worker that restarted comes back with no targets
	// but is still a voter, so the leader would never notice; periodically
	// re-sending the (idempotent) assignment heals that.
	resyncInterval = 10 * time.Second
)

// ErrStaleEpoch is returned by a handoff whose ring epoch is older than one the
// receiving node has already accepted. It is the fence that stops a deposed
// leader (or one working from an outdated membership view) from overwriting
// newer assignments.
var ErrStaleEpoch = errors.New("stale ring epoch")

// handoffRequest is the full set of targets a node owns at a given ring epoch.
// It is a complete replacement, not a delta: anything the node scrapes that is
// not listed is dropped, which is how an old owner "stops scraping keys it no
// longer owns".
type handoffRequest struct {
	Epoch   uint64   `json:"epoch"`
	Targets []string `json:"targets"`
}

// FileTargets returns a target source that reads one target ID per line from
// path (the operator's mounted ConfigMap). Blank lines and "#" comments are
// skipped. The file is re-read on every call, so edits to the ConfigMap flow
// through to placement without a restart.
func FileTargets(path string) func() ([]string, error) {
	return func() ([]string, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var out []string
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			out = append(out, line)
		}
		return out, nil
	}
}

// HandoffRecord is the leader's latest handoff attempt to one node, for /status.
type HandoffRecord struct {
	Node    string    `json:"node"`
	Epoch   uint64    `json:"epoch"`
	Targets int       `json:"targets"`
	SentAt  time.Time `json:"sentAt"`
	Acked   bool      `json:"acked"`
	Error   string    `json:"error,omitempty"`
}

type pushedState struct {
	targets []string
	at      time.Time
}

// Placer runs on every node but only acts on the Raft leader. Each tick it
// builds the ring from the current voters, computes target -> owner, and pushes
// whatever differs from what it last told each worker.
//
// It is deliberately stateless across leadership changes: a new leader starts
// with an empty "pushed" map, so it re-sends every assignment once. That makes
// failover correct without replicating placement state through Raft (the ring
// is a pure function of voters + target list, which every node can derive).
type Placer struct {
	raft     *RaftNode
	ring     *HashRing
	targets  func() ([]string, error)
	push     func(ctx context.Context, raftAddr string, req handoffRequest) error
	interval time.Duration

	pushed         map[string]pushedState // node ID -> last successfully pushed set
	prevMembers    map[string]string      // member set from the previous reconcile on this leader
	prevOwners     map[string]string      // target -> owner from the previous reconcile on this leader
	hadPrevLeader  bool
	pendingTrigger string    // active rebalance trigger awaiting all handoffs to succeed
	pendingStart   time.Time // start time of pendingTrigger

	// Metrics is replaced by the worker's shared instruments.
	Metrics *metrics.M

	mu        sync.Mutex
	handoffs  map[string]HandoffRecord
	lastEpoch uint64
}

// Handoffs returns the latest handoff record per node (empty on a follower).
func (p *Placer) Handoffs() []HandoffRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]HandoffRecord, 0, len(p.handoffs))
	for _, h := range p.handoffs {
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Node < out[j].Node })
	return out
}

func (p *Placer) record(h HandoffRecord) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.handoffs[h.Node] = h
}

// NewPlacer wires a Placer to a Raft node and ring. targets supplies the
// current target list (see FileTargets).
func NewPlacer(raftNode *RaftNode, ring *HashRing, targets func() ([]string, error)) *Placer {
	client := &http.Client{Timeout: 3 * time.Second}
	return &Placer{
		raft:    raftNode,
		ring:    ring,
		targets: targets,
		push: func(ctx context.Context, addr string, req handoffRequest) error {
			return postHandoff(ctx, client, addr, req)
		},
		interval: DefaultPlaceInterval,
		pushed:   map[string]pushedState{},
		handoffs: map[string]HandoffRecord{},
		Metrics:  metrics.New("", ""),
	}
}

// Run reconciles placement on an interval until ctx is cancelled.
func (p *Placer) Run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.Reconcile(ctx)
		}
	}
}

// Reconcile performs one placement pass. Not safe for concurrent use; Run calls
// it from a single goroutine.
func (p *Placer) Reconcile(ctx context.Context) {
	if !p.raft.IsLeader() {
		// Only the leader writes placement. Forget what we pushed so that if we
		// become leader later we re-send everything instead of trusting stale
		// bookkeeping.
		for oldNode := range p.prevMembers {
			p.Metrics.RingTargetsAssigned.DeleteLabelValues(oldNode)
		}
		p.pushed = map[string]pushedState{}
		p.prevMembers = nil
		p.prevOwners = nil
		p.hadPrevLeader = false
		p.pendingTrigger = ""
		p.pendingStart = time.Time{}
		p.mu.Lock()
		p.handoffs = map[string]HandoffRecord{}
		p.mu.Unlock()
		p.Metrics.UnownedTargets.Set(0)
		return
	}

	rebalStart := time.Now()
	members := p.raft.Members()
	p.syncRing(members)

	trigger := ""
	if p.hadPrevLeader && !sameMemberIDs(p.prevMembers, members) {
		switch {
		case len(members) > len(p.prevMembers):
			trigger = "join"
		case len(members) < len(p.prevMembers):
			trigger = "leave"
		default:
			trigger = "membership_change"
		}
	} else if !p.hadPrevLeader && len(p.raft.OwnerNodes()) > 0 {
		trigger = "failover"
	}
	// A change that arrives before the previous one converged is part of the
	// same rebalance (leader death is a failover, then the dead voter's
	// eviction), so the first trigger and start time win.
	if trigger != "" && p.pendingTrigger == "" {
		p.pendingTrigger = trigger
		p.pendingStart = rebalStart
	}

	targets, err := p.targets()
	if err != nil {
		// Keep the current assignments rather than treating an unreadable file
		// as "no targets", which would make every worker stop scraping.
		slog.Error("read targets failed", "action", "place", "status", "error", "error", err)
		return
	}

	desired := p.ring.Assign(targets)
	newOwners := make(map[string]string, len(targets))
	for node, ts := range desired {
		p.Metrics.RingTargetsAssigned.WithLabelValues(node).Set(float64(len(ts)))
		for _, t := range ts {
			newOwners[t] = node
		}
	}
	for oldNode := range p.prevMembers {
		if _, ok := desired[oldNode]; !ok {
			p.Metrics.RingTargetsAssigned.DeleteLabelValues(oldNode)
		}
	}

	baseline := p.prevOwners
	if baseline == nil {
		baseline = p.raft.Owners()
	}
	if trigger != "" && len(baseline) > 0 {
		moved := 0
		for target, oldOwner := range baseline {
			if newOwner, ok := newOwners[target]; !ok || newOwner != oldOwner {
				moved++
			}
		}
		if moved > 0 {
			p.Metrics.RingTargetsMoved.WithLabelValues(p.pendingTrigger).Add(float64(moved))
		}
	}
	p.prevMembers = members
	p.prevOwners = newOwners
	p.hadPrevLeader = true

	epoch := p.raft.Epoch()
	if epoch != p.lastEpoch {
		if p.lastEpoch != 0 {
			p.Metrics.RingRebalances.Inc()
		}
		p.lastEpoch = epoch
	}

	// Clear committed ownership of nodes that left the ring. Candidates come from
	// the FSM as well as p.pushed, so a new leader (empty p.pushed) still cleans
	// up. Bookkeeping is kept until the clear commits, so a failure is retried.
	stale := map[string]bool{}
	for id := range p.pushed {
		stale[id] = true
	}
	for _, id := range p.raft.OwnerNodes() {
		stale[id] = true
	}
	for id := range stale {
		if _, ok := desired[id]; ok {
			continue
		}
		if err := p.raft.CommitAssignment(id, epoch, nil); err != nil {
			slog.Error("clear assignment failed", "action", "assign", "status", "error", "node", id, "epoch", epoch, "error", err)
			continue
		}
		delete(p.pushed, id)
		p.mu.Lock()
		delete(p.handoffs, id)
		p.mu.Unlock()
	}
	// Handoff records exist for nodes that never acked too, so prune them
	// independently of p.pushed and the FSM owners.
	p.mu.Lock()
	for id := range p.handoffs {
		if _, ok := desired[id]; !ok {
			delete(p.handoffs, id)
		}
	}
	p.mu.Unlock()
	defer func() { p.Metrics.UnownedTargets.Set(float64(p.unowned(targets))) }()

	var shrinking, growing []string
	for node, want := range desired {
		prev, ok := p.pushed[node]
		if ok && sameSet(prev.targets, want) && time.Since(prev.at) < resyncInterval {
			continue
		}
		// A node whose new set is a subset of its old one only gives work up.
		if ok && isSubset(want, prev.targets) {
			shrinking = append(shrinking, node)
		} else {
			growing = append(growing, node)
		}
	}
	sort.Strings(shrinking)
	sort.Strings(growing)

	// Phase A: tell losers to drop first. Phase B: only then tell gainers to
	// pick up. If a loser can't be reached we hold back the gainers for this
	// tick: briefly scraping nothing is safe, scraping twice is not. An
	// unreachable loser that is really dead gets evicted from the ring within
	// DeadVoterTimeout, after which it no longer blocks anything.
	allDropped := true
	for _, node := range shrinking {
		if !p.pushTo(ctx, node, members[node], epoch, desired[node]) {
			allDropped = false
		}
	}
	if !allDropped {
		return
	}
	allPushed := true
	for _, node := range growing {
		if !p.pushTo(ctx, node, members[node], epoch, desired[node]) {
			allPushed = false
		}
	}
	if allPushed && p.pendingTrigger != "" {
		p.Metrics.RebalanceDuration.WithLabelValues(p.pendingTrigger).Observe(time.Since(p.pendingStart).Seconds())
		p.pendingTrigger = ""
		p.pendingStart = time.Time{}
	}
}

func sameMemberIDs(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for id := range a {
		if _, ok := b[id]; !ok {
			return false
		}
	}
	return true
}

func (p *Placer) pushTo(ctx context.Context, node, raftAddr string, epoch uint64, targets []string) bool {
	rec := HandoffRecord{Node: node, Epoch: epoch, Targets: len(targets), SentAt: time.Now()}
	err := p.push(ctx, raftAddr, handoffRequest{Epoch: epoch, Targets: targets})
	if err != nil {
		rec.Error = errorCategory(err)
		p.record(rec)
		slog.Error("handoff failed", "action", "handoff", "status", "error", "to", node, "epoch", epoch, "error", err)
		return false
	}
	rec.Acked = true
	p.record(rec)
	if prev, ok := p.pushed[node]; !ok || !sameSet(prev.targets, targets) {
		slog.Info("handoff acked", "action", "handoff", "status", "ok", "to", node, "targets", len(targets), "epoch", epoch)
	}
	p.pushed[node] = pushedState{targets: targets, at: time.Now()}
	// The owner confirmed receipt; make that fact durable. A failure here is
	// retried by the next resync, so it only costs a log line.
	if err := p.raft.CommitAssignment(node, epoch, targets); err != nil {
		slog.Error("commit assignment failed", "action", "assign", "status", "error", "node", node, "epoch", epoch, "error", err)
	}
	return true
}

// errorCategory is the coarse, address-free reason shown in /status; the full
// error goes to the log.
func errorCategory(err error) string {
	switch {
	case errors.Is(err, ErrStaleEpoch):
		return "stale epoch"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "handoff failed"
	}
}

// unowned counts targets no node has confirmed, by the placer's own pushes.
func (p *Placer) unowned(targets []string) int {
	owned := map[string]bool{}
	for _, st := range p.pushed {
		for _, t := range st.targets {
			owned[t] = true
		}
	}
	n := 0
	for _, t := range targets {
		if !owned[t] {
			n++
		}
	}
	return n
}

// syncRing makes the ring's members equal the Raft voters.
func (p *Placer) syncRing(members map[string]string) {
	for _, existing := range p.ring.Members() {
		if _, ok := members[existing]; !ok {
			p.ring.RemoveNode(existing)
		}
	}
	for id := range members {
		p.ring.AddNode(id)
	}
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	return isSubset(a, b)
}

// isSubset reports whether every element of a is in b.
func isSubset(a, b []string) bool {
	in := make(map[string]struct{}, len(b))
	for _, s := range b {
		in[s] = struct{}{}
	}
	for _, s := range a {
		if _, ok := in[s]; !ok {
			return false
		}
	}
	return true
}

// postHandoff sends one handoff to the node whose Raft address is raftAddr.
func postHandoff(ctx context.Context, client *http.Client, raftAddr string, req handoffRequest) error {
	apiAddr, err := PeerAPIAddr(raftAddr)
	if err != nil {
		return err
	}
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+apiAddr+handoffPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusConflict:
		return ErrStaleEpoch
	default:
		return fmt.Errorf("handoff via %s: %s", raftAddr, resp.Status)
	}
}
