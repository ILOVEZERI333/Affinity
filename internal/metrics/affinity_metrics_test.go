package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAffinityMetricsExposedWithBoundedLabelsAndBuckets(t *testing.T) {
	m := New("prod", "w-0")
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()

	// All 6 affinity metrics must appear on /metrics immediately.
	for _, want := range []string{
		"affinity_raft_leader_changes_total",
		"affinity_rebalance_duration_seconds",
		"affinity_ring_targets_assigned",
		"affinity_ring_targets_moved_total",
		"affinity_webhook_delivery_duration_seconds",
		"affinity_webhook_events_total",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing metric %q in:\n%s", want, body)
		}
	}

	// Explicit histogram buckets must match the benchmark plan.
	for _, hist := range []string{
		"affinity_rebalance_duration_seconds_bucket",
		"affinity_webhook_delivery_duration_seconds_bucket",
	} {
		for _, le := range []string{"0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10"} {
			needle := hist + `{`
			if !strings.Contains(body, needle) || !strings.Contains(body, `le="`+le+`"`) {
				t.Errorf("histogram %s missing bucket le=%q", hist, le)
			}
		}
	}

	// Guardrail: never use high-cardinality labels.
	for _, forbidden := range []string{`target_id=`, `webhook_url=`, `event_id=`} {
		if strings.Contains(body, forbidden) {
			t.Errorf("forbidden high-cardinality label %q found in:\n%s", forbidden, body)
		}
	}
}
