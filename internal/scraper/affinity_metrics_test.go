package scraper

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/affinity/distriscrape/internal/metrics"
	dto "github.com/prometheus/client_model/go"
)

func counterValue(t *testing.T, m *metrics.M, name string, labels map[string]string) float64 {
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
			if matchLabels(metric.GetLabel(), labels) {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func histogramCount(t *testing.T, m *metrics.M, name string, labels map[string]string) uint64 {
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
			if matchLabels(metric.GetLabel(), labels) {
				return metric.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

func matchLabels(pairs []*dto.LabelPair, want map[string]string) bool {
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

func TestWebhookAffinityMetricsStatusClassesAndOutcomes(t *testing.T) {
	cases := []struct {
		name        string
		code        int
		delay       time.Duration
		clientTO    time.Duration
		wantClass   string
		wantOutcome string
	}{
		{"delivered_2xx", http.StatusNoContent, 0, 2 * time.Second, "2xx", "delivered"},
		{"client_error_4xx", http.StatusBadRequest, 0, 2 * time.Second, "4xx", "retried"},
		{"server_error_5xx", http.StatusInternalServerError, 0, 2 * time.Second, "5xx", "retried"},
		{"timeout", http.StatusOK, 150 * time.Millisecond, 30 * time.Millisecond, "timeout", "retried"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.delay > 0 {
					time.Sleep(tc.delay)
				}
				w.WriteHeader(tc.code)
			}))
			defer wh.Close()

			src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/init") {
					_, _ = w.Write([]byte(`[{"number":"1"}]`))
					return
				}
				_, _ = w.Write([]byte(`[{"number":"1"},{"number":"2"}]`))
			}))
			defer src.Close()

			e := NewEngine(wh.URL)
			m := metrics.New("test", "w-0")
			e.Metrics = m
			e.HTTPClient = &http.Client{Timeout: tc.clientTO}
			e.SourceURL = src.URL + "/series/" + TargetPlaceholder
			e.SetTargets([]string{"solo"})

			// Baseline at chapter 1.
			_ = e.Outbox.Baseline(context.Background(), "solo", 1)

			e.pollAll(context.Background())

			if got := histogramCount(t, m, "affinity_webhook_delivery_duration_seconds", map[string]string{"status_class": tc.wantClass}); got != 1 {
				t.Errorf("duration histogram count for status_class=%s = %d, want 1", tc.wantClass, got)
			}
			if got := counterValue(t, m, "affinity_webhook_events_total", map[string]string{"outcome": tc.wantOutcome}); got != 1 {
				t.Errorf("events counter for outcome=%s = %v, want 1", tc.wantOutcome, got)
			}
		})
	}
}

func TestWebhookDedupedOutcomeWhenAlreadyDelivered(t *testing.T) {
	e, f := newFixture(t)
	m := metrics.New("test", "w-0")
	e.Metrics = m
	ctx := context.Background()
	local := NewLocalOutbox()
	e.Outbox = laggingOutbox{Outbox: local, stale: 2}

	f.set(`[{"number":"1"},{"number":"2"},{"number":"3"}]`, 204)
	_ = local.Baseline(ctx, "solo", 2)
	if err := local.Ack(ctx, Chapter{Target: "solo", Number: "3"}); err != nil {
		t.Fatal(err)
	}

	e.pollAll(ctx)
	if f.hookCount() != 0 {
		t.Fatalf("expected 0 webhook calls, got %d", f.hookCount())
	}
	if got := counterValue(t, m, "affinity_webhook_events_total", map[string]string{"outcome": "deduped"}); got != 1 {
		t.Errorf("deduped outcome = %v, want 1", got)
	}
}
