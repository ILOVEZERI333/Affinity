package worker

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/affinity/distriscrape/internal/metrics"
)

// Every metric that a Grafana panel or Prometheus alert queries must be exposed
// by a worker; otherwise the panel stays empty and the alert never fires.
func TestMonitoringQueriesReferenceExposedMetrics(t *testing.T) {
	node := startNode(t, "w-0", freePorts(t, 1)[0], t.TempDir(), true)
	t.Cleanup(node.stop)

	m := metrics.New("c", "w-0")
	// A second Server, never serving, so installing metrics does not race.
	NewServer("", node.raft, NewHashRing(8)).SetMetrics(m)
	// Vec series only appear once a child exists.
	m.PollDuration.WithLabelValues("t")
	m.ReleaseToWebhook.WithLabelValues("t")
	m.WebhookFailures.WithLabelValues("t")

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	exposed := map[string]bool{}
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if f := strings.Fields(line); len(f) == 4 && f[1] == "TYPE" {
			exposed[f[2]] = true
		}
	}

	name := regexp.MustCompile(`\b(distriscrape|affinity)_[a-z0-9_]+`)
	for _, file := range []string{"affinity.json", "alerts.yml"} {
		raw, err := os.ReadFile("../../config/monitoring/" + file)
		if err != nil {
			t.Fatal(err)
		}
		var doc any
		if file == "alerts.yml" {
			err = yaml.Unmarshal(raw, &doc)
		} else {
			err = json.Unmarshal(raw, &doc)
		}
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		found := 0
		for _, q := range queryStrings(doc) {
			for _, n := range name.FindAllString(q, -1) {
				found++
				if !exposed[strings.TrimSuffix(n, "_bucket")] {
					t.Errorf("%s: metric %q is not exposed by the worker", file, n)
				}
			}
		}
		if found == 0 {
			t.Errorf("%s: no worker metrics found in any query", file)
		}
	}
}

// queryStrings collects every "expr" and "query" value in a decoded document.
func queryStrings(v any) []string {
	var out []string
	switch v := v.(type) {
	case map[string]any:
		for k, child := range v {
			if s, ok := child.(string); ok && (k == "expr" || k == "query") {
				out = append(out, s)
			} else {
				out = append(out, queryStrings(child)...)
			}
		}
	case []any:
		for _, child := range v {
			out = append(out, queryStrings(child)...)
		}
	}
	return out
}
