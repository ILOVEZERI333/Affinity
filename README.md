# Affinity
 a Kubernetes operator and distributed worker pool for tracking manga/manhwa drops and delivering chapter updates to Discord webhooks.

Developers declare *what* to track. Affinity provisions the infrastructure and runs a clustered backend that shards work, elects a leader, and stays available when nodes die.

---

## Architecture

Two pieces of software talk to each other:

### 1. Platform side — the Kubernetes Operator

Hides servers, networking, and scaling behind a Custom Resource. Built with Go and Kubebuilder, it extends the Kubernetes API with a `DistributedScraper` CRD.

A developer submits YAML like:

```yaml
apiVersion: infra.tony/v1
kind: DistributedScraper
metadata:
  name: manhwa-tracker
spec:
  targetList:
    - solo-leveling
    - omniscient-reader
    - tower-of-god
  workerNodes: 3
  syncInterval: "30s"
  webhookDestination: "discord-webhook-url"
```

**Operator responsibilities**

- Watch the API for `DistributedScraper` objects
- Reconcile desired state into Kubernetes primitives: Headless Service, StatefulSet (workers), and ConfigMaps (targets)
- Detect drift (e.g. `workerNodes: 3` → `5`) and scale the worker pool automatically

### 2. Infrastructure side — the Worker Pool

Workers are not dumb containers. They form a clustered backend with shared state and sharded scrape work.

**Worker responsibilities**

| Concern | Behavior |
| --- | --- |
| **Leader election** | Nodes use Raft (HashiCorp `raft`) to elect a leader |
| **Consistent hashing** | The leader places `targetList` on a hash ring and assigns URLs to nodes so no two scrape the same target at once |
| **Fault tolerance** | On node loss, the leader updates the ring and reassigns that node's URLs to survivors |
| **Delivery** | On a new chapter, the worker posts to `webhookDestination` |

---

## Repository layout

```
.
├── api/v1/                          # CRD types (DistributedScraper)
├── cmd/
│   ├── operator/                    # Operator entrypoint
│   └── worker/                      # Worker node entrypoint
├── config/                          # Kustomize manifests (CRD, manager, RBAC)
├── internal/
│   ├── controller/                  # Reconciliation loop
│   ├── worker/                      # Raft, consistent hash ring, peer server
│   └── scraper/                     # Manga tracking / scrape engine
├── Dockerfile.operator
├── Dockerfile.worker
├── Makefile
└── go.mod
```

---

## Quick start

With Docker running and [`kind`](https://kind.sigs.k8s.io/) and `kubectl` installed, one command builds everything on a local cluster and shows a chapter being delivered. No Discord account needed.

```bash
./scripts/start.sh          # macOS, Linux, Git Bash
```

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start.ps1   # Windows
```

Add `test` to send three fake chapters to your own channel, or `discord` to post real updates to your own server: in Discord, open a channel's **Edit Channel > Integrations > Webhooks**, copy the URL, and paste it when asked. The series come from `local/affinity.yaml`, which the script creates on first run. Add `stop` to delete the cluster and everything in it.

### Monitoring

The start script also installs Prometheus and Grafana (`config/monitoring/`). The demo opens the dashboard when it finishes, and `start.sh graphs` (or `start.ps1 graphs`) opens it any time. It runs a port-forward in the background until `stop`.

With your own cluster, run `kubectl apply -k config/monitoring`, then:

```bash
kubectl -n monitoring port-forward svc/grafana 3000       # dashboard: http://localhost:3000
kubectl -n monitoring port-forward svc/prometheus 9090    # alerts: http://localhost:9090/alerts
```

The dashboard shows leadership, targets per worker, rebalances and webhook delivery. To watch targets move, scale the workers:

```bash
kubectl patch distributedscraper my-series --type merge -p '{"spec":{"workerNodes":5}}'   # or demo
```

Alerts cover unreachable or missing workers, a leader count other than one, unowned targets and repeated webhook failures. They show in Prometheus but are not sent anywhere. Metric history is lost when the Prometheus pod restarts. Grafana is read-only without a login, so do not expose its Service outside the cluster.

![Grafana dashboard while scaling from 3 to 5 workers](docs/images/grafana.png)

### Build and test

```bash
make build          # bin/operator, bin/worker
make test
make docker-build   # operator + worker images
```

### Prerequisites

| Goal | Install |
| --- | --- |
| Build, test, run workers without Kubernetes | Go 1.26 or newer (`go.mod` says `go 1.26.0`), `make` |
| Dashboard | Node.js 18.18 or newer (Next 15 minimum; only Node 26 was tested) and npm |
| Operator on a local cluster | Docker, `kubectl`, [`kind`](https://kind.sigs.k8s.io/) |

Python 3 is only needed for `examples/fake-source.py`, the fake chapter source and webhook receiver used below. There is no CI config and no linter config in the repo, so `go vet ./...` and `gofmt -l .` are the lint checks.

### Run it locally on kind

Requires `docker`, `kubectl` and `kind`.

```bash
make docker-build

kind create cluster --name affinity
kind load docker-image distriscrape-operator:latest distriscrape-worker:latest --name affinity

# CRD, RBAC, then the operator Deployment (all in the default namespace)
kubectl apply -k config/crd
kubectl apply -k config/rbac
kubectl apply -k config/manager
kubectl rollout status deploy/affinity-operator

# Declare what to track; the operator creates the worker StatefulSet, Service and ConfigMap
kubectl apply -f examples/manhwa-tracker.yaml
kubectl get distributedscraper,sts,pods

# Scale
kubectl patch distributedscraper manhwa-tracker --type merge -p '{"spec":{"workerNodes":5}}'

kind delete cluster --name affinity   # clean up
```

### Track series by link

An entry in `targetList` can be a link to a series page, which workers fetch directly. A page is readable if it embeds Comix's page data or a schema.org `BookSeries` block (Rinko Comics does). Comix pages only name the newest chapter, so several releases between two polls arrive as one notification. If a site moves domains, update the link; the series is then baselined again.

Keep the Discord webhook URL in a Secret instead of the resource:

```bash
read -rs HOOK   # paste the webhook URL, then Enter
kubectl create secret generic discord-webhook --from-literal=url="$HOOK"
```

```yaml
spec:
  targetList:
    - https://rinkocomics.com/comic/job-change-log/
  workerNodes: 3
  syncInterval: "15m"
  webhookSecretRef:
    name: discord-webhook
    key: url
```

Workers read the Secret at startup, so after changing it run `kubectl delete pod -l app.kubernetes.io/instance=<name>` (`kubectl rollout restart` does not work: the operator reverts it). The first poll happens one `syncInterval` after start and only records existing chapters.

The example's `webhookDestination` is a placeholder and its targets are IDs rather than links, so without `SOURCE_URL` its workers will log `poll failed`. The operator-managed worker template has no supported way to set `SOURCE_URL`, and hand-editing the StatefulSet is overwritten on the next reconcile; use series links on Kubernetes. The CRD and RBAC manifests in `config/` are generated with controller-gen from the markers in `api/` and `internal/controller/`.

### Run workers without Kubernetes

Workers are plain processes configured by env vars (`NODE_ID`, `BIND_ADDR`, `API_BIND_ADDR`, `HEALTH_ADDR`, `METRICS_ADDR`, `PEER_ADDRS`, `DATA_DIR`, `TARGETS_FILE`, `SOURCE_URL`, `WEBHOOK_URL`, `BOOTSTRAP`). Start one with `BOOTSTRAP=true` and point the rest at it via `PEER_ADDRS`. When workers run on different hosts, set `ADVERTISE_ADDR` on each to an address the other hosts can reach. Every worker needs a unique, stable `NODE_ID` (or `POD_NAME`), including workers sharing a host. Workers sharing a host also need unique `BIND_ADDR`, `API_BIND_ADDR`, `HEALTH_ADDR`, `METRICS_ADDR` and `DATA_DIR` values to avoid listener conflicts and shared state. Peers derive a worker's API address from its advertised Raft address, so each `API_BIND_ADDR` port must be exactly one greater than that worker's Raft port.

`SOURCE_URL` must return a JSON array of chapter objects, with `{target}` substituted per series. `number` may be a JSON number or a string; entries whose number is not numeric are skipped. `title` and `url` must be strings, and any other type fails the whole response.

```json
[{"number": 12.5, "title": "Chapter 12.5", "url": "https://example.com/solo-leveling/12.5"},
 {"number": "13", "title": "Chapter 13", "url": "https://example.com/solo-leveling/13"}]
```

### Try the cluster and dashboard on one machine

Start three workers on one host. `w-0` bootstraps and the others join it. Ports follow the rule above (API port is Raft port plus one).

```bash
python3 examples/fake-source.py &     # chapter source and webhook receiver on :9100
printf 'solo-leveling\nomniscient-reader\ntower-of-god\n' > /tmp/targets.yaml
rm -rf /tmp/affinity-w0 /tmp/affinity-w1 /tmp/affinity-w2    # start from a clean cluster
make build
for i in 0 1 2; do
  NODE_ID=w-$i BOOTSTRAP=$([ $i = 0 ] && echo true || echo false) \
  BIND_ADDR=127.0.0.1:$((7946+i*10)) API_BIND_ADDR=127.0.0.1:$((7947+i*10)) \
  HEALTH_ADDR=127.0.0.1:$((8080+i)) METRICS_ADDR=127.0.0.1:$((9200+i)) PEER_ADDRS=localhost:7946 \
  DATA_DIR=/tmp/affinity-w$i TARGETS_FILE=/tmp/targets.yaml SYNC_INTERVAL=3s \
  SOURCE_URL='http://127.0.0.1:9100/{target}' WEBHOOK_URL=http://127.0.0.1:9100/hook \
  LOG_FORMAT=text ./bin/worker &
  sleep 2
done
curl localhost:7947/status    # leader, voters, target owners
curl -X POST localhost:9100/publish    # release chapter 3; each target's owner posts it to /hook
```

A target's first poll is a baseline: existing chapters are recorded and nothing is posted. A webhook fires only when a later poll returns a higher chapter number. Kill a worker and its targets move to the survivors within a few handoff rounds.

The dashboard reads those `/status` endpoints:

```bash
cd dashboard
npm ci
npm test && npm run build
WORKER_STATUS_URLS=http://localhost:7947/status,http://localhost:7957/status PORT=3100 npm start
```
