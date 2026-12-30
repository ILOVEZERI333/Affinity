#!/usr/bin/env bash
# Run Affinity on a local kind cluster.
#   start.sh [demo]     fake series site, shows a delivery end to end (default)
#   start.sh test       three fake chapters to your Discord webhook
#   start.sh discord    your series (local/affinity.yaml) to your Discord webhook
#   start.sh graphs     open the Grafana dashboard
#   start.sh stop       delete the cluster
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=affinity
mode=${1:-demo}
case $mode in demo | test | discord | graphs | stop) ;; *) echo "usage: $0 [demo|test|discord|graphs|stop]" >&2; exit 2 ;; esac

k() { kubectl --context "kind-$CLUSTER" "$@"; }
step() { printf '\n==> %s\n' "$*"; }
die() { echo "error: $*" >&2; exit 1; }

# retry <seconds> <command...> until it succeeds
retry() {
  local end=$((SECONDS + $1)); shift
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < end)) || return 1
    sleep 3
  done
}

for tool in docker kind kubectl; do
  command -v "$tool" >/dev/null || die "$tool is not installed"
done
docker info >/dev/null 2>&1 || die "Docker is not running"

pidfile=local/graphs.pid
url=http://localhost:3000/d/affinity

# Ours only if it serves the Affinity dashboard, not just anything on port 3000.
grafana_up() { curl -fsS -m 3 http://localhost:3000/api/dashboards/uid/affinity >/dev/null 2>&1; }

stop_forward() {
  [[ -f $pidfile ]] || return 0
  local pid
  pid=$(<"$pidfile")
  # The number may belong to another program by now.
  if ps -p "$pid" 2>/dev/null | grep -q kubectl; then kill "$pid"; fi
  rm -f "$pidfile"
}

# Keeps a port-forward running after the script exits, then opens the browser.
# It never fails the script: the tracker does not depend on it.
graphs() {
  if ! grafana_up; then
    stop_forward
    mkdir -p local
    if k -n monitoring rollout status deploy/grafana --timeout=180s; then
      nohup kubectl --context "kind-$CLUSTER" -n monitoring port-forward svc/grafana 3000 >/dev/null 2>&1 &
      echo $! >"$pidfile"
      retry 30 grafana_up || true
    fi
  fi
  if ! grafana_up; then
    echo "Could not open the graphs (is port 3000 in use?). Try: kubectl -n monitoring port-forward svc/grafana 3000"
    return 0
  fi
  echo "Graphs: $url"
  case $(uname -s) in
    Darwin) open "$url" ;;
    MINGW* | MSYS*) cmd.exe //c start "" "$url" ;;
    *) xdg-open "$url" ;;
  esac >/dev/null 2>&1 || true
}

if [[ $mode == graphs ]]; then
  graphs
  exit
fi

if [[ $mode == stop ]]; then
  stop_forward
  kind delete cluster --name "$CLUSTER"
  exit
fi

step "Building images (a few minutes the first time)"
docker build -q -f Dockerfile.operator -t distriscrape-operator:latest .
docker build -q -f Dockerfile.worker -t distriscrape-worker:latest .

step "Preparing the cluster"
kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER"
# An existing cluster may be stopped, e.g. after a reboot.
docker start "$CLUSTER-control-plane" >/dev/null
retry 120 k get nodes || die "the cluster did not come up; '$0 stop' deletes it so you can start over"
kind load docker-image distriscrape-operator:latest distriscrape-worker:latest --name "$CLUSTER"
k apply -k config/crd
k wait --for=condition=Established crd/distributedscrapers.infra.tony --timeout=60s
k apply -k config/rbac
k apply -k config/manager
k rollout restart deploy/affinity-operator # pick up a rebuilt image
k rollout status deploy/affinity-operator --timeout=180s
k apply -k config/monitoring # Prometheus and Grafana


# hooks: delivery lines printed by the fake webhook receiver
hooks() { k logs deploy/fake-source --tail=-1 | grep '"embeds"' || true; }
baselined() {
  [[ $(k logs -l app.kubernetes.io/instance=demo --tail=-1 --prefix=false |
    grep '"action":"baseline"' | grep -o '"target":"[^"]*"' | sort -u | wc -l) -ge 3 ]]
}
delivered() { [[ $(hooks | wc -l) -ge 3 ]]; }

ensure_secret() {
if ! k get secret discord-webhook >/dev/null 2>&1; then
  step "Discord webhook (Edit Channel > Integrations > Webhooks > Copy Webhook URL)"
  read -r -s -p "Paste it here (hidden): " hook
  echo
  [[ $hook == https://*/api/webhooks/* ]] || die "that is not a Discord webhook URL"
  # Through stdin so the URL never shows up in the process list.
  printf 'apiVersion: v1\nkind: Secret\nmetadata: {name: discord-webhook}\nstringData: {url: "%s"}\n' "$hook" | k apply -f -
fi
}

if [[ $mode == demo || $mode == test ]]; then
  [[ $mode == test ]] && ensure_secret
  step "Starting a fresh demo"
  k delete distributedscraper demo --ignore-not-found
  k delete deploy fake-source --ignore-not-found
  k wait --for=delete pod -l app.kubernetes.io/instance=demo --timeout=120s
  k wait --for=delete pod -l app=fake-source --timeout=120s
  k delete pvc -l app.kubernetes.io/instance=demo # forget the last run's chapters
  k create configmap fake-source --from-file=examples/fake-source.py --dry-run=client -o yaml | k apply -f -
  if [[ $mode == test ]]; then
    sed 's|webhookDestination: .*|webhookSecretRef: {name: discord-webhook, key: url}|' examples/demo.yaml | k apply -f -
  else
    k apply -f examples/demo.yaml
  fi
  k rollout status deploy/fake-source --timeout=180s
  retry 60 k get statefulset demo-workers || die "the operator did not create the workers"
  k rollout status statefulset/demo-workers --timeout=180s

  step "Waiting for the first check, which only records existing chapters"
  retry 180 baselined || die "no baseline; see: kubectl logs -l app.kubernetes.io/instance=demo"

  step "Releasing chapter 3"
  k exec deploy/fake-source -- python -c 'import urllib.request as u; u.urlopen("http://127.0.0.1:9100/publish", data=b"")'
  if [[ $mode == test ]]; then
    announced() { [[ $(k logs -l app.kubernetes.io/instance=demo --tail=-1 | grep -c '"action":"announce"') -ge 3 ]]; }
    retry 120 announced || die "nothing delivered; see: kubectl logs -l app.kubernetes.io/instance=demo"
    step "Sent: check your Discord channel for three test chapters"
    k delete distributedscraper demo
    exit
  fi
  retry 120 delivered || die "nothing delivered; see: kubectl logs -l app.kubernetes.io/instance=demo"

  step "Delivered to the webhook"
  hooks
  echo
  echo "The demo is still running. Look around with: kubectl get distributedscraper,pods"
  graphs
  echo "Clean up with: $0 stop"
  exit
fi

file=local/affinity.yaml
if [[ ! -f $file ]]; then
  step "Which series? Paste one series page link per line, then an empty line"
  links=()
  while read -r -p "> " link && [[ -n $link ]]; do links+=("$link"); done
  ((${#links[@]})) || die "no series given"
  mkdir -p local
  {
    printf 'apiVersion: infra.tony/v1\nkind: DistributedScraper\nmetadata:\n  name: my-series\nspec:\n  targetList:\n'
    printf '    - "%s"\n' "${links[@]}"
    printf '  workerNodes: 3\n  syncInterval: "15m"\n  webhookSecretRef:\n    name: discord-webhook\n    key: url\n'
  } >"$file"
  echo "Saved $file. Edit it and run this again to change your series."
fi

ensure_secret
step "Starting your tracker"
k apply -f "$file"
k rollout restart deploy/affinity-operator
k delete pod -l app.kubernetes.io/instance=my-series # pick up a rebuilt image or new Secret
echo
echo "Running. The first check is one syncInterval from now and posts nothing;"
echo "you get a message when a newer chapter appears, while this machine and Docker stay on."
echo "Check on it: kubectl logs -l app.kubernetes.io/instance=my-series --tail=50 --prefix"
echo "New webhook: kubectl delete secret discord-webhook, then run this again."
echo "Graphs: $0 graphs"
