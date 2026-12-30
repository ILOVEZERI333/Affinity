# Run Affinity on a local kind cluster.
#   start.ps1 [demo]     fake series site, shows a delivery end to end (default)
#   start.ps1 test       three fake chapters to your Discord webhook
#   start.ps1 discord    your series (local\affinity.yaml) to your Discord webhook
#   start.ps1 graphs     open the Grafana dashboard
#   start.ps1 stop       delete the cluster
param([ValidateSet('demo', 'test', 'discord', 'graphs', 'stop')][string]$Mode = 'demo')

# Not 'Stop': Windows PowerShell turns a native tool's stderr into errors.
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path $PSScriptRoot -Parent)
$cluster = 'affinity'

function Step($msg) { Write-Host "`n==> $msg" }
function Die($msg) { Write-Host "error: $msg" -ForegroundColor Red; exit 1 }
function Assert-Ok { if ($LASTEXITCODE -ne 0) { Die 'the last command failed (see above)' } }
function Invoke-Kube { kubectl --context "kind-$cluster" @args; Assert-Ok }
function Wait-Until($seconds, [scriptblock]$test, $message) {
  $end = (Get-Date).AddSeconds($seconds)
  while (-not (& $test)) {
    if ((Get-Date) -gt $end) { Die $message }
    Start-Sleep 3
  }
}

foreach ($tool in 'docker', 'kind', 'kubectl') {
  if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) { Die "$tool is not installed" }
}
docker info *> $null
if ($LASTEXITCODE -ne 0) { Die 'Docker is not running' }

$pidFile = 'local/graphs.pid'
$url = 'http://localhost:3000/d/affinity'

# Ours only if it serves the Affinity dashboard, not just anything on port 3000.
function Test-Grafana {
  try { $null = Invoke-WebRequest -UseBasicParsing -TimeoutSec 3 http://localhost:3000/api/dashboards/uid/affinity; $true }
  catch { $false }
}

function Stop-Forward {
  if (-not (Test-Path $pidFile)) { return }
  # The number may belong to another program by now.
  Get-Process -Id (Get-Content $pidFile) -ErrorAction SilentlyContinue |
    Where-Object ProcessName -eq 'kubectl' | Stop-Process
  Remove-Item $pidFile
}

# Keeps a port-forward running after the script exits, then opens the browser.
# It never fails the script: the tracker does not depend on it.
function Open-Graphs {
  if (-not (Test-Grafana)) {
    Stop-Forward
    New-Item -ItemType Directory -Force local | Out-Null
    kubectl --context "kind-$cluster" -n monitoring rollout status deploy/grafana --timeout=180s
    if ($LASTEXITCODE -eq 0) {
      $forward = Start-Process kubectl -WindowStyle Hidden -PassThru -ArgumentList `
        "--context kind-$cluster -n monitoring port-forward svc/grafana 3000"
      Set-Content -Encoding ascii $pidFile $forward.Id
      $end = (Get-Date).AddSeconds(30)
      while (-not (Test-Grafana) -and (Get-Date) -lt $end) { Start-Sleep 1 }
    }
  }
  if (-not (Test-Grafana)) {
    Write-Host 'Could not open the graphs (is port 3000 in use?). Try: kubectl -n monitoring port-forward svc/grafana 3000'
    return
  }
  Write-Host "Graphs: $url"
  try { Start-Process $url } catch { Write-Host 'Open that address in your browser.' }
}

if ($Mode -eq 'graphs') { Open-Graphs; exit 0 }
if ($Mode -eq 'stop') { Stop-Forward; kind delete cluster --name $cluster; exit $LASTEXITCODE }

Step 'Building images (a few minutes the first time)'
docker build -q -f Dockerfile.operator -t distriscrape-operator:latest .; Assert-Ok
docker build -q -f Dockerfile.worker -t distriscrape-worker:latest .; Assert-Ok

Step 'Preparing the cluster'
if (@(kind get clusters) -notcontains $cluster) { kind create cluster --name $cluster; Assert-Ok }
# An existing cluster may be stopped, e.g. after a reboot.
docker start "$cluster-control-plane" > $null; Assert-Ok
Wait-Until 120 {
  kubectl --context "kind-$cluster" get nodes *> $null; $LASTEXITCODE -eq 0
} 'the cluster did not come up; start.ps1 stop deletes it so you can start over'
kind load docker-image distriscrape-operator:latest distriscrape-worker:latest --name $cluster; Assert-Ok
Invoke-Kube apply -k config/crd
Invoke-Kube wait --for=condition=Established crd/distributedscrapers.infra.tony --timeout=60s
Invoke-Kube apply -k config/rbac
Invoke-Kube apply -k config/manager
Invoke-Kube rollout restart deploy/affinity-operator  # pick up a rebuilt image
Invoke-Kube rollout status deploy/affinity-operator --timeout=180s
Invoke-Kube apply -k config/monitoring  # Prometheus and Grafana

# Delivery lines printed by the fake webhook receiver.
function Get-Hooks { @(Invoke-Kube logs deploy/fake-source --tail=-1 | Select-String '"embeds"') }

function Confirm-Secret {
if (-not (kubectl --context "kind-$cluster" get secret discord-webhook --ignore-not-found -o name)) {
  Step 'Discord webhook (Edit Channel > Integrations > Webhooks > Copy Webhook URL)'
  $secure = Read-Host 'Paste it here (hidden)' -AsSecureString
  $hook = [System.Net.NetworkCredential]::new('', $secure).Password
  if ($hook -notlike 'https://*/api/webhooks/*') { Die 'that is not a Discord webhook URL' }
  # Through stdin so the URL never shows up in the process list.
  "apiVersion: v1`nkind: Secret`nmetadata: {name: discord-webhook}`nstringData: {url: `"$hook`"}" |
    kubectl --context "kind-$cluster" apply -f -
  Assert-Ok
}
}

if ($Mode -in 'demo', 'test') {
  if ($Mode -eq 'test') { Confirm-Secret }
  Step 'Starting a fresh demo'
  Invoke-Kube delete distributedscraper demo --ignore-not-found
  Invoke-Kube delete deploy fake-source --ignore-not-found
  Invoke-Kube wait --for=delete pod -l app.kubernetes.io/instance=demo --timeout=120s
  Invoke-Kube wait --for=delete pod -l app=fake-source --timeout=120s
  Invoke-Kube delete pvc -l app.kubernetes.io/instance=demo  # forget the last run's chapters
  kubectl --context "kind-$cluster" create configmap fake-source --from-file=examples/fake-source.py --dry-run=client -o yaml |
    kubectl --context "kind-$cluster" apply -f -
  Assert-Ok
  if ($Mode -eq 'test') {
    (Get-Content -Raw examples/demo.yaml) -replace 'webhookDestination: .*', 'webhookSecretRef: {name: discord-webhook, key: url}' |
      kubectl --context "kind-$cluster" apply -f -
    Assert-Ok
  } else {
    Invoke-Kube apply -f examples/demo.yaml
  }
  Invoke-Kube rollout status deploy/fake-source --timeout=180s
  Wait-Until 60 {
    [bool](kubectl --context "kind-$cluster" get statefulset demo-workers --ignore-not-found -o name)
  } 'the operator did not create the workers'
  Invoke-Kube rollout status statefulset/demo-workers --timeout=180s

  Step 'Waiting for the first check, which only records existing chapters'
  Wait-Until 180 {
    $targets = Invoke-Kube logs -l app.kubernetes.io/instance=demo --tail=-1 --prefix=false |
      Select-String '"action":"baseline".*"target":"([^"]+)"' |
      ForEach-Object { $_.Matches[0].Groups[1].Value }
    @($targets | Sort-Object -Unique).Count -ge 3
  } 'no baseline; see: kubectl logs -l app.kubernetes.io/instance=demo'

  Step 'Releasing chapter 3'
  # Not Invoke-Kube: PowerShell drops the '--' when passing args to a function.
  kubectl --context "kind-$cluster" exec deploy/fake-source -- python -c "import urllib.request as u; u.urlopen('http://127.0.0.1:9100/publish', data=b'')"
  Assert-Ok
  if ($Mode -eq 'test') {
    Wait-Until 120 {
      @(Invoke-Kube logs -l app.kubernetes.io/instance=demo --tail=-1 | Select-String '"action":"announce"').Count -ge 3
    } 'nothing delivered; see: kubectl logs -l app.kubernetes.io/instance=demo'
    Step 'Sent: check your Discord channel for three test chapters'
    Invoke-Kube delete distributedscraper demo
    exit 0
  }
  Wait-Until 120 { (Get-Hooks).Count -ge 3 } 'nothing delivered; see: kubectl logs -l app.kubernetes.io/instance=demo'

  Step 'Delivered to the webhook'
  Get-Hooks | ForEach-Object { $_.Line }
  Write-Host "`nThe demo is still running. Look around with: kubectl get distributedscraper,pods"
  Open-Graphs
  Write-Host 'Clean up with: scripts\start.ps1 stop'
  exit 0
}

$file = 'local/affinity.yaml'
if (-not (Test-Path $file)) {
  Step 'Which series? Paste one series page link per line, then an empty line'
  $links = @()
  while ($link = Read-Host '>') { $links += "    - `"$link`"" }
  if (-not $links) { Die 'no series given' }
  New-Item -ItemType Directory -Force local | Out-Null
  @('apiVersion: infra.tony/v1', 'kind: DistributedScraper', 'metadata:', '  name: my-series', 'spec:', '  targetList:') +
    $links +
    @('  workerNodes: 3', '  syncInterval: "15m"', '  webhookSecretRef:', '    name: discord-webhook', '    key: url') |
    Set-Content -Encoding ascii $file
  Write-Host "Saved $file. Edit it and run this again to change your series."
}

Confirm-Secret
Step 'Starting your tracker'
Invoke-Kube apply -f $file
Invoke-Kube rollout restart deploy/affinity-operator
Invoke-Kube delete pod -l app.kubernetes.io/instance=my-series  # pick up a rebuilt image or new Secret
Write-Host "`nRunning. The first check is one syncInterval from now and posts nothing;"
Write-Host 'you get a message when a newer chapter appears, while this machine and Docker stay on.'
Write-Host 'Check on it: kubectl logs -l app.kubernetes.io/instance=my-series --tail=50 --prefix'
Write-Host 'New webhook: kubectl delete secret discord-webhook, then run this again.'
Write-Host 'Graphs: scripts\start.ps1 graphs'
