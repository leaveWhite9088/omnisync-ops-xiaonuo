# One-click maintainer smoke verification for omnisync-ops-xiaonuo
$ErrorActionPreference = "Stop"
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    python -m compileall -q src tools leaderboard tests
    python tests/verify_baselines.py
    python tools/isolation_audit.py --strict
    Write-Host "ALL CHECKS PASSED!" -ForegroundColor Green
} finally {
    Pop-Location
}
