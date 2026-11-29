# One-click maintainer smoke verification for omnisync-ops-xiaonuo
$ErrorActionPreference = "Stop"
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    python -m compileall -q src tools leaderboard tests
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    python -m unittest tests/test_review_audit.py -v
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    python tests/verify_baselines.py
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    python tools/isolation_audit.py --strict
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    Write-Host "ALL CHECKS PASSED!" -ForegroundColor Green
} finally {
    Pop-Location
}
