$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

git config core.hooksPath .githooks
if ($LASTEXITCODE -ne 0) {
    throw "git config failed with exit code $LASTEXITCODE"
}

if (-not (Test-Path ".venv\Scripts\python.exe")) {
    python -m venv .venv
    if ($LASTEXITCODE -ne 0) {
        throw "python -m venv failed with exit code $LASTEXITCODE"
    }
}

& ".venv\Scripts\python.exe" -m pip install -e .
if ($LASTEXITCODE -ne 0) {
    throw "pip install failed with exit code $LASTEXITCODE"
}

Write-Host "Development setup complete. Hooks: .githooks; package installed in .venv."
