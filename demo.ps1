$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
function Invoke-DemoCommand {
    param([string]$exe)

    & $exe @args

    if ($LASTEXITCODE -ne 0) {
        throw "$exe failed"
    }
}
$env:PGHOST="127.0.0.1"
$env:PGUSER="postgres"
$env:PGPASSWORD="local-demo"
$env:PGPORT="55432"
$env:PGDATABASE="parcel"
$env:DBT_SEND_ANONYMOUS_USAGE_STATS="false"
Invoke-DemoCommand docker compose up -d --wait db
if (!(Test-Path .venv)) { Invoke-DemoCommand python -m venv .venv }
$python=".\.venv\Scripts\python.exe"
Invoke-DemoCommand $python -m pip install -r requirements.txt
Invoke-DemoCommand $python -m pytest -q
Invoke-DemoCommand $python pipeline.py generate
Invoke-DemoCommand $python pipeline.py load
Invoke-DemoCommand $python pipeline.py load
Invoke-DemoCommand .\.venv\Scripts\dbt.exe build --profiles-dir .
Invoke-DemoCommand $python report.py
Start-Process .\report.html
