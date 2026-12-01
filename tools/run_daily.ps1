$ErrorActionPreference = 'Stop'
$etlRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $etlRoot
$etlPython = Join-Path $etlRoot '.venv\Scripts\python.exe'
$warehouseMode = & $etlPython -B -c "from pipelines.run import configuration; from pipelines.load.target import selected_target; print(selected_target(local=configuration().etl.mock_mode))"
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
if ($warehouseMode.Trim() -eq 'local') {
    & $etlPython -B tools/local_warehouse.py
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
& $etlPython -B -m pipelines.run
exit $LASTEXITCODE
