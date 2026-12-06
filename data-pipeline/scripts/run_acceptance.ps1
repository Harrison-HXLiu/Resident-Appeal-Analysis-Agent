[CmdletBinding()]
param(
    [string]$ProjectRoot = (Split-Path -Parent $PSScriptRoot)
)

$ErrorActionPreference = 'Stop'
$Python = $env:RADS_PYTHON
if (-not $Python) { $Python = 'python' }
$env:PYTHONNOUSERSITE = '1'
$env:PYTHONPATH = Join-Path $ProjectRoot 'src'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD = '1'
$env:CUDA_VISIBLE_DEVICES = ''
$env:OMP_NUM_THREADS = '2'
$env:MKL_NUM_THREADS = '2'
$Evidence = Join-Path $ProjectRoot '_phase1_evidence\tests'
$JUnit = Join-Path $Evidence 'pytest_results.xml'
New-Item -ItemType Directory -Force -Path $Evidence | Out-Null

Push-Location $ProjectRoot
try {
    & $Python -X utf8 -m pytest (Join-Path $ProjectRoot 'tests') -q -p no:cacheprovider "--junitxml=$JUnit" 2>&1 | Tee-Object -FilePath (Join-Path $Evidence 'pytest_output.txt')
    if ($LASTEXITCODE -ne 0) { throw "pytest failed with exit code $LASTEXITCODE" }

    & $Python -X utf8 -m compileall -q (Join-Path $ProjectRoot 'src') (Join-Path $ProjectRoot 'scripts') 2>&1 | Tee-Object -FilePath (Join-Path $Evidence 'compileall_output.txt')
    if ($LASTEXITCODE -ne 0) { throw "compileall failed with exit code $LASTEXITCODE" }

    & $Python -X utf8 (Join-Path $ProjectRoot 'scripts\pipeline_cli.py') validate 2>&1 | Tee-Object -FilePath (Join-Path $Evidence 'pipeline_validation_output.txt')
    if ($LASTEXITCODE -ne 0) { throw "pipeline validation failed with exit code $LASTEXITCODE" }

    & $Python -X utf8 (Join-Path $ProjectRoot 'scripts\validate_phase1.py') --root $ProjectRoot 2>&1 | Tee-Object -FilePath (Join-Path $Evidence 'phase1_acceptance_output.txt')
    if ($LASTEXITCODE -ne 0) { throw "Phase1 acceptance failed with exit code $LASTEXITCODE" }
}
finally {
    Pop-Location
}
