$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$out = Join-Path $Root 'bin\faultline.exe'
& go build -trimpath -ldflags '-X main.version=0.1.0' -o $out ./cmd/faultline
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host "built $out"
