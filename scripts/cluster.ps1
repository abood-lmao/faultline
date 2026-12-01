# Start, stop, or query a local 3-node faultline cluster.
# Data, logs, and pid files live in .cluster/ under the repository root.
param(
    [Parameter(Position = 0)]
    [ValidateSet('start', 'stop', 'status')]
    [string]$Action = 'start'
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

$Bin = Join-Path $Root 'bin\faultline.exe'
$Dir = Join-Path $Root '.cluster'
$SpecFile = Join-Path $Dir 'spec'
$PidFile = Join-Path $Dir 'pids'
$BasePort = 17471

function Build-Binary {
    New-Item -ItemType Directory -Force -Path (Split-Path $Bin) | Out-Null
    Write-Host "building $Bin"
    & go build -trimpath -ldflags '-X main.version=0.1.0' -o $Bin ./cmd/faultline
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

function Test-PortFree([int]$Port) {
    $listener = New-Object System.Net.Sockets.TcpListener ([System.Net.IPAddress]::Loopback, $Port)
    try {
        $listener.Start()
        return $true
    } catch {
        return $false
    } finally {
        $listener.Stop()
    }
}

function Stop-Cluster {
    if (Test-Path $PidFile) {
        foreach ($line in Get-Content $PidFile) {
            $procId = 0
            if ([int]::TryParse($line.Trim(), [ref]$procId) -and $procId -gt 0) {
                Stop-Process -Id $procId -Force -ErrorAction SilentlyContinue
            }
        }
        Remove-Item $PidFile -ErrorAction SilentlyContinue
    }
    Get-CimInstance Win32_Process -Filter "Name = 'faultline.exe'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -like "*$Dir*" } |
        ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
}

switch ($Action) {
    'stop' {
        Stop-Cluster
        Write-Host "stopped"
        exit 0
    }
    'status' {
        if (-not (Test-Path $SpecFile)) {
            Write-Error "no cluster spec at $SpecFile (start one with scripts\cluster.ps1 start)"
        }
        $spec = (Get-Content $SpecFile -Raw).Trim()
        & $Bin status --cluster $spec
        exit $LASTEXITCODE
    }
    'start' {
        Build-Binary
        if (Test-Path $PidFile) {
            Write-Error "a cluster is already recorded in $PidFile. Stop it first: .\scripts\cluster.ps1 stop"
        }
        New-Item -ItemType Directory -Force -Path $Dir | Out-Null
        $parts = @()
        foreach ($id in 1, 2, 3) {
            $port = $BasePort + $id - 1
            if (-not (Test-PortFree $port)) {
                Write-Error "127.0.0.1:${port} is already in use"
            }
            $parts += "${id}=127.0.0.1:${port}"
        }
        $spec = $parts -join ','
        Set-Content -Path $SpecFile -Value $spec -NoNewline
        $pids = @()
        foreach ($id in 1, 2, 3) {
            $data = Join-Path $Dir "node$id"
            New-Item -ItemType Directory -Force -Path $data | Out-Null
            $p = Start-Process -FilePath $Bin -WorkingDirectory $Root -WindowStyle Hidden -PassThru `
                -RedirectStandardOutput (Join-Path $data 'stdout.log') `
                -RedirectStandardError (Join-Path $data 'stderr.log') `
                -ArgumentList @(
                    'serve', '--id', "$id", '--cluster', $spec, '--data', $data,
                    '--tick', '40ms', '--election-tick', '8', '--heartbeat-tick', '1',
                    '--snapshot-every', '64'
                )
            $pids += $p.Id
        }
        Set-Content -Path $PidFile -Value ($pids -join "`n")
        Write-Host "cluster: $spec"
        Write-Host "pids:    $($pids -join ', ')"

        $deadline = (Get-Date).AddSeconds(20)
        $ready = $false
        $status = ''
        while ((Get-Date) -lt $deadline) {
            $status = & $Bin status --cluster $spec 2>&1 | Out-String
            if ($LASTEXITCODE -eq 0 -and $status -match 'leader') {
                $ready = $true
                break
            }
            Start-Sleep -Milliseconds 200
        }
        if (-not $ready) {
            Write-Host $status
            Stop-Cluster
            Write-Error "cluster did not elect a leader within 20s. Logs are in $Dir\node*\stderr.log"
        }
        Write-Host $status
        exit 0
    }
}
