param(
    [Parameter(Mandatory = $true)]
    [ValidateSet(
        "project-aof-yes",
        "persistent-aof-yes",
        "persistent-aof-no",
        "consume-aof-yes",
        "recovery-aof-yes",
        "pipeline-aof-yes"
    )]
    [string]$Phase
)

# One lock hold, one matrix. Project-client enqueue stays at 1200 messages
# and concurrency 1,2. 2000 messages on that client hit WinError 10048.
$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$py = Join-Path $repo ".venv\Scripts\python.exe"
$lock = Join-Path $repo "bench\results\.bench-lock"
$acquired = $false
$deadline = (Get-Date).AddMinutes(90)
try {
    while ($true) {
        try {
            New-Item -ItemType Directory -Path $lock -ErrorAction Stop | Out-Null
            $acquired = $true
            Write-Output "LOCK_ACQUIRED $Phase $(Get-Date -Format o)"
            break
        } catch {
            if ((Get-Date) -gt $deadline) { throw "lock timeout $Phase" }
            Write-Output "lock busy $Phase $(Get-Date -Format o)"
            Start-Sleep -Seconds 30
        }
    }
    $appendonly = "yes"
    if ($Phase -eq "persistent-aof-no") { $appendonly = "no" }
    docker rm -f newsagent-bench-redis 2>&1 | Out-Null
    docker run -d --name newsagent-bench-redis -p 6390:6379 redis:7-alpine redis-server --appendonly $appendonly | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "docker run failed" }
    $ready = $false
    foreach ($i in 1..30) {
        docker exec newsagent-bench-redis redis-cli PING | Out-Null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) { throw "redis not ready" }
    Set-Location $repo
    $env:PYTHONIOENCODING = "utf-8"
    $env:PYTHONUNBUFFERED = "1"
    $env:BENCH_EXTRA_ATTEMPTS = "1"
    if ($Phase -eq "project-aof-yes") {
        & $py -u -m bench.run enqueue --client project --tag project-aof-yes --appendonly yes --messages 1200 --runs 3 --concurrency 1,2
    } elseif ($Phase -eq "persistent-aof-yes") {
        & $py -u -m bench.run enqueue --client persistent --tag persistent-aof-yes --appendonly yes --messages 20000 --runs 3 --concurrency 1,8,32
    } elseif ($Phase -eq "persistent-aof-no") {
        & $py -u -m bench.run enqueue --client persistent --tag persistent-aof-no --appendonly no --messages 20000 --runs 3 --concurrency 1,8,32
    } elseif ($Phase -eq "consume-aof-yes") {
        & $py -u -m bench.run consume --tag consume-persist-aof-yes --appendonly yes --messages 10000 --runs 3 --consumers 1,2,4,8
    } elseif ($Phase -eq "recovery-aof-yes") {
        & $py -u -m bench.run recovery --tag recovery-persist-aof-yes --appendonly yes
    } elseif ($Phase -eq "pipeline-aof-yes") {
        & $py -u -m bench.run pipeline --tag pipeline-aof-yes --appendonly yes --jobs 20
    }
    if ($LASTEXITCODE -ne 0) { throw "$Phase failed $LASTEXITCODE" }
    Write-Output "PHASE_DONE $Phase $(Get-Date -Format o)"
} finally {
    if ($acquired) {
        Remove-Item -Path $lock -Force -ErrorAction SilentlyContinue
        Write-Output "LOCK_RELEASED $Phase $(Get-Date -Format o)"
    }
}
