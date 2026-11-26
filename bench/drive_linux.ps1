# Path C: project client (new TCP per command) on the Linux loopback of the
# Redis container. The Python container shares that network namespace
# (--network container:newsagent-bench-redis-linux) and dials 127.0.0.1:6379.
# Nothing is published to Windows. No Redis volume.
# A bridge-network run (separate netns, tcp_tw_reuse=2 loopback-only) hits
# EADDRNOTAVAIL near 4032 messages and is not this script.
# Windows host CPU is sampled by bench.host_sample because the container's
# /proc/stat is the Docker Desktop VM.
$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$py = Join-Path $repo ".venv\Scripts\python.exe"
$lock = Join-Path $repo "bench\results\.bench-lock"
$sample = Join-Path $repo "bench\results\raw\linux-loopback-windows-host.jsonl"
$envFile = Join-Path $repo "bench\results\linux-loopback-env.txt"
$acquired = $false
$sampler = $null
$deadline = (Get-Date).AddMinutes(90)
try {
    while ($true) {
        try {
            New-Item -ItemType Directory -Path $lock -ErrorAction Stop | Out-Null
            $acquired = $true
            Write-Output "LOCK_ACQUIRED $(Get-Date -Format o)"
            break
        } catch {
            if ((Get-Date) -gt $deadline) { throw "lock timeout" }
            Write-Output "lock busy $(Get-Date -Format o)"
            Start-Sleep -Seconds 30
        }
    }
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    docker rm -f newsagent-bench-py newsagent-bench-redis-linux newsagent-bench-redis 2>&1 | Out-Null
    docker network rm newsagent-bench-net 2>&1 | Out-Null
    $ErrorActionPreference = $previousPreference
    docker network create newsagent-bench-net | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "network create failed" }
    docker run -d --name newsagent-bench-redis-linux --network newsagent-bench-net redis:7-alpine redis-server --appendonly yes | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "redis run failed" }
    $ready = $false
    foreach ($i in 1..30) {
        docker exec newsagent-bench-redis-linux redis-cli PING | Out-Null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) { throw "redis not ready" }
    $pyver = docker run --rm python:3.12-alpine python -c "import sys; print(sys.version.replace(chr(10), ' '))"
    $portRange = docker exec newsagent-bench-redis-linux cat /proc/sys/net/ipv4/ip_local_port_range
    $twReuse = docker exec newsagent-bench-redis-linux cat /proc/sys/net/ipv4/tcp_tw_reuse
    $finTimeout = docker exec newsagent-bench-redis-linux cat /proc/sys/net/ipv4/tcp_fin_timeout
    $uname = docker exec newsagent-bench-redis-linux uname -a
    $redisInfo = docker exec newsagent-bench-redis-linux redis-cli INFO server
    @(
        "measured_at=$(Get-Date -Format o)"
        "network=newsagent-bench-net"
        "redis_container=newsagent-bench-redis-linux"
        "redis_publish=none"
        "redis_volume=none"
        "python_network=container:newsagent-bench-redis-linux"
        "redis_addr=127.0.0.1:6379"
        "note=shared network namespace; Linux loopback, not the Docker bridge"
        "redis_image=redis:7-alpine"
        "redis_args=redis-server --appendonly yes"
        "python_image=python:3.12-alpine"
        "python_version=$pyver"
        "uname=$uname"
        "ip_local_port_range=$portRange"
        "tcp_tw_reuse=$twReuse"
        "tcp_fin_timeout=$finTimeout"
        "redis_info_server:"
        $redisInfo
    ) | Set-Content -Path $envFile -Encoding utf8
    Write-Output "LINUX_ENV_WRITTEN"
    if (Test-Path $sample) { Remove-Item $sample -Force }
    $sampler = Start-Process -FilePath $py -ArgumentList @("-u", "-m", "bench.host_sample", $sample) -PassThru -WindowStyle Hidden -WorkingDirectory $repo
    Write-Output "HOST_SAMPLER_PID $($sampler.Id)"
    docker run --name newsagent-bench-py --network container:newsagent-bench-redis-linux `
        -v "${repo}:/work" -w /work `
        -e BENCH_REDIS_ADDR=127.0.0.1:6379 `
        -e BENCH_ALLOW_LARGE_PROJECT=1 `
        -e BENCH_EXTRA_ATTEMPTS=1 `
        -e BENCH_TIME_WAIT_MAX_S=60 `
        -e PYTHONUNBUFFERED=1 `
        -e PYTHONDONTWRITEBYTECODE=1 `
        python:3.12-alpine python -u -m bench.run enqueue `
        --client project --tag linux-lo-project-aof-yes --appendonly yes `
        --messages 20000 --runs 3 --concurrency 1,8,32
    if ($LASTEXITCODE -ne 0) { throw "linux enqueue failed $LASTEXITCODE" }
    Write-Output "LINUX_DONE $(Get-Date -Format o)"
} finally {
    if ($sampler -and -not $sampler.HasExited) {
        Stop-Process -Id $sampler.Id -Force -ErrorAction SilentlyContinue
        Write-Output "HOST_SAMPLER_STOPPED"
    }
    $ErrorActionPreference = "Continue"
    docker rm -f newsagent-bench-py 2>&1 | Out-Null
    $ErrorActionPreference = "Stop"
    if ($acquired) {
        Remove-Item -Path $lock -Force -ErrorAction SilentlyContinue
        Write-Output "LOCK_RELEASED $(Get-Date -Format o)"
    }
}
