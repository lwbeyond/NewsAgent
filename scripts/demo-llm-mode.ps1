Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

. "$PSScriptRoot\JobHelpers.ps1"

param(
    [string]$GatewayBaseUrl = "http://localhost:8080",
    [string]$Style = "sarcastic",
    [int]$TimeoutSeconds = 30
)

$timestamp = Get-Date -Format "yyyyMMdd-HHmmss"
$payload = @{
    title = "LLM mode probe $timestamp"
    style = $Style
    enable_rag = $true
    enable_semantic_cache = $false
}

$job = New-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -Payload $payload
$result = Wait-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -JobId $job.job_id -TimeoutSeconds $TimeoutSeconds
$summary = New-JobSummary -Label "llm-mode" -Job $result

$summary | Format-List
