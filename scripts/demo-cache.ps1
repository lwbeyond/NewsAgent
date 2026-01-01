Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

. "$PSScriptRoot\JobHelpers.ps1"

param(
    [string]$GatewayBaseUrl = "http://localhost:8080",
    [string]$BaseTitle = "Major AI infrastructure investment announced",
    [string]$SemanticTitle = "Major AI infrastructure investment plan announced",
    [string]$Style = "sarcastic",
    [int]$TimeoutSeconds = 30
)

$firstPayload = @{
    title = $BaseTitle
    style = $Style
    enable_rag = $true
    enable_semantic_cache = $true
}

$secondPayload = @{
    title = $BaseTitle
    style = $Style
    enable_rag = $true
    enable_semantic_cache = $true
}

$thirdPayload = @{
    title = $SemanticTitle
    style = $Style
    enable_rag = $true
    enable_semantic_cache = $true
}

$job1 = New-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -Payload $firstPayload
$result1 = Wait-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -JobId $job1.job_id -TimeoutSeconds $TimeoutSeconds

$job2 = New-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -Payload $secondPayload
$result2 = Wait-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -JobId $job2.job_id -TimeoutSeconds $TimeoutSeconds

$job3 = New-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -Payload $thirdPayload
$result3 = Wait-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -JobId $job3.job_id -TimeoutSeconds $TimeoutSeconds

$rows = @(
    New-JobSummary -Label "miss" -Job $result1
    New-JobSummary -Label "exact-hit" -Job $result2
    New-JobSummary -Label "semantic-hit" -Job $result3
)

$rows | Format-Table -AutoSize label, status, cache_hit, cache_similarity, llm_requested_backend, llm_provider, llm_mode, retrieval_backend, retrieved_count

Write-Host ""
Write-Host "Comments preview:" -ForegroundColor Cyan
$rows | Select-Object label, first_comment | Format-Table -Wrap -AutoSize
