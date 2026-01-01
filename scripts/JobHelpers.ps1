Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function New-NewsCommentJob {
    param(
        [Parameter(Mandatory = $true)]
        [string]$GatewayBaseUrl,

        [Parameter(Mandatory = $true)]
        [hashtable]$Payload
    )

    $body = $Payload | ConvertTo-Json -Compress
    Invoke-RestMethod `
        -Method POST `
        -Uri "$GatewayBaseUrl/api/jobs" `
        -ContentType "application/json" `
        -Body $body
}

function Get-NewsCommentJob {
    param(
        [Parameter(Mandatory = $true)]
        [string]$GatewayBaseUrl,

        [Parameter(Mandatory = $true)]
        [string]$JobId
    )

    Invoke-RestMethod -Uri "$GatewayBaseUrl/api/jobs/$JobId"
}

function Wait-NewsCommentJob {
    param(
        [Parameter(Mandatory = $true)]
        [string]$GatewayBaseUrl,

        [Parameter(Mandatory = $true)]
        [string]$JobId,

        [int]$TimeoutSeconds = 30,

        [int]$PollIntervalMilliseconds = 300
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $job = Get-NewsCommentJob -GatewayBaseUrl $GatewayBaseUrl -JobId $JobId
        if ($job.status -in @("completed", "failed")) {
            return $job
        }
        Start-Sleep -Milliseconds $PollIntervalMilliseconds
    }

    throw "Timed out waiting for job $JobId"
}

function Convert-JobOutput {
    param(
        [Parameter(Mandatory = $false)]
        [string]$JsonText
    )

    if ([string]::IsNullOrWhiteSpace($JsonText)) {
        return $null
    }

    return $JsonText | ConvertFrom-Json
}

function Convert-JobRetrieval {
    param(
        [Parameter(Mandatory = $false)]
        [string]$JsonText
    )

    if ([string]::IsNullOrWhiteSpace($JsonText)) {
        return $null
    }

    return $JsonText | ConvertFrom-Json
}

function New-JobSummary {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Label,

        [Parameter(Mandatory = $true)]
        [psobject]$Job
    )

    $output = Convert-JobOutput -JsonText $Job.output
    $retrieval = Convert-JobRetrieval -JsonText $Job.retrieval
    $firstComment = $null
    if ($null -ne $output -and $output.comments.Count -gt 0) {
        $firstComment = $output.comments[0]
    }

    [pscustomobject]@{
        label                 = $Label
        job_id                = $Job.job_id
        status                = $Job.status
        cache_hit             = $Job.cache_hit
        cache_similarity      = $Job.cache_similarity
        llm_requested_backend = $Job.llm_requested_backend
        llm_provider          = $Job.llm_provider
        llm_mode              = $Job.llm_mode
        llm_fallback_reason   = $Job.llm_fallback_reason
        retrieval_backend     = $Job.retrieval_backend
        retrieved_count       = if ($null -ne $retrieval) { $retrieval.top_k } else { $null }
        first_comment         = $firstComment
    }
}
