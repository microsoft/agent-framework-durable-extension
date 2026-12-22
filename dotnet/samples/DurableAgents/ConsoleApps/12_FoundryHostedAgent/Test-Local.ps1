param(
    [int]$Port = 18089,
    [string]$DtsConnectionString = ($env:DURABLE_TASK_SCHEDULER_CONNECTION_STRING ?? 'Endpoint=http://localhost:8080;TaskHub=default;Authentication=None'),
    [string]$ProjectEndpoint = ($env:FOUNDRY_PROJECT_ENDPOINT ?? $env:AZURE_AI_PROJECT_ENDPOINT),
    [string]$ModelDeployment = ($env:FOUNDRY_MODEL ?? $env:AZURE_AI_MODEL_DEPLOYMENT_NAME ?? 'gpt-4.1-mini')
)
$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($ProjectEndpoint)) {
    throw 'Pass -ProjectEndpoint or set FOUNDRY_PROJECT_ENDPOINT (e.g. https://<your-foundry-resource>.services.ai.azure.com/api/projects/<your-project>).'
}

$root = $PSScriptRoot
$dll = Join-Path $root 'bin\Debug\net10.0\FoundryHostedAgent.dll'
if (-not (Test-Path $dll)) {
    $dll = Join-Path $root 'bin\Release\net10.0\FoundryHostedAgent.dll'
}
$uri = "http://localhost:$Port"
$stateRoot = Join-Path $root 'bin\local-test-state'
if (Test-Path $stateRoot) { Remove-Item -Recurse -Force $stateRoot }
New-Item -ItemType Directory -Force $stateRoot | Out-Null

$script:process = $null

function Start-HostProcess {
    $info = [Diagnostics.ProcessStartInfo]::new('dotnet')
    $info.WorkingDirectory = $root
    $info.UseShellExecute = $false
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $info.ArgumentList.Add($dll)
    $info.ArgumentList.Add('--local')
    $info.Environment['PORT'] = "$Port"
    $info.Environment['AGENTSERVER_STATE_ROOT'] = Join-Path $stateRoot 'sessions'
    $info.Environment['FOUNDRY_PROJECT_ENDPOINT'] = $ProjectEndpoint
    $info.Environment['FOUNDRY_MODEL'] = $ModelDeployment
    $info.Environment['DURABLE_TASK_SCHEDULER_CONNECTION_STRING'] = $DtsConnectionString

    $script:process = [Diagnostics.Process]::new()
    $script:process.StartInfo = $info
    $script:process.Start() | Out-Null
    for ($i = 0; $i -lt 60; $i++) {
        if ($script:process.HasExited) {
            throw "Local host exited early: $($script:process.StandardError.ReadToEnd())"
        }
        try { Invoke-RestMethod "$uri/readiness" -TimeoutSec 2 | Out-Null; return }
        catch { Start-Sleep -Milliseconds 500 }
    }
    throw 'Local host did not become ready.'
}

function Stop-HostProcess {
    if ($null -eq $script:process) { return }
    if (-not $script:process.HasExited) { Stop-Process -Id $script:process.Id -Force }
    $script:process.WaitForExit()
    $script:process.Dispose()
    $script:process = $null
}

function Send-Prompt([string]$Prompt, [string]$ConversationId = $null) {
    $payload = @{ input = $Prompt; stream = $false }
    if ($ConversationId) { $payload['conversation'] = $ConversationId }
    $body = $payload | ConvertTo-Json -Depth 5
    $response = Invoke-RestMethod "$uri/responses" -Method Post -ContentType application/json -Body $body -TimeoutSec 120
    if ($response.status -eq 'failed') { throw $response.error.message }
    return (($response.output | ForEach-Object { $_.content } | ForEach-Object { $_.text }) -join '')
}

try {
    Write-Host '1. Starting Host Process #1...'
    Start-HostProcess
    Write-Host "   Host #1 PID: $($script:process.Id)"

    $suffix = [guid]::NewGuid().ToString('N').Substring(0, 4)
    $order1 = "ORD-LOCAL-1-$suffix"
    $order2 = "ORD-LOCAL-2-$suffix"
    $convId = 'conv_' + ([guid]::NewGuid().ToString('N').Substring(0, 16) + '00' + [guid]::NewGuid().ToString('N'))

    Write-Host "2. Storing durable agent memory ('ALPHA-7') AND starting timer workflow $order1 for Alice on conversation $convId..."
    $reply1 = Send-Prompt "Remember that our priority shipping code is ALPHA-7. Also start a timer order workflow for order $order1 for Alice (delaySeconds: 20, reminderMinutes: 1)." $convId
    Write-Host "   Agent: $reply1"

    Write-Host "3. Starting approval workflow $order2 for Bob on conversation $convId (coalesces onto active wake)..."
    $reply2 = Send-Prompt "Start an approval order workflow for order $order2 for Bob (reminderMinutes: 1)" $convId
    Write-Host "   Agent: $reply2"

    Write-Host '4. Stopping Host Process #1 (simulating scale-to-zero) and waiting 22s for timer to expire...'
    Stop-HostProcess
    Start-Sleep -Seconds 22

    Write-Host '5. Starting Host Process #2 and sending wake callback...'
    Start-HostProcess
    Write-Host "   Host #2 PID: $($script:process.Id)"
    $wake1 = Send-Prompt '{"operation":"wake","drainSeconds":15}' | ConvertFrom-Json
    Write-Host "   Wake #1 reconciliation: Rearmed=$($wake1.reconciliation.Rearmed), Completed=$($wake1.reconciliation.CompletedWaiters), Remaining=$($wake1.reconciliation.RemainingWaiters)"
    if (-not $wake1.reconciliation.Rearmed -or $wake1.reconciliation.RemainingWaiters -ne 1) {
        throw "Expected Wake #1 to complete $order1 and re-arm for $order2."
    }

    Write-Host "6. Approving $order2, recalling durable agent memory ('ALPHA-7') across process restart, and querying status of both orders..."
    $finalReply = Send-Prompt "Approve order $order2, tell me our priority shipping code that I asked you to remember earlier, and tell me the status and final drafted message for orders $order1 and $order2." $convId
    Write-Host "   Agent: $finalReply"
    if ($finalReply -notmatch 'ALPHA-7') {
        throw "Expected Durable Agent Entity (@dafx-order-assistant) to recall ALPHA-7 across process restart, but got: $finalReply"
    }

    Write-Host "7. Verifying @wakeup-coordinator@hub Durable Entity in DTS..."
    $env:DURABLE_TASK_SCHEDULER_CONNECTION_STRING = $DtsConnectionString
    $coordJson = & dotnet $dll --local --inspect '@wakeup-coordinator@hub' | ConvertFrom-Json
    Write-Host "   @wakeup-coordinator@hub: exists=$($coordJson.exists), state=$($coordJson.state | ConvertTo-Json -Compress)"
    if (-not $coordJson.exists) {
        throw "Expected @wakeup-coordinator@hub Durable Entity to exist in DTS."
    }
}
finally {
    Stop-HostProcess
}