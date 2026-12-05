param(
    [Parameter(Mandatory)][string]$ProjectResourceId,
    [Parameter(Mandatory)][string]$ProjectEndpoint,
    [Parameter(Mandatory)][string]$SchedulerResourceId,
    [Parameter(Mandatory)][string]$SchedulerEndpoint,
    [string]$ModelDeployment = 'gpt-4.1-mini',
    [string]$AgentName = 'order-assistant',
    [string]$HubName = 'order-assistant-hub',
    [string]$ToolboxName = 'durable-native-reminder',
    [string]$AzdPath = 'azd',
    [ValidateRange(0,600)][int]$RolePropagationSeconds = 60
)
$ErrorActionPreference = 'Stop'
$root = $PSScriptRoot
$env:AZURE_AI_PROJECT_ENDPOINT = $ProjectEndpoint

function Run-Azd([string[]]$Arguments) {
    & $AzdPath @Arguments
    if ($LASTEXITCODE -ne 0) { throw "azd failed: $($Arguments -join ' ')" }
}

function Get-Token([string]$Audience) {
    $token = az account get-access-token --resource $Audience --query accessToken -o tsv
    if ($LASTEXITCODE -ne 0 -or -not $token) { throw 'Azure CLI authentication failed.' }
    return $token
}

function Add-ScopedRole([string]$Role, [string]$Scope, [string]$Principal) {
    az role assignment create --assignee-object-id $Principal `
        --assignee-principal-type ServicePrincipal --role $Role --scope $Scope `
        --only-show-errors --output none
    if ($LASTEXITCODE -ne 0) { throw "Role assignment failed for role $Role on scope $Scope." }
}

Push-Location $root
try {
    $management = @{ Authorization = 'Bearer ' + (Get-Token 'https://management.azure.com/') }

    # 1. Ensure DTS Task Hub exists
    $hubId = "$SchedulerResourceId/taskhubs/$HubName"
    $hubUri = "https://management.azure.com$hubId`?api-version=2026-02-01"
    try { Invoke-RestMethod $hubUri -Headers $management | Out-Null }
    catch {
        if ([int]$_.Exception.Response.StatusCode -ne 404) { throw }
        Invoke-RestMethod $hubUri -Method Put -Headers $management `
            -ContentType application/json -Body '{"properties":{}}' | Out-Null
    }

    # 2. Ensure project-scoped native reminder_preview toolbox exists
    $projectHeaders = @{ Authorization = 'Bearer ' + (Get-Token 'https://ai.azure.com') }
    $toolboxUri = "$ProjectEndpoint/toolboxes/$ToolboxName/versions/1?api-version=v1"
    try {
        Invoke-RestMethod $toolboxUri -Headers $projectHeaders | Out-Null
    }
    catch {
        if ([int]$_.Exception.Response.StatusCode -ne 404) { throw }
        $body = @{
            description = 'Native self-reminder for durable hosted work'
            tools = @(@{
                type = 'reminder_preview'
                name = 'schedule_reminder'
                description = 'Reinvoke this hosted agent after a delay.'
            })
        } | ConvertTo-Json -Depth 5
        Invoke-RestMethod "$ProjectEndpoint/toolboxes/$ToolboxName/versions?api-version=v1" `
            -Headers $projectHeaders -Method Post -ContentType application/json -Body $body | Out-Null
    }

    # 3. Initialize and deploy the Foundry Hosted Agent
    $yaml = [IO.File]::ReadAllText((Join-Path $root 'azure.yaml'))
    try {
        Run-Azd @('ai','agent','init','--src','.', '--agent-name',$AgentName,
            '--project-id',$ProjectResourceId,'--deploy-mode','code','--runtime','dotnet_10',
            '--entry-point','FoundryHostedAgent.dll','--dep-resolution','bundled',
            '--protocol','responses','--force','--no-prompt')
    }
    finally {
        [IO.File]::WriteAllText((Join-Path $root 'azure.yaml'), $yaml)
    }

    Run-Azd @('env','set','AZURE_AI_PROJECT_ENDPOINT',$ProjectEndpoint)
    Run-Azd @('env','set','DURABLE_TASK_SCHEDULER_CONNECTION_STRING',
        "Endpoint=$SchedulerEndpoint;TaskHub=$HubName;Authentication=ManagedIdentity")
    Run-Azd @('env','set','REMINDER_TOOLBOX_NAME',$ToolboxName)
    Run-Azd @('env','set','AZURE_AI_MODEL_DEPLOYMENT_NAME',$ModelDeployment)
    Run-Azd @('deploy',$AgentName,'--no-prompt')

    # 4. Grant RBAC roles to the Hosted Agent's Managed Identity
    $projectHeaders.Authorization = 'Bearer ' + (Get-Token 'https://ai.azure.com')
    $versions = Invoke-RestMethod "$ProjectEndpoint/agents/$AgentName/versions?api-version=v1" `
        -Headers $projectHeaders
    $latestVersion = ($versions.data | Sort-Object { [int]$_.version } -Descending |
        Select-Object -First 1).version
    $versionInfo = Invoke-RestMethod "$ProjectEndpoint/agents/$AgentName/versions/$latestVersion`?api-version=v1" `
        -Headers $projectHeaders
    $principal = $versionInfo.instance_identity.principal_id
    if (-not $principal) { throw 'Deployed version returned no runtime identity.' }

    $accountResourceId = ($ProjectResourceId -split '/projects/')[0]
    Add-ScopedRole '0ad04412-c4d5-4796-b79c-f76d14c8d402' $hubId $principal             # Durable Task Data Contributor
    Add-ScopedRole '53ca6127-db72-4b80-b1b0-d745d6d5456d' $ProjectResourceId $principal # Azure AI User (Project)
    Add-ScopedRole '53ca6127-db72-4b80-b1b0-d745d6d5456d' $accountResourceId $principal # Azure AI User (Account)
    Add-ScopedRole '5e0bd9bd-7b93-4f28-af87-19fc36ad61bd' $accountResourceId $principal # Cognitive Services OpenAI User

    if ($RolePropagationSeconds -gt 0) {
        Start-Sleep -Seconds $RolePropagationSeconds
    }

    [pscustomobject]@{
        AgentName = $AgentName
        Version   = $latestVersion
        TaskHub   = $HubName
        Principal = $principal
    }
}
finally {
    Pop-Location
}