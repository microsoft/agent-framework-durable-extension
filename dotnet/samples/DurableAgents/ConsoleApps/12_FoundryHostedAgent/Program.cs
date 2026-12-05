// Copyright (c) Microsoft. All rights reserved.

using System.ComponentModel;
using System.Text.Json;
using Azure.AI.Projects;
using Azure.Core;
using Azure.Identity;
using FoundryHostedAgent;
using FoundryHostedAgent.Wakeup;
using Microsoft.Agents.AI;
using Microsoft.Agents.AI.DurableTask;
using Microsoft.Agents.AI.Foundry.Hosting;
using Microsoft.DurableTask;
using Microsoft.DurableTask.Client;
using Microsoft.DurableTask.Client.AzureManaged;
using Microsoft.DurableTask.Client.Entities;
using Microsoft.DurableTask.Entities;
using Microsoft.DurableTask.Worker;
using Microsoft.DurableTask.Worker.AzureManaged;
using Microsoft.Extensions.AI;

bool local = args.Contains("--local");
string connectionString = Environment.GetEnvironmentVariable("DURABLE_TASK_SCHEDULER_CONNECTION_STRING")
    ?? (local
        ? "Endpoint=http://localhost:8080;TaskHub=default;Authentication=None"
        : throw new InvalidOperationException("DURABLE_TASK_SCHEDULER_CONNECTION_STRING is required."));

if (args.Contains("--inspect") || args.Contains("--inspect-entity") || args.Contains("--raise-approval"))
{
    string probeConnectionString = string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("FOUNDRY_AGENT_NAME"))
        ? connectionString.Replace("Authentication=ManagedIdentity", "Authentication=AzureCli", StringComparison.OrdinalIgnoreCase)
        : connectionString;

    int inspectEntityIdx = Array.IndexOf(args, "--inspect-entity");
    string targetId = (inspectEntityIdx >= 0) && ((inspectEntityIdx + 2) < args.Length)
        ? $"@{args[inspectEntityIdx + 1]}@{args[inspectEntityIdx + 2]}"
        : args.Last();

    HostApplicationBuilder probeBuilder = Host.CreateApplicationBuilder();
    probeBuilder.Logging.ClearProviders();
    probeBuilder.Services.AddDurableTaskClient(c => c.UseDurableTaskScheduler(probeConnectionString));
    using IHost probe = probeBuilder.Build();
    DurableTaskClient client = probe.Services.GetRequiredService<DurableTaskClient>();
    if (args.Contains("--raise-approval"))
    {
        await client.RaiseEventAsync(targetId, "approval", true);
    }

    if (targetId.StartsWith('@'))
    {
        EntityMetadata<JsonElement>? entity = await client.Entities.GetEntityAsync<JsonElement>(
            EntityInstanceId.FromString(targetId), includeState: true);
        Console.WriteLine(JsonSerializer.Serialize(new
        {
            entityId = targetId,
            exists = entity is not null,
            lastModified = entity?.LastModifiedTime,
            state = entity?.State
        }));
        return;
    }

    OrchestrationMetadata? state = await client.GetInstanceAsync(targetId, getInputsAndOutputs: true);
    Console.WriteLine(JsonSerializer.Serialize(new
    {
        orderId = targetId,
        status = state?.RuntimeStatus.ToString() ?? "NotFound",
        customStatus = state?.SerializedCustomStatus,
        output = state?.SerializedOutput
    }));
    return;
}

string projectEndpoint = Environment.GetEnvironmentVariable("FOUNDRY_PROJECT_ENDPOINT")
    ?? Environment.GetEnvironmentVariable("AZURE_AI_PROJECT_ENDPOINT")
    ?? throw new InvalidOperationException("FOUNDRY_PROJECT_ENDPOINT or AZURE_AI_PROJECT_ENDPOINT is required.");
string modelDeployment = Environment.GetEnvironmentVariable("FOUNDRY_MODEL")
    ?? Environment.GetEnvironmentVariable("AZURE_AI_MODEL_DEPLOYMENT_NAME")
    ?? "gpt-4.1-mini";
string agentName = Environment.GetEnvironmentVariable("FOUNDRY_AGENT_NAME")
    ?? "order-assistant";

TokenCredential credential = local
    ? new AzureCliCredential()
    : new ManagedIdentityCredential(ManagedIdentityId.SystemAssigned);

AIProjectClient projectClient = new(new Uri(projectEndpoint), credential);

// 1. Durable LLM agent invoked inside the orchestration after the timer or approval wait completes.
AIAgent draftingAgent = projectClient.AsAIAgent(
    model: modelDeployment,
    name: OrderApprovalWorkflow.DraftingAgentName,
    instructions: "You write concise, warm order confirmation messages for customers in 1-2 sentences.",
    description: "Drafts customer order confirmations inside a durable orchestration.");

// 2. Outer conversational LLM agent hosted on Foundry /responses — runs as a Durable Agent Entity (@dafx-...) in DTS
//    AND has tools to start, approve, and inspect durable orchestrations.
AIAgent assistantAgent = projectClient.AsAIAgent(
    model: modelDeployment,
    name: agentName,
    instructions: """
        You are an order operations assistant backed by Azure Durable Task Scheduler.
        Your own conversation state is durably persisted in a Durable Agent Entity in DTS across container restarts and scale-to-zero.
        Use your tools to start order workflows, approve waiting orders, and check order status.
        When you start a workflow, always report the order ID, your durable agent entity ID, whether the wake reminder was newly scheduled or coalesced onto an existing wake token, the wake token, and the active waiter count.
        When you check order status, always include the runtime status and the exact drafted customer confirmation message if completed.
        """,
    description: "Foundry Hosted Agent that runs as a Durable Agent Entity and coordinates durable order workflows across scale-to-zero.",
    tools:
    [
        AIFunctionFactory.Create(StartOrderWorkflowAsync),
        AIFunctionFactory.Create(ApproveOrderAsync),
        AIFunctionFactory.Create(GetOrderStatusAsync)
    ]);

AgentHostBuilder builder = AgentHost.CreateBuilder(args.Where(a => a != "--local").ToArray());

// 1. Standard MAF Durable Extension registration (Durable Agents + Durable Orchestrations & Activities).
builder.Services.ConfigureDurableAgents(
    options =>
    {
        options.AddAIAgent(assistantAgent, timeToLive: TimeSpan.FromMinutes(30));
        options.AddAIAgent(draftingAgent, timeToLive: TimeSpan.FromMinutes(30));
    },
    workerBuilder: worker =>
    {
        worker.UseDurableTaskScheduler(connectionString);
        worker.AddTasks(tasks =>
        {
            tasks.AddOrchestratorFunc<OrderRequest, OrderResult>(
                OrderApprovalWorkflow.Name, OrderApprovalWorkflow.RunAsync);
            tasks.AddActivityFunc<string, int>("GetProcessId", (_, _) => Environment.ProcessId);
        });
    },
    clientBuilder: client => client.UseDurableTaskScheduler(connectionString));

// 2. Standard Foundry Hosted Agent registration + zero-config Durable Wakeups!
builder.Services
    .AddFoundryResponses()
    .WithDurableWakeups();

builder.RegisterProtocol("responses", endpoints => endpoints.MapFoundryResponses());

AgentHostApp app = builder.Build();
await app.RunAsync();

[Description("Starts a durable order workflow (timer or approval) and schedules or coalesces a Foundry wake reminder.")]
static async Task<object> StartOrderWorkflowAsync(
    [Description("Unique order ID, e.g. ORD-901")] string orderId,
    [Description("Customer name, e.g. Alice")] string customerName,
    [Description("Workflow scenario: 'timer' or 'approval'")] string scenario = "timer",
    [Description("Timer duration in seconds when scenario is 'timer'")] int delaySeconds = 20,
    [Description("Minutes until the Foundry wake reminder checks the hub (default 20 so Foundry's default 15-minute idle scale-to-zero happens first; when azure.yaml sets sessionConfiguration.idleTimeoutSeconds: 180, a 4-5 minute reminder is sufficient)")] int reminderMinutes = 20,
    CancellationToken ct = default)
{
    DurableTaskClient client = DurableWakeupContext.Client;
    WakeCoordinator wakeups = DurableWakeupContext.Wakeups;
    string? agentEntityId = TryGetCurrentAgentEntityId();

    string normalizedScenario = string.Equals(scenario, "approval", StringComparison.OrdinalIgnoreCase)
        ? "approval"
        : "timer";

    OrchestrationMetadata? existing = await client.GetInstanceAsync(orderId, cancellation: ct);
    if (existing is null || existing.RuntimeStatus is OrchestrationRuntimeStatus.Completed
        or OrchestrationRuntimeStatus.Failed or OrchestrationRuntimeStatus.Terminated)
    {
        await client.ScheduleNewOrchestrationInstanceAsync(
            OrderApprovalWorkflow.Name,
            new OrderRequest(orderId, customerName, normalizedScenario, Math.Clamp(delaySeconds, 1, 3600)),
            new StartOrchestrationOptions { InstanceId = orderId },
            ct);
    }

    // Wait until the orchestration checkpoints its 'waiting' custom status in DTS.
    DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(15);
    while (DateTimeOffset.UtcNow < deadline)
    {
        existing = await client.GetInstanceAsync(orderId, getInputsAndOutputs: true, ct);
        if (existing?.SerializedCustomStatus is not null)
        {
            break;
        }

        await Task.Delay(100, ct);
    }

    WakeScheduleResult reminder = await wakeups.RegisterWaitAsync(
        orderId, normalizedScenario, Math.Clamp(reminderMinutes, 1, 43200), ct);

    return new
    {
        orderId,
        customerName,
        scenario = normalizedScenario,
        agentEntityId,
        workflowStatus = existing?.RuntimeStatus.ToString() ?? "Running",
        customStatus = existing?.SerializedCustomStatus,
        reminder = new
        {
            reminder.Scheduled,
            reminder.Coalesced,
            reminder.WakeToken,
            reminder.ReminderMinutes,
            reminder.ScheduledDueUtc,
            reminder.ActiveWaiterCount,
            reminder.Mechanism
        }
    };
}

[Description("Approves or rejects an order workflow that is waiting for human approval.")]
static async Task<object> ApproveOrderAsync(
    [Description("The order ID to approve, e.g. ORD-902")] string orderId,
    [Description("True to approve, false to reject")] bool approved = true,
    CancellationToken ct = default)
{
    DurableTaskClient client = DurableWakeupContext.Client;
    WakeCoordinator wakeups = DurableWakeupContext.Wakeups;
    string? agentEntityId = TryGetCurrentAgentEntityId();

    await client.RaiseEventAsync(orderId, "approval", approved, ct);

    using CancellationTokenSource waitCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
    waitCts.CancelAfter(TimeSpan.FromSeconds(25));
    OrchestrationMetadata? metadata = null;
    try
    {
        metadata = await client.WaitForInstanceCompletionAsync(orderId, getInputsAndOutputs: true, waitCts.Token);
    }
    catch (OperationCanceledException) when (!ct.IsCancellationRequested)
    {
        metadata = await client.GetInstanceAsync(orderId, getInputsAndOutputs: true, ct);
    }

    WakeReconciliation reconciliation = await wakeups.ReconcileAfterDrainAsync(client, ct);
    OrderResult? result = DeserializeOrderResult(metadata?.SerializedOutput);

    return new
    {
        orderId,
        approved,
        agentEntityId,
        runtimeStatus = metadata?.RuntimeStatus.ToString() ?? "Unknown",
        result,
        reconciliation
    };
}

[Description("Gets the current status and final LLM-drafted customer confirmation message for an order workflow.")]
static async Task<object> GetOrderStatusAsync(
    [Description("The order ID to inspect, e.g. ORD-901")] string orderId,
    CancellationToken ct = default)
{
    DurableTaskClient client = DurableWakeupContext.Client;
    string? agentEntityId = TryGetCurrentAgentEntityId();
    OrchestrationMetadata? metadata = await client.GetInstanceAsync(orderId, getInputsAndOutputs: true, ct);
    if (metadata is null)
    {
        return new { orderId, agentEntityId, runtimeStatus = "NotFound" };
    }

    OrderResult? result = DeserializeOrderResult(metadata.SerializedOutput);

    return new
    {
        orderId,
        agentEntityId,
        runtimeStatus = metadata.RuntimeStatus.ToString(),
        customStatus = metadata.SerializedCustomStatus,
        result
    };
}

static string? TryGetCurrentAgentEntityId()
{
    try
    {
        return DurableAgentContext.Current.EntityContext.Id.ToString();
    }
    catch (InvalidOperationException)
    {
        return null;
    }
}

static OrderResult? DeserializeOrderResult(string? serializedOutput)
    => string.IsNullOrWhiteSpace(serializedOutput)
        ? null
        : JsonSerializer.Deserialize<OrderResult>(
            serializedOutput,
            new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
