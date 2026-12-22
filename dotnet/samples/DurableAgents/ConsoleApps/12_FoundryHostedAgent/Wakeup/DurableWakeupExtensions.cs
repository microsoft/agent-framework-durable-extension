// Copyright (c) Microsoft. All rights reserved.

using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Azure.Core;
using Azure.Identity;
using Microsoft.Agents.AI;
using Microsoft.Agents.AI.DurableTask;
using Microsoft.Agents.AI.Foundry.Hosting;
using Microsoft.DurableTask.Client;
using Microsoft.DurableTask.Worker;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection.Extensions;
using AgentSessionStore = Microsoft.Agents.AI.Foundry.Hosting.AgentSessionStore;

namespace FoundryHostedAgent.Wakeup;

/// <summary>
/// Optional overrides for <see cref="DurableWakeupExtensions.WithDurableWakeups"/>.
/// In standard Foundry Hosted Agent deployments, zero options are required—everything is
/// auto-discovered from <c>ConfigureDurableAgents(...)</c> and standard environment variables.
/// </summary>
public sealed class DurableWakeupOptions
{
    public string? AgentName { get; set; }
    public TokenCredential? Credential { get; set; }
    public string? ToolboxName { get; set; }
    public bool? IsLocal { get; set; }
    public int DrainSeconds { get; set; } = 25;
}

/// <summary>
/// Static ambient bridge between the incoming Foundry HTTP <c>/responses</c> request thread
/// and the background Durable Task Scheduler (DTS) gRPC worker thread.
/// <para>
/// Why this is needed:
/// 1. <see cref="FoundryToolboxService"/> stores the active HTTP request's toolbox call-id inside an
///    internal <see cref="AsyncLocal{T}"/> on the incoming <c>/responses</c> thread.
/// 2. However, when a Durable Agent (<c>DurableAIAgentProxy</c>) runs, it signals a Durable Entity in DTS
///    (<c>@dafx-...</c>), and DTS dispatches tool execution back onto a separate background gRPC worker
///    thread (hosted inside <see cref="DurableWorkerGate"/>) that does NOT inherit the HTTP thread's
///    <see cref="ExecutionContext"/>.
/// 3. Capturing the HTTP request's <see cref="ExecutionContext"/> on turn entry and replaying it via
///    <see cref="RunInRequestContextAsync{T}"/> allows tools running on the DTS worker thread to invoke
///    Foundry's native <c>schedule_reminder</c> toolbox without losing the ambient HTTP call context.
/// </para>
/// </summary>
public static class DurableWakeupContext
{
    private static readonly AsyncLocal<(DurableTaskClient Client, WakeCoordinator Wakeups)?> s_currentScope = new();
    private static (DurableTaskClient Client, WakeCoordinator Wakeups)? s_default;
    private static ExecutionContext? s_activeRequestExecutionContext;

    public static DurableTaskClient Client =>
        s_currentScope.Value?.Client
        ?? s_default?.Client
        ?? throw new InvalidOperationException("DurableWakeupContext has not been initialized.");

    public static WakeCoordinator Wakeups =>
        s_currentScope.Value?.Wakeups
        ?? s_default?.Wakeups
        ?? throw new InvalidOperationException("DurableWakeupContext has not been initialized.");

    internal static void InitializeDefault(DurableTaskClient client, WakeCoordinator wakeups)
        => s_default = (client, wakeups);

    internal static void SetCurrent(
        DurableTaskClient client,
        WakeCoordinator wakeups,
        ExecutionContext? requestExecutionContext = null)
    {
        s_currentScope.Value = (client, wakeups);
        s_activeRequestExecutionContext = requestExecutionContext;
    }

    internal static void ClearActiveRequestContext()
        => s_activeRequestExecutionContext = null;

    /// <summary>
    /// Runs <paramref name="action"/> inside a copy of the incoming HTTP request's <see cref="ExecutionContext"/>
    /// so <see cref="FoundryToolboxService"/> can read its internal <see cref="AsyncLocal{T}"/> call context
    /// even when called from a background DTS entity/orchestration worker thread.
    /// </summary>
    internal static Task<T> RunInRequestContextAsync<T>(Func<Task<T>> action)
    {
        ExecutionContext? captured = s_activeRequestExecutionContext;
        if (captured is null)
        {
            return action();
        }

        Task<T>? task = null;
        ExecutionContext.Run(captured.CreateCopy(), _ => task = action(), null);
        return task!;
    }
}

public static class DurableWakeupExtensions
{
    /// <summary>
    /// Automatically discovers durable agents registered via <c>services.ConfigureDurableAgents(...)</c>,
    /// gates the embedded Durable Task worker per turn so idle gRPC streams never block scale-to-zero,
    /// and coordinates hub-wide wake reminders in the <c>@wakeup-coordinator@hub</c> Durable Entity in DTS.
    /// </summary>
    public static IServiceCollection WithDurableWakeups(
        this IServiceCollection services,
        Action<DurableWakeupOptions>? configure = null)
    {
        DurableWakeupOptions options = new();
        configure?.Invoke(options);

        string? dtsConnection = Environment.GetEnvironmentVariable("DURABLE_TASK_SCHEDULER_CONNECTION_STRING");
        bool isLocal = options.IsLocal ?? (
            string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("REMINDER_TOOLBOX_NAME")) &&
            string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("FOUNDRY_AGENT_NAME")) &&
            string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("WEBSITE_INSTANCE_ID")) &&
            (string.IsNullOrWhiteSpace(dtsConnection) ||
             dtsConnection.Contains("localhost", StringComparison.OrdinalIgnoreCase) ||
             dtsConnection.Contains("127.0.0.1", StringComparison.OrdinalIgnoreCase) ||
             dtsConnection.Contains("Authentication=None", StringComparison.OrdinalIgnoreCase)));

        TokenCredential credential = options.Credential ?? (isLocal
            ? new AzureCliCredential()
            : new ManagedIdentityCredential(ManagedIdentityId.SystemAssigned));

        string toolboxName = options.ToolboxName
            ?? Environment.GetEnvironmentVariable("REMINDER_TOOLBOX_NAME")
            ?? "reminder-toolbox";

        // Remove the auto-started DurableTaskWorker IHostedService registered by ConfigureDurableAgents
        // so the host does not keep an open gRPC worker stream while idle (which would block scale-to-zero).
        List<ServiceDescriptor> workerHostedDescriptors = services
            .Where(d =>
                d.ServiceType == typeof(IHostedService) &&
                d.ImplementationFactory?.Method.DeclaringType?.Assembly == typeof(IDurableTaskWorkerBuilder).Assembly)
            .ToList();
        foreach (ServiceDescriptor d in workerHostedDescriptors)
        {
            services.Remove(d);
        }

        // Auto-discover all keyed Durable AIAgent descriptors registered by ConfigureDurableAgents.
        Dictionary<string, Func<IServiceProvider, object?, object>> keyedDurableAgents = services
            .Where(d =>
                d.ServiceType == typeof(AIAgent) &&
                d.IsKeyedService &&
                d.ServiceKey is string &&
                d.KeyedImplementationFactory is not null)
            .ToDictionary(
                d => (string)d.ServiceKey!,
                d => d.KeyedImplementationFactory!,
                StringComparer.OrdinalIgnoreCase);

        AIAgent? existingUnkeyedAgent = services.FirstOrDefault(
            d => d.ServiceType == typeof(AIAgent) && !d.IsKeyedService && d.ImplementationInstance is AIAgent)
            ?.ImplementationInstance as AIAgent;

        string? envAgentName = Environment.GetEnvironmentVariable("FOUNDRY_AGENT_NAME");
        string? primaryAgentName = options.AgentName
            ?? (!string.IsNullOrWhiteSpace(envAgentName) && keyedDurableAgents.ContainsKey(envAgentName) ? envAgentName : null)
            ?? existingUnkeyedAgent?.Name
            ?? keyedDurableAgents.Keys.FirstOrDefault()
            ?? envAgentName;

        if (string.IsNullOrWhiteSpace(primaryAgentName))
        {
            throw new InvalidOperationException(
                "Could not auto-discover any durable agent. Register at least one agent with ConfigureDurableAgents(...).");
        }

        // Capture a snapshot of the durable agent/worker/client descriptors registered by ConfigureDurableAgents
        // so DurableWorkerGate can spin up a fresh worker host on demand per turn or wake drain.
        IReadOnlyList<ServiceDescriptor> durableDescriptors = DurableWorkerGate.CaptureDurableServiceDescriptors(services, workerHostedDescriptors);
        DurableWorkerGate workerGate = new(durableDescriptors);
        services.AddSingleton(workerGate);
        services.AddHostedService(sp => sp.GetRequiredService<DurableWorkerGate>());

        if (!isLocal)
        {
            services.AddFoundryToolboxes(credential, toolboxName);
        }

        services.AddSingleton<IReminderScheduler>(sp => isLocal
            ? new LocalReminderScheduler(sp.GetRequiredService<ILogger<LocalReminderScheduler>>())
            : new FoundryNativeReminder(
                sp.GetRequiredService<FoundryToolboxService>(),
                sp.GetRequiredService<ILogger<FoundryNativeReminder>>()));

        services.AddSingleton(sp => new WakeCoordinator(
            sp.GetRequiredService<DurableTaskClient>(),
            sp.GetRequiredService<IReminderScheduler>(),
            options.DrainSeconds,
            sp.GetRequiredService<ILogger<WakeCoordinator>>()));

        services.RemoveAll<AIAgent>();
        services.RemoveAll<AgentSessionStore>();
        foreach (ServiceDescriptor k in services.Where(
            d => (d.ServiceType == typeof(AIAgent) || d.ServiceType == typeof(AgentSessionStore)) &&
                 d.IsKeyedService).ToList())
        {
            services.Remove(k);
        }

        // Wrap every discovered durable agent in DurableWakeupAgent and DurableAgentSessionStore.
        foreach ((string agentName, Func<IServiceProvider, object?, object> factory) in keyedDurableAgents)
        {
            DurableAgentSessionStore sessionStore = new(agentName);
            services.AddKeyedSingleton<AgentSessionStore>(agentName, sessionStore);
            services.AddKeyedSingleton<AIAgent>(agentName, (sp, _) =>
            {
                DurableTaskClient client = sp.GetRequiredService<DurableTaskClient>();
                WakeCoordinator wakeups = sp.GetRequiredService<WakeCoordinator>();
                DurableWakeupContext.InitializeDefault(client, wakeups);

                AIAgent durableProxy = (AIAgent)factory(sp, agentName);
                return new DurableWakeupAgent(
                    durableProxy,
                    sp.GetRequiredService<DurableWorkerGate>(),
                    wakeups,
                    client,
                    sp.GetRequiredService<IHostApplicationLifetime>(),
                    options.DrainSeconds,
                    sp.GetRequiredService<ILogger<DurableWakeupAgent>>());
            });
        }

        if (!keyedDurableAgents.ContainsKey(primaryAgentName))
        {
            DurableAgentSessionStore fallbackStore = new(primaryAgentName);
            services.AddKeyedSingleton<AgentSessionStore>(primaryAgentName, fallbackStore);
            services.AddKeyedSingleton<AIAgent>(primaryAgentName, (sp, _) =>
            {
                DurableTaskClient client = sp.GetRequiredService<DurableTaskClient>();
                WakeCoordinator wakeups = sp.GetRequiredService<WakeCoordinator>();
                DurableWakeupContext.InitializeDefault(client, wakeups);

                AIAgent durableProxy = existingUnkeyedAgent is not null
                    ? existingUnkeyedAgent.AsDurableAgentProxy(sp)
                    : throw new InvalidOperationException(
                        $"Agent '{primaryAgentName}' was not registered with ConfigureDurableAgents.");

                return new DurableWakeupAgent(
                    durableProxy,
                    sp.GetRequiredService<DurableWorkerGate>(),
                    wakeups,
                    client,
                    sp.GetRequiredService<IHostApplicationLifetime>(),
                    options.DrainSeconds,
                    sp.GetRequiredService<ILogger<DurableWakeupAgent>>());
            });
        }

        services.AddSingleton(
            sp => sp.GetRequiredKeyedService<AgentSessionStore>(primaryAgentName));
        services.AddSingleton(
            sp => sp.GetRequiredKeyedService<AIAgent>(primaryAgentName));

        return services;
    }
}

/// <summary>
/// Maps Foundry <c>conversationId</c> values deterministically to <see cref="DurableAgentSession"/> instances
/// backed by <c>@dafx-&lt;agentName&gt;@&lt;conversationId&gt;</c> in DTS, without relying on local disk checkpoints.
/// When a container scales to zero and a new replica boots, any turn with the same <c>conversationId</c>
/// resolves to the exact same Durable Entity in DTS and resumes with full conversation history.
/// </summary>
internal sealed class DurableAgentSessionStore(string agentName) : AgentSessionStore
{
    public override async ValueTask<AgentSession> GetSessionAsync(
        AIAgent agent,
        string conversationId,
        string? userId,
        CancellationToken cancellationToken = default)
    {
        string effectiveName = !string.IsNullOrWhiteSpace(agent.Name) ? agent.Name : agentName;
        AgentSessionId sessionId = new(effectiveName, SanitizeEntityKey(conversationId));
        JsonElement serialized = JsonSerializer.SerializeToElement(new
        {
            sessionId = sessionId.ToString()
        });

        AgentSession session = await agent.DeserializeSessionAsync(
            serialized,
            cancellationToken: cancellationToken);
        session.StateBag.SetValue("durableEntityId", sessionId.ToString());
        return session;
    }

    public override ValueTask SaveSessionAsync(
        AIAgent agent,
        string conversationId,
        AgentSession session,
        string? userId,
        CancellationToken cancellationToken = default)
        // No local persistence needed: AgentEntity state is already committed directly in DTS.
        => ValueTask.CompletedTask;

    private static string SanitizeEntityKey(string conversationId)
        => string.IsNullOrWhiteSpace(conversationId)
            ? Guid.NewGuid().ToString("N")
            : conversationId.Replace('@', '_');
}

/// <summary>
/// Wraps the primary <see cref="AIAgent"/> (a <c>DurableAIAgentProxy</c>) to manage per-turn lifecycle:
/// 1. Captures the HTTP <see cref="ExecutionContext"/> so DTS worker tools can call Foundry's reminder toolbox.
/// 2. Opens <see cref="DurableWorkerGate"/> at the start of the turn and closes it in <c>finally</c>.
/// 3. Intercepts synthetic <c>{"operation":"wake"}</c> callbacks from Foundry's <c>schedule_reminder</c>,
///    keeping the DTS worker connected for <c>drainSeconds</c> so ready timers/events across all conversations
///    drain, then reconciles <c>@wakeup-coordinator@hub</c>.
/// 4. Bridges <see cref="RunCoreStreamingAsync"/> (used by Foundry's <c>/responses</c> endpoint) to
///    <c>DurableAIAgentProxy.RunAsync</c> (since <c>DurableAIAgentProxy</c> does not implement streaming).
/// </summary>
internal sealed class DurableWakeupAgent(
    AIAgent innerAgent,
    DurableWorkerGate workerGate,
    WakeCoordinator wakeCoordinator,
    DurableTaskClient durableClient,
    IHostApplicationLifetime lifetime,
    int defaultDrainSeconds,
    ILogger<DurableWakeupAgent> logger) : DelegatingAIAgent(innerAgent), IDisposable
{
    private readonly SemaphoreSlim _turnGate = new(1, 1);

    public void Dispose() => this._turnGate.Dispose();

    protected override async Task<AgentResponse> RunCoreAsync(
        IEnumerable<ChatMessage> messages,
        AgentSession? session = null,
        AgentRunOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        StringBuilder text = new();
        await foreach (AgentResponseUpdate update in this.RunCoreStreamingAsync(messages, session, options, cancellationToken))
        {
            text.Append(update.Text);
        }

        return new AgentResponse(new ChatMessage(ChatRole.Assistant, text.ToString()));
    }

    protected override async IAsyncEnumerable<AgentResponseUpdate> RunCoreStreamingAsync(
        IEnumerable<ChatMessage> messages,
        AgentSession? session = null,
        AgentRunOptions? options = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        using CancellationTokenSource linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, lifetime.ApplicationStopping);
        CancellationToken ct = linked.Token;

        await this._turnGate.WaitAsync(ct);
        try
        {
            // Capture the incoming HTTP ExecutionContext before hopping to the DTS worker.
            DurableWakeupContext.SetCurrent(durableClient, wakeCoordinator, ExecutionContext.Capture());
            await workerGate.EnsureStartedAsync(ct);

            // Path A: Synthetic wake callback fired by Foundry's schedule_reminder tool.
            // Note: schedule_reminder arrives with ConversationId=null in a new session, which is fine—
            // connecting the DTS worker drains all ready orchestrations/entities across the entire Task Hub.
            if (TryParseWakeCommand(messages, defaultDrainSeconds, out int drainSeconds))
            {
                logger.LogInformation(
                    "Wake callback received on process PID {ProcessId}. Draining Task Hub for {DrainSeconds}s...",
                    Environment.ProcessId, drainSeconds);

                await Task.Delay(TimeSpan.FromSeconds(drainSeconds), ct);
                WakeReconciliation reconciliation = await wakeCoordinator.ReconcileAfterDrainAsync(durableClient, ct);

                string wakeReport = JsonSerializer.Serialize(new
                {
                    operation = "wake",
                    processId = Environment.ProcessId,
                    drainSeconds,
                    reconciliation
                });

                yield return new AgentResponseUpdate
                {
                    Role = ChatRole.Assistant,
                    Contents = [new TextContent(wakeReport)]
                };
                yield break;
            }

            // Path B: Normal conversational turn routed to the Durable Agent Entity (@dafx-...) in DTS.
            if (session?.GetService(typeof(AgentSessionId)) is AgentSessionId entitySessionId)
            {
                logger.LogInformation(
                    "Dispatching turn to Durable Agent Entity {EntityId} on process PID {ProcessId}.",
                    entitySessionId, Environment.ProcessId);
            }

            // Only forward the new user messages from the current turn; prior history already lives in AgentEntity in DTS.
            IReadOnlyList<ChatMessage> turnMessages = ExtractCurrentTurnMessages(messages);
            AgentResponse response = await this.InnerAgent.RunAsync(turnMessages, session, options: null, ct);
            foreach (AgentResponseUpdate update in response.ToAgentResponseUpdates())
            {
                yield return update;
            }
        }
        finally
        {
            DurableWakeupContext.ClearActiveRequestContext();
            using CancellationTokenSource stopCts = new(TimeSpan.FromSeconds(15));
            try
            {
                // Always disconnect the DTS gRPC worker stream when the turn ends so the container can go idle.
                await workerGate.StopAsync(stopCts.Token);
            }
            finally
            {
                this._turnGate.Release();
            }
        }
    }

    private static IReadOnlyList<ChatMessage> ExtractCurrentTurnMessages(IEnumerable<ChatMessage> messages)
    {
        IReadOnlyList<ChatMessage> list = messages as IReadOnlyList<ChatMessage> ?? messages.ToList();
        for (int i = list.Count - 1; i >= 0; i--)
        {
            if (list[i].Role == ChatRole.Assistant)
            {
                List<ChatMessage> tail = list.Skip(i + 1).ToList();
                return tail.Count > 0 ? tail : list;
            }
        }

        return list;
    }

    private static bool TryParseWakeCommand(
        IEnumerable<ChatMessage> messages,
        int defaultDrainSeconds,
        out int drainSeconds)
    {
        drainSeconds = Math.Clamp(defaultDrainSeconds, 1, 60);
        string? lastUserText = messages.LastOrDefault(m => m.Role == ChatRole.User)?.Text?.Trim();
        if (string.IsNullOrWhiteSpace(lastUserText) || !lastUserText.StartsWith('{'))
        {
            return false;
        }

        try
        {
            using JsonDocument doc = JsonDocument.Parse(lastUserText);
            if (doc.RootElement.ValueKind != JsonValueKind.Object ||
                !doc.RootElement.TryGetProperty("operation", out JsonElement op) ||
                !string.Equals(op.GetString(), "wake", StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }

            if (doc.RootElement.TryGetProperty("drainSeconds", out JsonElement ds) &&
                ds.TryGetInt32(out int parsed))
            {
                drainSeconds = Math.Clamp(parsed, 1, 60);
            }

            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}
