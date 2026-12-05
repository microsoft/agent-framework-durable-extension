// Copyright (c) Microsoft. All rights reserved.

using System.Text.Json;
using Microsoft.Agents.AI.Foundry.Hosting;
using Microsoft.Extensions.AI;

namespace FoundryHostedAgent.Wakeup;

public interface IReminderScheduler
{
    Task<string> ScheduleWakeAsync(int delayMinutes, int drainSeconds, CancellationToken ct = default);
}

/// <summary>
/// Invokes Foundry's built-in <c>reminder_preview</c> (<c>schedule_reminder</c>) MCP toolbox tool.
/// When the timer expires, Foundry sends the <c>input</c> JSON (<c>{"operation":"wake","drainSeconds":...}</c>)
/// back to this Hosted Agent's <c>/responses</c> endpoint, waking a container instance if scaled to zero.
/// </summary>
internal sealed class FoundryNativeReminder(FoundryToolboxService toolbox, ILogger<FoundryNativeReminder> logger)
    : IReminderScheduler
{
    public async Task<string> ScheduleWakeAsync(int delayMinutes, int drainSeconds, CancellationToken ct = default)
    {
        AIFunction reminderTool = toolbox.Tools.OfType<AIFunction>()
            .SingleOrDefault(t => t.Name == "schedule_reminder")
            ?? throw new InvalidOperationException(
                "Foundry native 'schedule_reminder' tool was not discovered in the configured toolbox.");

        string wakePayload = JsonSerializer.Serialize(new { operation = "wake", drainSeconds });

        // Execute inside the captured HTTP request ExecutionContext so FoundryToolboxService can read its AsyncLocal call ID.
        object? result = await DurableWakeupContext.RunInRequestContextAsync(
            () => reminderTool.InvokeAsync(new AIFunctionArguments
            {
                ["minutes"] = delayMinutes,
                ["input"] = wakePayload,
                ["identity"] = "creator"
            }, ct).AsTask());

        string raw = JsonSerializer.Serialize(result);
        using JsonDocument doc = JsonDocument.Parse(raw);
        if (doc.RootElement.ValueKind == JsonValueKind.Object &&
            ((doc.RootElement.TryGetProperty("isError", out JsonElement isErr) && isErr.ValueKind == JsonValueKind.True) ||
             doc.RootElement.TryGetProperty("error", out _)))
        {
            throw new InvalidOperationException($"Foundry schedule_reminder returned an error: {raw}");
        }

        logger.LogInformation(
            "Scheduled native Foundry reminder in {Minutes} minute(s) with payload {Payload}.",
            delayMinutes, wakePayload);

        return "Foundry schedule_reminder";
    }
}

internal sealed class LocalReminderScheduler(ILogger<LocalReminderScheduler> logger) : IReminderScheduler
{
    public Task<string> ScheduleWakeAsync(int delayMinutes, int drainSeconds, CancellationToken ct = default)
    {
        logger.LogInformation(
            "[Local mode] Simulated reminder scheduled for {Minutes} minute(s) (drainSeconds={DrainSeconds}).",
            delayMinutes, drainSeconds);
        return Task.FromResult("Local timer (no platform reminder)");
    }
}
