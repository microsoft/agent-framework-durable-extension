// Copyright (c) Microsoft. All rights reserved.

using Microsoft.DurableTask.Client;
using Microsoft.DurableTask.Client.Entities;
using Microsoft.DurableTask.Entities;

namespace FoundryHostedAgent.Wakeup;

public sealed record WaitEntry(
    string InstanceId,
    string Scenario,
    int CheckIntervalMinutes,
    DateTimeOffset NextDueUtc,
    DateTimeOffset RegisteredUtc);

public sealed record PendingWake(
    DateTimeOffset ScheduledDueUtc,
    string WakeToken,
    int ScheduledMinutes,
    string Mechanism);

public sealed record HubWakeSchedule(
    Dictionary<string, WaitEntry> Waiters,
    PendingWake? Pending,
    string? ScheduleVersion = null);

public sealed record WakeScheduleResult(
    bool Scheduled,
    bool Coalesced,
    string WakeToken,
    int ReminderMinutes,
    DateTimeOffset ScheduledDueUtc,
    int ActiveWaiterCount,
    string Mechanism);

public sealed record WakeReconciliation(
    bool Rearmed,
    int RemainingWaiters,
    int CompletedWaiters,
    DateTimeOffset? NextWakeDueUtc,
    string? WakeToken,
    IReadOnlyList<string> RemainingInstanceIds);

/// <summary>
/// Durable Entity (<c>@wakeup-coordinator@hub</c>) that persists the Task Hub's coalesced wake schedule
/// directly inside Azure Durable Task Scheduler—no external Azure Blob Storage required.
/// </summary>
public sealed class WakeScheduleEntity : TaskEntity<HubWakeSchedule>
{
    public HubWakeSchedule Set(HubWakeSchedule schedule)
    {
        this.State = schedule;
        return this.State;
    }

    public HubWakeSchedule Get() => this.State;

    protected override HubWakeSchedule InitializeState(TaskEntityOperation entityOperation)
        => new(new(StringComparer.OrdinalIgnoreCase), null, null);
}

/// <summary>
/// Coalesces multiple waiting durable workflows across the Task Hub onto a single earliest-deadline
/// Foundry native reminder, persists the schedule in the <c>@wakeup-coordinator@hub</c> Durable Entity
/// inside DTS, re-arms after a wake drain if workflows are still running, and stops scheduling when
/// the hub becomes empty so the container can scale to zero.
/// </summary>
public sealed class WakeCoordinator : IDisposable
{
    public const string EntityName = "wakeup-coordinator";
    public const string EntityKey = "hub";
    public static readonly EntityInstanceId ScheduleEntityId = new(EntityName, EntityKey);

    private static readonly TimeSpan s_minimumSignalDelay = TimeSpan.FromMinutes(1);
    private readonly SemaphoreSlim _mutex = new(1, 1);
    private readonly DurableTaskClient _client;
    private readonly IReminderScheduler _scheduler;
    private readonly int _drainSeconds;
    private readonly ILogger<WakeCoordinator> _logger;
    private HubWakeSchedule? _cachedSchedule;

    internal WakeCoordinator(
        DurableTaskClient client,
        IReminderScheduler scheduler,
        int drainSeconds,
        ILogger<WakeCoordinator> logger)
    {
        this._client = client;
        this._scheduler = scheduler;
        this._drainSeconds = Math.Clamp(drainSeconds, 5, 60);
        this._logger = logger;
    }

    public async Task<WakeScheduleResult> RegisterWaitAsync(
        string instanceId,
        string scenario,
        int reminderMinutes = 20,
        CancellationToken ct = default)
    {
        int interval = Math.Clamp(reminderMinutes, 1, 43200);

        await this._mutex.WaitAsync(ct);
        try
        {
            DateTimeOffset now = DateTimeOffset.UtcNow;
            HubWakeSchedule state = await this.ReadScheduleAsync(ct);

            DateTimeOffset entryDue = now.AddMinutes(interval);
            state.Waiters[instanceId] = new WaitEntry(instanceId, scenario, interval, entryDue, now);

            PendingWake? pending = state.Pending;
            if (pending is not null && pending.ScheduledDueUtc <= now)
            {
                pending = null;
            }

            DateTimeOffset earliestDue = state.Waiters.Values.Min(w => w.NextDueUtc);
            DateTimeOffset minScheduled = now.Add(s_minimumSignalDelay);
            DateTimeOffset targetDue = earliestDue > minScheduled ? earliestDue : minScheduled;

            // Coalesce onto the active PendingWake if it already covers this deadline (within 30s tolerance).
            if (pending is not null && pending.ScheduledDueUtc <= targetDue.AddSeconds(30))
            {
                await this.WriteScheduleAsync(state with { Pending = pending }, ct);

                this._logger.LogInformation(
                    "Coalesced workflow {InstanceId} onto existing wake token {WakeToken} due at {DueUtc} ({Count} active waiters) in {EntityId}.",
                    instanceId, pending.WakeToken, pending.ScheduledDueUtc, state.Waiters.Count, ScheduleEntityId);

                return new WakeScheduleResult(
                    Scheduled: true,
                    Coalesced: true,
                    WakeToken: pending.WakeToken,
                    ReminderMinutes: pending.ScheduledMinutes,
                    ScheduledDueUtc: pending.ScheduledDueUtc,
                    ActiveWaiterCount: state.Waiters.Count,
                    Mechanism: pending.Mechanism);
            }

            int delayMinutes = Math.Clamp((int)Math.Ceiling((targetDue - now).TotalMinutes), 1, 43200);
            string mechanism = await this._scheduler.ScheduleWakeAsync(delayMinutes, this._drainSeconds, ct);
            string token = Guid.NewGuid().ToString("N")[..12];
            DateTimeOffset scheduledDue = now.AddMinutes(delayMinutes);
            PendingWake nextPending = new(scheduledDue, token, delayMinutes, mechanism);

            await this.WriteScheduleAsync(state with { Pending = nextPending }, ct);

            this._logger.LogInformation(
                "Scheduled new hub wake token {WakeToken} for workflow {InstanceId} due at {DueUtc} ({Count} active waiters) in {EntityId}.",
                token, instanceId, scheduledDue, state.Waiters.Count, ScheduleEntityId);

            return new WakeScheduleResult(
                Scheduled: true,
                Coalesced: false,
                WakeToken: token,
                ReminderMinutes: delayMinutes,
                ScheduledDueUtc: scheduledDue,
                ActiveWaiterCount: state.Waiters.Count,
                Mechanism: mechanism);
        }
        finally
        {
            this._mutex.Release();
        }
    }

    public async Task<WakeReconciliation> ReconcileAfterDrainAsync(
        DurableTaskClient client,
        CancellationToken ct = default)
    {
        await this._mutex.WaitAsync(ct);
        try
        {
            DateTimeOffset now = DateTimeOffset.UtcNow;
            HubWakeSchedule state = await this.ReadScheduleAsync(ct);

            if (state.Waiters.Count == 0 && state.Pending is null)
            {
                return new WakeReconciliation(false, 0, 0, null, null, []);
            }

            Dictionary<string, WaitEntry> active = new(StringComparer.OrdinalIgnoreCase);
            int completed = 0;

            foreach ((string id, WaitEntry entry) in state.Waiters)
            {
                OrchestrationMetadata? metadata = await client.GetInstanceAsync(id, getInputsAndOutputs: false, ct);
                bool stillRunning = metadata?.RuntimeStatus is OrchestrationRuntimeStatus.Running
                    or OrchestrationRuntimeStatus.Pending;

                if (!stillRunning)
                {
                    completed++;
                    continue;
                }

                DateTimeOffset nextDue = entry.NextDueUtc <= now
                    ? now.AddMinutes(Math.Max(1, entry.CheckIntervalMinutes))
                    : entry.NextDueUtc;
                active[id] = entry with { NextDueUtc = nextDue };
            }

            if (active.Count == 0)
            {
                await this.WriteScheduleAsync(new HubWakeSchedule(active, null), ct);

                this._logger.LogInformation(
                    "All tracked workflows completed ({CompletedCount} pruned). Cleared {EntityId} so container can scale to zero.",
                    completed, ScheduleEntityId);

                return new WakeReconciliation(false, 0, completed, null, null, []);
            }

            DateTimeOffset earliestDue = active.Values.Min(w => w.NextDueUtc);
            DateTimeOffset minScheduled = now.Add(s_minimumSignalDelay);
            DateTimeOffset targetDue = earliestDue > minScheduled ? earliestDue : minScheduled;
            int delayMinutes = Math.Clamp((int)Math.Ceiling((targetDue - now).TotalMinutes), 1, 43200);

            string mechanism = await this._scheduler.ScheduleWakeAsync(delayMinutes, this._drainSeconds, ct);
            string token = Guid.NewGuid().ToString("N")[..12];
            DateTimeOffset scheduledDue = now.AddMinutes(delayMinutes);
            PendingWake rearmedPending = new(scheduledDue, token, delayMinutes, mechanism);

            await this.WriteScheduleAsync(new HubWakeSchedule(active, rearmedPending), ct);

            string[] remainingIds = [.. active.Keys.OrderBy(k => k, StringComparer.OrdinalIgnoreCase)];
            this._logger.LogInformation(
                "Re-armed hub wake token {WakeToken} in {DelayMinutes}m for {RemainingCount} still-running workflow(s) in {EntityId}: {RemainingIds}.",
                token, delayMinutes, active.Count, ScheduleEntityId, string.Join(", ", remainingIds));

            return new WakeReconciliation(true, active.Count, completed, scheduledDue, token, remainingIds);
        }
        finally
        {
            this._mutex.Release();
        }
    }

    public void Dispose() => this._mutex.Dispose();

    private async Task<HubWakeSchedule> ReadScheduleAsync(CancellationToken ct)
    {
        EntityMetadata<HubWakeSchedule>? entity = await this._client.Entities.GetEntityAsync<HubWakeSchedule>(
            ScheduleEntityId, includeState: true, ct);

        if (entity?.State is { } persisted)
        {
            HubWakeSchedule normalized = new(
                new Dictionary<string, WaitEntry>(persisted.Waiters ?? [], StringComparer.OrdinalIgnoreCase),
                persisted.Pending,
                persisted.ScheduleVersion);
            this._cachedSchedule = normalized;
            return normalized;
        }

        if (this._cachedSchedule is not null)
        {
            return new HubWakeSchedule(
                new Dictionary<string, WaitEntry>(this._cachedSchedule.Waiters, StringComparer.OrdinalIgnoreCase),
                this._cachedSchedule.Pending,
                this._cachedSchedule.ScheduleVersion);
        }

        return new HubWakeSchedule(new(StringComparer.OrdinalIgnoreCase), null, null);
    }

    private async Task WriteScheduleAsync(HubWakeSchedule schedule, CancellationToken ct)
    {
        string version = Guid.NewGuid().ToString("N")[..12];
        HubWakeSchedule versioned = schedule with
        {
            Waiters = new Dictionary<string, WaitEntry>(schedule.Waiters, StringComparer.OrdinalIgnoreCase),
            ScheduleVersion = version
        };

        this._cachedSchedule = versioned;
        await this._client.Entities.SignalEntityAsync(
            ScheduleEntityId,
            nameof(WakeScheduleEntity.Set),
            versioned,
            cancellation: ct);

        // Wait until the embedded worker commits the updated entity state in DTS before the turn closes the worker gate.
        DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(10);
        while (DateTimeOffset.UtcNow < deadline)
        {
            EntityMetadata<HubWakeSchedule>? entity = await this._client.Entities.GetEntityAsync<HubWakeSchedule>(
                ScheduleEntityId, includeState: true, ct);
            if (entity?.State?.ScheduleVersion == version)
            {
                return;
            }

            await Task.Delay(50, ct);
        }
    }
}
