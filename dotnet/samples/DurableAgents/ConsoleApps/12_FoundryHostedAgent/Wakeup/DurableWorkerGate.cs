// Copyright (c) Microsoft. All rights reserved.

using Microsoft.Agents.AI;
using Microsoft.DurableTask;

namespace FoundryHostedAgent.Wakeup;

/// <summary>
/// Starts the embedded Durable Task worker only while a request or wake callback is actively running,
/// and stops it when the turn finishes so open gRPC streams do not prevent Foundry scale-to-zero.
/// </summary>
public sealed class DurableWorkerGate(IReadOnlyList<ServiceDescriptor> durableServiceDescriptors)
    : IHostedService, IDisposable
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IHost? _workerHost;

    /// <summary>
    /// Snapshots all DI registrations added by <c>ConfigureDurableAgents(...)</c> (the DTS worker, client,
    /// orchestrations, activities, and <c>AgentEntity</c> registrations) so we can replay them into a
    /// short-lived child <see cref="IHost"/> each time a turn or wake callback arrives.
    /// </summary>
    internal static IReadOnlyList<ServiceDescriptor> CaptureDurableServiceDescriptors(
        IServiceCollection services,
        IReadOnlyCollection<ServiceDescriptor> removedWorkerHostedDescriptors)
    {
        List<ServiceDescriptor> captured = [];
        foreach (ServiceDescriptor d in services)
        {
            if (IsDurableServiceDescriptor(d))
            {
                captured.Add(d);
            }
        }

        foreach (ServiceDescriptor wh in removedWorkerHostedDescriptors)
        {
            if (!captured.Contains(wh))
            {
                captured.Add(wh);
            }
        }

        return captured;
    }

    private static bool IsDurableServiceDescriptor(ServiceDescriptor d)
    {
        if (d.ServiceType == typeof(AIAgent) && d.IsKeyedService)
        {
            return true;
        }

        string? svcName = d.ServiceType.FullName;
        string? implName = d.ImplementationType?.FullName
            ?? d.ImplementationInstance?.GetType().FullName
            ?? (d.IsKeyedService
                ? d.KeyedImplementationFactory?.Method.DeclaringType?.FullName
                : d.ImplementationFactory?.Method.DeclaringType?.FullName);

        return ContainsDurableNamespace(svcName) || ContainsDurableNamespace(implName);
    }

    private static bool ContainsDurableNamespace(string? fullName)
        => fullName is not null &&
           (fullName.Contains("Microsoft.Agents.AI.DurableTask", StringComparison.Ordinal) ||
            fullName.Contains("Microsoft.DurableTask", StringComparison.Ordinal));

    // Intentionally a no-op at host startup: we do not connect the DTS worker until a request arrives.
    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>
    /// Spins up a child <see cref="IHost"/> running the Durable Task worker for the duration of the active
    /// HTTP turn or wake drain, and registers <see cref="WakeScheduleEntity"/> (<c>@wakeup-coordinator@hub</c>).
    /// </summary>
    public async Task EnsureStartedAsync(CancellationToken ct = default)
    {
        await this._gate.WaitAsync(ct);
        try
        {
            if (this._workerHost is not null)
            {
                return;
            }

            HostApplicationBuilder builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();
            builder.Logging.AddConsole();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.Logging.AddFilter("Microsoft.DurableTask.Agents", LogLevel.Information);
            builder.Logging.AddFilter("FoundryHostedAgent", LogLevel.Information);

            foreach (ServiceDescriptor descriptor in durableServiceDescriptors)
            {
                builder.Services.Add(descriptor);
            }

            builder.Services.Configure<DurableTaskRegistry>(registry =>
                registry.AddEntity<WakeScheduleEntity>(WakeCoordinator.EntityName));

            IHost host = builder.Build();
            try
            {
                await host.StartAsync(ct);
                this._workerHost = host;
            }
            catch
            {
                host.Dispose();
                throw;
            }
        }
        finally
        {
            this._gate.Release();
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        await this._gate.WaitAsync(cancellationToken);
        try
        {
            if (this._workerHost is not null)
            {
                try
                {
                    await this._workerHost.StopAsync(cancellationToken);
                }
                finally
                {
                    this._workerHost.Dispose();
                    this._workerHost = null;
                }
            }
        }
        finally
        {
            this._gate.Release();
        }
    }

    public void Dispose()
    {
        this._workerHost?.Dispose();
        this._gate.Dispose();
    }
}
