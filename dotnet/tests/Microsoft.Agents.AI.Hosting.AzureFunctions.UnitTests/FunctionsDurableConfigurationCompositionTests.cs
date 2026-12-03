// Copyright (c) Microsoft. All rights reserved.

using System.Collections;
using System.Reflection;
using Microsoft.Agents.AI.DurableTask;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Builder;
using Microsoft.Azure.Functions.Worker.Core.FunctionMetadata;
using Microsoft.Azure.Functions.Worker.Invocation;
using Microsoft.Azure.Functions.Worker.Middleware;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Microsoft.Agents.AI.Hosting.AzureFunctions.UnitTests;

/// <summary>
/// Tests that <see cref="FunctionsApplicationBuilderExtensions.ConfigureDurableAgents"/> and
/// <see cref="FunctionsApplicationBuilderExtensions.ConfigureDurableWorkflows"/> compose when both are
/// called on the same Functions app, instead of forcing users onto
/// <see cref="FunctionsApplicationBuilderExtensions.ConfigureDurableOptions"/>.
/// </summary>
/// <remarks>
/// Regression coverage for https://github.com/microsoft/agent-framework-durable-extension/issues/27.
/// </remarks>
public sealed class FunctionsDurableConfigurationCompositionTests
{
    /// <summary>
    /// Entry points that must be routed to <see cref="BuiltInFunctionExecutor"/> once both agents and
    /// workflows are configured. Without the built-in executor the generated functions have no
    /// implementation to run.
    /// </summary>
    /// <remarks>
    /// Discovered by reflection rather than listed by hand so that an entry point added to
    /// <see cref="BuiltInFunctions"/> is covered automatically. A new entry point that is not added to the
    /// middleware predicate fails these theories instead of silently going unrouted.
    /// </remarks>
    public static TheoryData<string> BuiltInEntryPointNames() =>
    [
        .. typeof(BuiltInFunctions)
            .GetFields(BindingFlags.NonPublic | BindingFlags.Static)
            .Where(field => field.FieldType == typeof(string)
                && field.Name.EndsWith("FunctionEntryPoint", StringComparison.Ordinal))
            .Select(field => (string)field.GetValue(null)!)
            .OrderBy(entryPoint => entryPoint, StringComparer.Ordinal)
    ];

    [Theory]
    [MemberData(nameof(BuiltInEntryPointNames))]
    public async Task ConfigureDurableAgentsThenWorkflows_RoutesAllBuiltInEntryPointsAsync(string entryPoint)
    {
        FunctionsApplicationBuilder builder = FunctionsApplication.CreateBuilder([]);
        builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("AgentsFirstAgent", "desc")));
        builder.ConfigureDurableWorkflows(workflows => workflows.AddWorkflow(BuildWorkflow("AgentsFirstWorkflow")));

        await AssertRoutedToBuiltInExecutorAsync(builder, entryPoint);
    }

    [Theory]
    [MemberData(nameof(BuiltInEntryPointNames))]
    public async Task ConfigureDurableWorkflowsThenAgents_RoutesAllBuiltInEntryPointsAsync(string entryPoint)
    {
        FunctionsApplicationBuilder builder = FunctionsApplication.CreateBuilder([]);
        builder.ConfigureDurableWorkflows(workflows => workflows.AddWorkflow(BuildWorkflow("WorkflowsFirstWorkflow")));
        builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("WorkflowsFirstAgent", "desc")));

        await AssertRoutedToBuiltInExecutorAsync(builder, entryPoint);
    }

    [Fact]
    public void ConfigureDurableAgentsAndWorkflows_RegistersBuiltInMiddlewareOnce()
    {
        FunctionsApplicationBuilder builder = FunctionsApplication.CreateBuilder([]);
        builder.ConfigureDurableWorkflows(workflows => workflows.AddWorkflow(BuildWorkflow("OnceWorkflow")));
        builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("OnceAgent", "desc")));

        Assert.Equal(1, builder.Services.Count(d => d.ServiceType == typeof(BuiltInFunctionExecutionMiddleware)));
        Assert.Equal(1, builder.Services.Count(d => d.ServiceType == typeof(BuiltInFunctionExecutor)));
    }

    [Fact]
    public void ConfigureDurableAgentsAndWorkflows_RegistersBothMetadataTransformers()
    {
        FunctionsApplicationBuilder builder = FunctionsApplication.CreateBuilder([]);
        builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("TransformerAgent", "desc")));
        builder.ConfigureDurableWorkflows(workflows => workflows.AddWorkflow(BuildWorkflow("TransformerWorkflow")));

        List<Type?> transformers = [.. builder.Services
            .Where(d => d.ServiceType == typeof(IFunctionMetadataTransformer))
            .Select(d => d.ImplementationType)];

        Assert.Contains(typeof(DurableAgentFunctionMetadataTransformer), transformers);
        Assert.Contains(typeof(DurableWorkflowsFunctionMetadataTransformer), transformers);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task MetadataManager_ValidatesCompletedOptionsBeforeMcpFactoryAsync(bool valid, bool reverse)
    {
        FunctionsApplicationBuilder builder = FunctionsApplication.CreateBuilder([]);
        builder.Logging.ClearProviders();
        int callbacks = 0;
        int factories = 0;
        string agentName = $"MetadataAgent-{Guid.NewGuid():N}";
        void ConfigureRetention(DurableAgentsOptions options)
        {
            callbacks++;
            options.HistoryRetentionMode = DurableAgentHistoryRetentionMode.Auto;
            options.HistoryRetentionHighWatermark = 0.6;
            options.AddAIAgentFactory(agentName, _ =>
            {
                factories++;
                return new TestAgent(agentName, "MCP description");
            }, enableHttpTrigger: false, enableMcpToolTrigger: true);
            options.AddAIAgentFactory($"{agentName}-unused",
                _ => throw new InvalidOperationException("Non-MCP factories must not run."),
                enableHttpTrigger: false, enableMcpToolTrigger: false);
        }
        void ConfigureWatermarks(DurableOptions options)
        {
            callbacks++;
            options.Agents.HistoryRetentionLowWatermark = valid ? 0.4 : 0.8;
        }
        if (reverse)
        {
            builder.ConfigureDurableOptions(ConfigureWatermarks);
            builder.ConfigureDurableAgents(ConfigureRetention);
        }
        else
        {
            builder.ConfigureDurableAgents(ConfigureRetention);
            builder.ConfigureDurableOptions(ConfigureWatermarks);
        }
        builder.ConfigureDurableWorkflows(_ => { });
        Assert.Equal(2, callbacks);
        Assert.Equal(0, factories);
        Assert.Contains(builder.Services, service => service.IsKeyedService && Equals(service.ServiceKey, agentName));

        using IHost host = builder.Build();
        string metadataDirectory = Path.Combine(AppContext.BaseDirectory, $"functions-metadata-{Guid.NewGuid():N}");
        Directory.CreateDirectory(metadataDirectory);
        try
        {
            await File.WriteAllTextAsync(Path.Combine(metadataDirectory, "functions.metadata"), "[]", TestContext.Current.CancellationToken);
            async Task<IReadOnlyList<IFunctionMetadata>> GenerateAsync() =>
                await host.Services.GetRequiredService<IFunctionMetadataManager>().GetFunctionMetadataAsync(metadataDirectory);

            if (!valid)
            {
                InvalidOperationException exception = await Assert.ThrowsAsync<InvalidOperationException>(GenerateAsync);
                Assert.Contains("0 < low < high <= 1", exception.Message, StringComparison.Ordinal);
                Assert.Equal(0, factories);
                return;
            }
            IReadOnlyList<IFunctionMetadata> metadata = await GenerateAsync();
            Assert.Equal(1, factories);
            IFunctionMetadata tool = Assert.Single(metadata, function => function.Name == $"mcptool-{agentName}");
            Assert.Contains("MCP description", tool.RawBindings![0], StringComparison.Ordinal);
            Assert.Contains(metadata, function => function.Name == $"dafx-v2-{agentName}");
            Assert.DoesNotContain(metadata, function => function.Name == $"dafx-{agentName}");
            Assert.DoesNotContain(metadata, function => function.Name == $"http-{agentName}");
        }
        finally
        {
            Directory.Delete(metadataDirectory, recursive: true);
        }
    }

    /// <summary>
    /// An agent registered through <c>ConfigureDurableOptions</c> must get the same entry points it would get
    /// from <c>ConfigureDurableAgents</c>. Previously it got none at all, not even the entity trigger, which
    /// left the agent unreachable with no error reported anywhere.
    /// </summary>
    [Fact]
    public void ConfigureDurableOptions_GeneratesSameAgentFunctionsAsConfigureDurableAgents()
    {
        List<string> viaOptions = GenerateFunctionNames(builder =>
            builder.ConfigureDurableOptions(options => options.Agents.AddAIAgent(new TestAgent("ParityOptionsAgent", "desc"))));

        List<string> viaAgents = GenerateFunctionNames(builder =>
            builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("ParityAgentsAgent", "desc"))));

        Assert.Equal(
            viaAgents.Select(name => name.Replace("ParityAgentsAgent", "<agent>", StringComparison.Ordinal)),
            viaOptions.Select(name => name.Replace("ParityOptionsAgent", "<agent>", StringComparison.Ordinal)));

        Assert.Contains("dafx-v2-ParityOptionsAgent", viaOptions);
        Assert.Contains("http-ParityOptionsAgent", viaOptions);
    }

    /// <summary>
    /// An agent that exists only because a workflow references it is an implementation detail of that
    /// workflow, so it must not get its own HTTP endpoint even when the workflow is registered through
    /// <c>ConfigureDurableOptions</c>, which now applies agent defaults.
    /// </summary>
    [Fact]
    public void ConfigureDurableOptions_DoesNotGiveWorkflowRegisteredAgentsAnHttpEndpoint()
    {
        List<string> functions = GenerateFunctionNames(builder =>
            builder.ConfigureDurableOptions(options =>
                options.Workflows.AddWorkflow(BuildAgentWorkflow("ImplicitWorkflow", "ImplicitAgent"))));

        Assert.Contains("dafx-v2-ImplicitAgent", functions);
        Assert.DoesNotContain("dafx-ImplicitAgent", functions);
        Assert.DoesNotContain("http-ImplicitAgent", functions);
    }

    /// <summary>
    /// Promoting a workflow-registered agent with a later explicit registration must generate the agent's own
    /// entry points. The defaults are applied per configuration call, so the call that promotes the agent has to
    /// treat it as newly explicit even though the agent was already in the registry.
    /// </summary>
    [Fact]
    public void ConfigureDurableWorkflowsThenAgents_GivesPromotedAgentItsOwnHttpEndpoint()
    {
        TestAgent agent = new("PromotedFunctionsAgent", "desc");

        List<string> functions = GenerateFunctionNames(builder =>
        {
            builder.ConfigureDurableWorkflows(workflows =>
                workflows.AddWorkflow(BuildAgentWorkflow("PromotedFunctionsWorkflow", agent)));
            builder.ConfigureDurableAgents(agents => agents.AddAIAgent(agent));
        });

        Assert.Contains("dafx-v2-PromotedFunctionsAgent", functions);
        Assert.Contains("http-PromotedFunctionsAgent", functions);
    }

    /// <summary>
    /// A promoted agent is reachable from both the workflow that references it and its own explicit registration,
    /// so both metadata transformers have a reason to emit its entity trigger. The Functions host rejects duplicate
    /// function names, so exactly one of them must win no matter which order the transformers run in.
    /// </summary>
    [Fact]
    public void ConfigureDurableWorkflowsThenAgents_GeneratesPromotedAgentFunctionsExactlyOnce()
    {
        TestAgent agent = new("DedupeWorkflowsFirstAgent", "desc");

        List<string> functions = GenerateFunctionNames(builder =>
        {
            builder.ConfigureDurableWorkflows(workflows =>
                workflows.AddWorkflow(BuildAgentWorkflow("DedupeWorkflowsFirstWorkflow", agent)));
            builder.ConfigureDurableAgents(agents => agents.AddAIAgent(agent));
        });

        Assert.Contains("dafx-v2-DedupeWorkflowsFirstAgent", functions);
        AssertNoDuplicates(functions);
    }

    /// <summary>
    /// The mirror of <see cref="ConfigureDurableWorkflowsThenAgents_GeneratesPromotedAgentFunctionsExactlyOnce"/>,
    /// covering the order in which the agent transformer is registered first.
    /// </summary>
    [Fact]
    public void ConfigureDurableAgentsThenWorkflows_GeneratesSharedAgentFunctionsExactlyOnce()
    {
        TestAgent agent = new("DedupeAgentsFirstAgent", "desc");

        List<string> functions = GenerateFunctionNames(builder =>
        {
            builder.ConfigureDurableAgents(agents => agents.AddAIAgent(agent));
            builder.ConfigureDurableWorkflows(workflows =>
                workflows.AddWorkflow(BuildAgentWorkflow("DedupeAgentsFirstWorkflow", agent)));
        });

        Assert.Contains("dafx-v2-DedupeAgentsFirstAgent", functions);
        AssertNoDuplicates(functions);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConfigureDurableOptions_Phase2ProcessLegacyEntities_EmitsBothV2AndLegacyTriggersWithoutDuplicates(
        bool agentsFirst)
    {
        TestAgent promotedAgent = new("PromotedDualTriggerAgent", "desc");
        TestAgent workflowOnlyAgent = new("WorkflowOnlyDualTriggerAgent", "desc");

        List<string> functions = GenerateFunctionNames(builder =>
        {
            if (agentsFirst)
            {
                builder.ConfigureDurableAgents(agents =>
                {
                    agents.ProcessLegacyEntities = true;
                    agents.AddAIAgent(promotedAgent);
                });
                builder.ConfigureDurableWorkflows(workflows =>
                {
                    workflows.AddWorkflow(BuildAgentWorkflow("DualTriggerWorkflow1", promotedAgent));
                    workflows.AddWorkflow(BuildAgentWorkflow("DualTriggerWorkflow2", workflowOnlyAgent));
                });
            }
            else
            {
                builder.ConfigureDurableWorkflows(workflows =>
                {
                    workflows.AddWorkflow(BuildAgentWorkflow("DualTriggerWorkflow1", promotedAgent));
                    workflows.AddWorkflow(BuildAgentWorkflow("DualTriggerWorkflow2", workflowOnlyAgent));
                });
                builder.ConfigureDurableAgents(agents =>
                {
                    agents.ProcessLegacyEntities = true;
                    agents.AddAIAgent(promotedAgent);
                });
            }
        });

        Assert.Contains("dafx-v2-PromotedDualTriggerAgent", functions);
        Assert.Contains("dafx-PromotedDualTriggerAgent", functions);
        Assert.Contains("http-PromotedDualTriggerAgent", functions);
        Assert.Contains("dafx-v2-WorkflowOnlyDualTriggerAgent", functions);
        Assert.Contains("dafx-WorkflowOnlyDualTriggerAgent", functions);
        Assert.DoesNotContain("http-WorkflowOnlyDualTriggerAgent", functions);
        AssertNoDuplicates(functions);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ConfigureDurableOptions_CrossKindCollisionBetweenWorkflowV2WriterAndAgentWriter_ThrowsInvalidOperationException(
        bool workflowsFirst)
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(() =>
            GenerateFunctionNames(builder =>
            {
                if (workflowsFirst)
                {
                    builder.ConfigureDurableWorkflows(workflows => workflows.AddWorkflow(BuildWorkflow("v2-Writer")));
                    builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("Writer", "desc")));
                }
                else
                {
                    builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("Writer", "desc")));
                    builder.ConfigureDurableWorkflows(workflows => workflows.AddWorkflow(BuildWorkflow("v2-Writer")));
                }
            }));

        Assert.Contains("dafx-v2-Writer", exception.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ConfigureDurableOptions_CrossKindCollisionBetweenActivityV2WriterAndAgentWriter_ThrowsInvalidOperationException(
        bool workflowsFirst)
    {
        Workflow workflow = new WorkflowBuilder(new FunctionExecutor<string>("v2-Writer", (_, _, _) => default))
            .WithName("EditorialWorkflow")
            .Build();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(() =>
            GenerateFunctionNames(builder =>
            {
                if (workflowsFirst)
                {
                    builder.ConfigureDurableWorkflows(workflows => workflows.AddWorkflow(workflow));
                    builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("Writer", "desc")));
                }
                else
                {
                    builder.ConfigureDurableAgents(agents => agents.AddAIAgent(new TestAgent("Writer", "desc")));
                    builder.ConfigureDurableWorkflows(workflows => workflows.AddWorkflow(workflow));
                }
            }));

        Assert.Contains("dafx-v2-Writer", exception.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void MetadataTransformers_DirectCrossKindCollision_ThrowsInsteadOfSilentlyOmittingTrigger(
        bool workflowTransformerFirst)
    {
        FunctionsDurableOptions workflowOptions = new();
        workflowOptions.Workflows.AddWorkflow(BuildWorkflow("v2-Writer"));
        DurableWorkflowsFunctionMetadataTransformer workflowTransformer = new(
            NullLogger<DurableWorkflowsFunctionMetadataTransformer>.Instance,
            workflowOptions);

        Dictionary<string, Func<IServiceProvider, AIAgent>> agents = new(StringComparer.OrdinalIgnoreCase)
        {
            ["Writer"] = _ => new TestAgent("Writer", "desc"),
        };
        DefaultFunctionsAgentOptionsProvider optionsProvider = new(
            new Dictionary<string, FunctionsAgentOptions>(StringComparer.OrdinalIgnoreCase)
            {
                ["Writer"] = new() { HttpTrigger = { IsEnabled = true } },
            });
        using ServiceProvider emptyServices = new ServiceCollection().BuildServiceProvider();
        DurableAgentFunctionMetadataTransformer agentTransformer = new(
            agents,
            NullLogger<DurableAgentFunctionMetadataTransformer>.Instance,
            emptyServices,
            optionsProvider);

        List<IFunctionMetadata> metadata = [];
        if (workflowTransformerFirst)
        {
            workflowTransformer.Transform(metadata);
            InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => agentTransformer.Transform(metadata));
            Assert.Contains("dafx-v2-Writer", ex.Message, StringComparison.OrdinalIgnoreCase);
        }
        else
        {
            agentTransformer.Transform(metadata);
            InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => workflowTransformer.Transform(metadata));
            Assert.Contains("dafx-v2-Writer", ex.Message, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ConfigureDurableWorkflows_StatusEndpointNameCollision_ThrowsInvalidOperationException(bool statusWorkflowFirst)
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(() =>
            GenerateFunctionNames(builder => builder.ConfigureDurableWorkflows(workflows =>
            {
                if (statusWorkflowFirst)
                {
                    workflows.AddWorkflow(BuildWorkflow("orders"), enableStatusEndpoint: true);
                    workflows.AddWorkflow(BuildWorkflow("orders-status"));
                }
                else
                {
                    workflows.AddWorkflow(BuildWorkflow("orders-status"));
                    workflows.AddWorkflow(BuildWorkflow("orders"), enableStatusEndpoint: true);
                }
            })));

        Assert.Contains("'http-orders-status'", exception.Message, StringComparison.Ordinal);
        Assert.Contains("'orders'", exception.Message, StringComparison.Ordinal);
        Assert.Contains("'orders-status'", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ConfigureDurableWorkflows_NamesContainingHttpPrefix_GenerateDistinctFunctions()
    {
        List<string> functionNames = GenerateFunctionNames(builder => builder.ConfigureDurableWorkflows(workflows =>
        {
            workflows.AddWorkflow(BuildWorkflow("orders-http-sync"), enableStatusEndpoint: true, enableMcpToolTrigger: true);
            workflows.AddWorkflow(BuildWorkflow("orders-sync"), enableStatusEndpoint: true, enableMcpToolTrigger: true);
        }));

        AssertNoDuplicates(functionNames);
        Assert.Contains("http-orders-http-sync", functionNames);
        Assert.Contains("http-orders-sync", functionNames);
        Assert.Contains("dafx-orders-http-sync", functionNames);
        Assert.Contains("dafx-orders-sync", functionNames);
    }

    private static void AssertNoDuplicates(List<string> functionNames)
    {
        string[] duplicates = [.. functionNames
            .GroupBy(name => name, StringComparer.OrdinalIgnoreCase)
            .Where(group => group.Count() > 1)
            .Select(group => group.Key)];

        Assert.Empty(duplicates);
    }

    /// <summary>
    /// Runs the registered metadata transformers the way the Functions host would, and returns the names of
    /// the functions they generate.
    /// </summary>
    private static List<string> GenerateFunctionNames(Action<FunctionsApplicationBuilder> configure)
    {
        FunctionsApplicationBuilder builder = FunctionsApplication.CreateBuilder([]);
        configure(builder);

        using ServiceProvider provider = builder.Services.BuildServiceProvider();
        List<IFunctionMetadata> metadata = [];

        foreach (IFunctionMetadataTransformer transformer in provider.GetServices<IFunctionMetadataTransformer>())
        {
            transformer.Transform(metadata);
        }

        return [.. metadata.Select(m => m.Name!)];
    }

    private static async Task AssertRoutedToBuiltInExecutorAsync(FunctionsApplicationBuilder builder, string entryPoint)
    {
        using ServiceProvider provider = builder.Services.BuildServiceProvider();
        FunctionExecutionDelegate pipeline = BuildInvocationPipeline(builder);

        TestInvocationFeatures features = new();
        FunctionContext context = CreateContext(provider, features, entryPoint);

        await pipeline(context);

        IFunctionExecutor? executor = features.Get<IFunctionExecutor>();
        Assert.NotNull(executor);
        Assert.IsType<BuiltInFunctionExecutor>(executor);
    }

    /// <summary>
    /// Builds the middleware pipeline that the Functions host would build. The pipeline is held by the
    /// worker builder that <see cref="FunctionsApplicationBuilder"/> wraps and is not otherwise reachable
    /// before <c>Build()</c>.
    /// </summary>
    private static FunctionExecutionDelegate BuildInvocationPipeline(FunctionsApplicationBuilder builder)
    {
        object workerBuilder = GetFieldValue(
            builder,
            f => typeof(IFunctionsWorkerApplicationBuilder).IsAssignableFrom(f.FieldType));

        object pipelineBuilder = GetFieldValue(
            workerBuilder,
            f => f.FieldType.Name.StartsWith("IInvocationPipelineBuilder", StringComparison.Ordinal));

        MethodInfo build = pipelineBuilder.GetType().GetMethod("Build", Type.EmptyTypes)
            ?? throw new InvalidOperationException("Could not find the invocation pipeline Build method.");

        return (FunctionExecutionDelegate)build.Invoke(pipelineBuilder, null)!;
    }

    private static object GetFieldValue(object instance, Func<FieldInfo, bool> predicate)
    {
        FieldInfo field = Array.Find(
            instance.GetType().GetFields(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public),
            f => predicate(f))
            ?? throw new InvalidOperationException(
                $"Could not locate the expected field on {instance.GetType().FullName}.");

        return field.GetValue(instance)
            ?? throw new InvalidOperationException(
                $"Field '{field.Name}' on {instance.GetType().FullName} was null.");
    }

    private static FunctionContext CreateContext(
        IServiceProvider services,
        IInvocationFeatures features,
        string entryPoint)
    {
        Mock<FunctionDefinition> definition = new();
        definition.SetupGet(d => d.EntryPoint).Returns(entryPoint);
        definition.SetupGet(d => d.Name).Returns("test-function");

        Mock<FunctionContext> context = new();
        context.SetupGet(c => c.InstanceServices).Returns(services);
        context.SetupGet(c => c.FunctionDefinition).Returns(definition.Object);
        context.SetupGet(c => c.Features).Returns(features);

        return context.Object;
    }

    private static Workflow BuildWorkflow(string name) =>
        new WorkflowBuilder(new FunctionExecutor<string>("start", (_, _, _) => default))
            .WithName(name)
            .Build();

    /// <summary>
    /// Builds a workflow that references an agent, so the agent is auto-registered as a side effect of
    /// registering the workflow rather than by an explicit agent registration call.
    /// </summary>
    private static Workflow BuildAgentWorkflow(string workflowName, string agentName) =>
        BuildAgentWorkflow(workflowName, new TestAgent(agentName, "desc"));

    /// <summary>
    /// Builds a workflow that references <paramref name="agent"/>, so the agent is auto-registered as a side
    /// effect of registering the workflow rather than by an explicit agent registration call.
    /// </summary>
    private static Workflow BuildAgentWorkflow(string workflowName, AIAgent agent)
    {
        FunctionExecutor<string> start = new("start", (_, _, _) => default);

        return new WorkflowBuilder(start)
            .WithName(workflowName)
            .AddEdge(start, agent)
            .Build();
    }

    private sealed class TestInvocationFeatures : IInvocationFeatures
    {
        private readonly Dictionary<Type, object> _features = [];

        public T? Get<T>() => this._features.TryGetValue(typeof(T), out object? value) ? (T)value : default;

        public void Set<T>(T instance)
        {
            if (instance is null)
            {
                this._features.Remove(typeof(T));
            }
            else
            {
                this._features[typeof(T)] = instance;
            }
        }

        public IEnumerator<KeyValuePair<Type, object>> GetEnumerator() => this._features.GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => this.GetEnumerator();
    }
}
