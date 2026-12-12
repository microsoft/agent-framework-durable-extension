# Console App Samples

This directory contains samples for console app hosting of durable agents. These samples use standard I/O (stdin/stdout) for interaction, making them both interactive and scriptable.

- **[01_SingleAgent](01_SingleAgent)**: A sample that demonstrates how to host a single conversational agent in a console app and interact with it via stdin/stdout.
- **[02_AgentOrchestration_Chaining](02_AgentOrchestration_Chaining)**: A sample that demonstrates how to host a single conversational agent in a console app and invoke it using a durable orchestration.
- **[03_AgentOrchestration_Concurrency](03_AgentOrchestration_Concurrency)**: A sample that demonstrates how to host multiple agents in a console app and run them concurrently using a durable orchestration.
- **[04_AgentOrchestration_Conditionals](04_AgentOrchestration_Conditionals)**: A sample that demonstrates how to host multiple agents in a console app and run them sequentially using a durable orchestration with conditionals.
- **[05_AgentOrchestration_HITL](05_AgentOrchestration_HITL)**: A sample that demonstrates how to implement a human-in-the-loop workflow using durable orchestration, including interactive approval prompts.
- **[06_LongRunningTools](06_LongRunningTools)**: A sample that demonstrates how agents can start and interact with durable orchestrations from tool calls to enable long-running tool scenarios.
- **[07_ReliableStreaming](07_ReliableStreaming)**: A sample that demonstrates how to implement reliable streaming for durable agents using Redis Streams, enabling clients to disconnect and reconnect without losing messages.
- **[08_FoundryManagedAgent](08_FoundryManagedAgent)**: Draft/experimental source for binding a server-managed, versioned Microsoft Foundry agent to a stable logical service owner and restoring its opaque service continuation across a host restart. Runtime execution remains gated.
- **[09_CustomHistoryProvider](09_CustomHistoryProvider)**: Draft/experimental JSON-file external history provider with a stable logical key, more than 1 MiB of cumulative history, a bounded model window, and cold-restored external references. Runtime execution remains gated.
- **[10_AutoHistoryRetention](10_AutoHistoryRetention)**: Draft/experimental opt-in transcript-pressure retention sample with protected completion evidence and OpenTelemetry observations. Runtime execution remains gated.
- **[11_GitHubCopilotAgent](11_GitHubCopilotAgent)**: Demonstrates hosting `GitHubCopilotAgent` (`Microsoft.Agents.AI.GitHub.Copilot` / `GitHub.Copilot.SDK`) for concurrent webhook/alert bursts serialized by the Durable Entity mailbox (`Task.WhenAll` on one session without Redis locks), long-running Human-in-the-Loop orchestrations with durable SLA timers that survive full worker shutdown while paused, and Durable Workflows using `DurableAgentHistoryReplayMode.CurrentRequestOnly`.
- **[12_FoundryHostedAgent](12_FoundryHostedAgent)**: Demonstrates running Durable Agents (`@dafx-v2-*` / `AgentEntity`) and Durable Workflows (`TaskOrchestrationContext` + `context.GetAgent(...)`) *inside* a Microsoft Foundry Hosted Agent container (`Microsoft.Agents.AI.Foundry.Hosting`) across scale-to-zero using `.AddFoundryResponses().WithDurableWakeups()`, deterministic `conversationId` session mapping (`DurableAgentSessionStore`), per-turn worker gating (`DurableWorkerGate`), and coalesced hub wake reminders (`@wakeup-coordinator@hub` + Foundry's native `schedule_reminder` toolbox). *(Contrast with [08_FoundryManagedAgent](08_FoundryManagedAgent), which wraps a server-managed `FoundryAgent` inside an external durable worker; `12_FoundryHostedAgent` embeds the Durable Task worker inside the Foundry Hosted Agent container itself.)*

Samples 08 through 10 require schema 2 mailbox state, whose writer remains internal and disabled by
default. They cannot be enabled in mixed-runtime production until Python, the dashboard, pollers, and
all other readers meet the rollout floor.

## Running the Samples

These samples are designed to be run locally in a cloned repository.

### Prerequisites

The following prerequisites are required to run the samples:

- [.NET 10.0 SDK or later](https://dotnet.microsoft.com/download/dotnet)
- [Microsoft Foundry project](https://learn.microsoft.com/azure/foundry/how-to/create-projects) with a deployed model, configured through `FOUNDRY_PROJECT_ENDPOINT` and `FOUNDRY_MODEL` (gpt-5.4-mini or better is recommended)
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) installed and authenticated (`az login`) for RBAC-based authentication
- [Durable Task Scheduler](https://learn.microsoft.com/azure/azure-functions/durable/durable-task-scheduler/develop-with-durable-task-scheduler) (local emulator or Azure-hosted)
- [Docker](https://docs.docker.com/get-docker/) installed if running the Durable Task Scheduler emulator locally
- [Redis](https://redis.io/) (for sample 07 only) - can be run locally using Docker

### Configuring RBAC Permissions for Azure OpenAI

These samples are configured to use the Azure OpenAI service with RBAC permissions to access the model. You'll need to configure the RBAC permissions for the Azure OpenAI service to allow the console app to access the model.

Below is an example of how to configure the RBAC permissions for the Azure OpenAI service to allow the current user to access the model.

Bash (Linux/macOS/WSL):

```bash
az role assignment create \
    --assignee "yourname@contoso.com" \
    --role "Cognitive Services OpenAI User" \
    --scope /subscriptions/<your-subscription-id>/resourceGroups/<your-resource-group-name>/providers/Microsoft.CognitiveServices/accounts/<your-openai-resource-name>
```

PowerShell:

```powershell
az role assignment create `
    --assignee "yourname@contoso.com" `
    --role "Cognitive Services OpenAI User" `
    --scope /subscriptions/<your-subscription-id>/resourceGroups/<your-resource-group-name>/providers/Microsoft.CognitiveServices/accounts/<your-openai-resource-name>
```

More information on how to configure RBAC permissions for Azure OpenAI can be found in the [Azure OpenAI documentation](https://learn.microsoft.com/azure/ai-services/openai/how-to/create-resource?pivots=cli).

### Start Durable Task Scheduler

Most samples use the Durable Task Scheduler (DTS) to support hosted agents and durable orchestrations. DTS also allows you to view the status of orchestrations and their inputs and outputs from a web UI.

To run the Durable Task Scheduler locally, you can use the following `docker` command:

```bash
docker run -d --name dts-emulator -p 8080:8080 -p 8082:8082 mcr.microsoft.com/dts/dts-emulator:latest
```

The DTS dashboard will be available at `http://localhost:8080`.

### Environment Configuration

Each sample reads configuration from environment variables. You'll need to set the following environment variables:

```bash
export FOUNDRY_PROJECT_ENDPOINT="https://your-foundry-resource.services.ai.azure.com/api/projects/default-project"
export FOUNDRY_MODEL="your-deployment-name"
```

### Running the Console Apps

Navigate to the sample directory and run the console app:

```bash
cd dotnet/samples/DurableAgents/ConsoleApps/01_SingleAgent
dotnet run --framework net10.0
```

> [!NOTE]
> The `--framework` option is required to specify the target framework for the console app because the samples are designed to support multiple target frameworks. If you are using a different target framework, you can specify it with the `--framework` option.

The app will prompt you for input via stdin.

### Viewing the sample output

The console app output is displayed directly in the terminal where you ran `dotnet run`. Agent responses are printed to stdout with subtle color coding for better readability.

You can also see the state of agents and orchestrations in the Durable Task Scheduler dashboard at `http://localhost:8082`.
