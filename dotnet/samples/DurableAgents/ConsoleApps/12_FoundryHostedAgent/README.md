# 12. Durable Agents & Durable Workflows in a Foundry Hosted Agent (Scale-to-Zero Wakeup)

This sample demonstrates how to run **Microsoft Agent Framework Durable Extension** (`Microsoft.Agents.AI.DurableTask`) agents and orchestrations *inside* a **Microsoft Foundry Hosted Agent** container (`Microsoft.Agents.AI.Foundry.Hosting` / `Azure.AI.AgentServer.Responses`) so that both **multi-turn agent conversations** and **long-running durable workflows** survive container scale-to-zero (`status: "idle"`).

> **How does this differ from [`08_FoundryManagedAgent`](../08_FoundryManagedAgent)?**
> - **[`08_FoundryManagedAgent`](../08_FoundryManagedAgent)** runs an *external* Durable Task worker that calls out to a server-managed `FoundryAgent` over the network.
> - **`12_FoundryHostedAgent` (this sample)** runs the Durable Task worker **inside the Foundry Hosted Agent container itself**, exposing the standard Foundry `/responses` protocol while persisting agent state and orchestrations in **Azure Durable Task Scheduler (DTS)**.

---

## TL;DR — What the Durable Extension Adds to Foundry Hosted Agents

Foundry Hosted Agents include a built-in HTTP request/response server (`POST /responses`) and an optional lease-based background task runner (`ResilientBackground = true`) designed to recover an *actively running* HTTP turn if a container crashes mid-flight.

Adding **`Microsoft.Agents.AI.DurableTask` + Azure Durable Task Scheduler (DTS)** inside a Hosted Agent unlocks capabilities that request-scoped or lease-held background turns cannot provide on their own:

| Capability | Foundry Hosted Agent Alone (`POST /responses`) | + Durable Extension (`Microsoft.Agents.AI.DurableTask` & DTS) |
|---|---|---|
| **Multi-turn memory across scale-to-zero** | Local container disk checkpoints are lost when a replica scales to zero unless custom external storage is wired up | `DurableAgentSessionStore` maps Foundry's `conversationId` deterministically to `@dafx-v2-<agentName>@<conversationId>` in DTS—cold-started replicas immediately resume full conversation history |
| **Zero-compute waiting (Timers & HITL approvals)** | Holding a turn open with `background: true` requires a live container and active lease; scaling to zero terminates or suspends the turn | `CreateTimer(...)` and `WaitForExternalEvent(...)` dehydrate orchestration state into DTS at **zero compute cost** while the Hosted Agent scales to zero replicas |
| **Deterministic step replay** | If a container restarts after step 2 of a 5-step flow, steps 1–2 re-execute from scratch | Completed activity calls and `DurableAIAgent` turns are replayed from the DTS history log without re-invoking the LLM or repeating side effects |
| **Multi-agent orchestrations** | Single hosted agent handler per `/responses` endpoint | `TaskOrchestrationContext` coordinates multiple specialized `DurableAIAgent` instances (`context.GetAgent(...)`), fan-out/fan-in, conditional routing, and compensating actions |
| **Per-session actor mailbox & deduplication** | Concurrent requests to the same conversation must be coordinated by the caller | Each `@dafx-v2-<agentName>@<sessionKey>` Durable Entity serializes concurrent turns in FIFO order with built-in TTL (`timeToLive`) |
| **End-to-end observability** | Container logs & Foundry trace view | Full **DTS Dashboard** visibility into orchestration timelines, custom status checkpoints, entity state, and step inputs/outputs |

---

## Architecture: Two Scale-to-Zero Scenarios

When you embed a pull-based DTS worker inside a request-driven Foundry Hosted Agent container, two platform lifecycles meet:
1. **Foundry Hosted Agents** are request-driven (`POST /responses`). When no requests are active, the container scales to zero (`status: "idle"`).
2. **Azure Durable Task Scheduler (DTS)** is pull-dispatched. Durable Agent Entities and Durable Orchestrations execute work items when a worker connects over gRPC.

Depending on your workload, there are **two distinct scale-to-zero scenarios**:

### Scenario 1: Multi-Turn Durable Agent Chat Across Scale-to-Zero (`conversationId` -> `@dafx-v2-*`)

If your Hosted Agent only needs to preserve **multi-turn conversation state** across container scale-to-zero (without background timers or out-of-band external events firing while idle), **no wakeup reminder is required**:

- Foundry passes `conversationId` on each `/responses` request.
- [`DurableAgentSessionStore`](Wakeup/DurableWakeupExtensions.cs) maps `conversationId` deterministically to `new AgentSessionId(agentName, conversationId)` (`@dafx-v2-<agentName>@<conversationId>` in DTS) instead of writing local `.checkpoints` files to ephemeral container disk.
- When the container scales to zero and a brand-new container replica cold-starts later, the next turn with the same `conversationId` resolves to the exact same Durable Entity in DTS and resumes with full conversation history.

### Scenario 2: Durable Workflows with Timers (`CreateTimer`) & External Events (`WaitForExternalEvent`) Across Scale-to-Zero

If your Hosted Agent starts **Durable Orchestrations** that wait on durable timers or out-of-band external events (such as human approvals) that mature **while the container is scaled to zero**, three components in [`Wakeup/`](Wakeup/) bridge the lifecycle gap:

```text
User / Approver               Foundry Hosted Agent Container                      Azure Durable Task Scheduler (DTS)
───────────────               ──────────────────────────────                      ──────────────────────────────────
1. POST /responses ─────────► DurableWakeupAgent opens DurableWorkerGate ───────► @dafx-v2-order-assistant@<convId>
   "Start order ORD-2001"     StartOrderWorkflowAsync tool schedules workflow ──► OrderApprovalWorkflow (ORD-2001)
                              WakeCoordinator updates @wakeup-coordinator@hub ──► @wakeup-coordinator@hub Entity
                              FoundryNativeReminder calls schedule_reminder
   ◄───────────────────────── Turn completes; DurableWorkerGate closes gRPC stream
                              (Container scales to zero: status = "idle")

                              ... Timer expires or out-of-band approval arrives in DTS while container is at 0 replicas ...

2. Foundry Native Reminder ─► POST /responses {"operation":"wake","drainSeconds":25}
   (ConversationId: null)     DurableWakeupAgent opens DurableWorkerGate (25s) ─► DTS pushes ALL ready timers, approvals,
                                                                                  and @dafx-v2-OrderDraftingAgent turns
                              WakeCoordinator.ReconcileAfterDrainAsync ─────────► Prunes completed workflows; re-arms if
                                                                                  any remain Running, or clears schedule
                              DurableWorkerGate closes gRPC stream (scales back to zero)
```

1. **Per-Turn Worker Gate ([`Wakeup/DurableWorkerGate.cs`](Wakeup/DurableWorkerGate.cs)):**
   `ConfigureDurableAgents(...)` normally starts a background `IHostedService` (`DurableTaskWorker`) that holds an open gRPC stream for the lifetime of the process. `.WithDurableWakeups()` replaces that always-on service with `DurableWorkerGate`, which connects the DTS worker at the start of an HTTP turn or wake drain and disconnects it in `finally` so idle gRPC streams never block scale-to-zero.
2. **DTS-Native Coalesced Wake Schedule ([`Wakeup/WakeCoordinator.cs`](Wakeup/WakeCoordinator.cs)):**
   A lightweight Durable Entity (`WakeScheduleEntity : TaskEntity<HubWakeSchedule>`, `@wakeup-coordinator@hub`) persists the Task Hub's active waiters directly inside DTS—**zero external Azure Blob Storage required**.
   - **Coalesce (`RegisterWaitAsync`):** Multiple workflows waiting in the same window coalesce onto a single earliest-deadline wake token.
   - **Self-rearm or stop-when-empty (`ReconcileAfterDrainAsync`):** At the end of a wake drain, `WakeCoordinator` inspects all tracked workflows via `DurableTaskClient.GetInstanceAsync`. Completed workflows are pruned; if any remain `Running`, it schedules **one** follow-up reminder, and once `0` remain, it clears `@wakeup-coordinator@hub` so the container scales back to zero and stays at zero.
3. **Why `{"operation":"wake","drainSeconds":25}` Needs No `conversationId` or `instanceId` ([`Wakeup/FoundryNativeReminder.cs`](Wakeup/FoundryNativeReminder.cs)):**
   When Foundry's built-in `schedule_reminder` tool (`reminder_preview` toolbox) fires, the callback arrives on `/responses` in a new session with `ConversationId: null`. Because **DTS is the scheduler** and the Hosted Agent container is a pull worker, simply opening `DurableWorkerGate` for `drainSeconds` lets DTS push **all ready timers, external events, activities, and `@dafx-v2-*` agent calls across every conversation in the Task Hub**.

---

## Project Structure

```text
12_FoundryHostedAgent/
├── 12_FoundryHostedAgent.csproj      # Web SDK project referencing Microsoft.Agents.AI.DurableTask & Foundry.Hosting
├── Program.cs                        # Hosted Durable Agent + workflow tools + .AddFoundryResponses().WithDurableWakeups()
├── OrderWorkflow.cs                  # OrderApprovalWorkflow orchestration + OrderDraftingAgent durable LLM call
├── Wakeup/
│   ├── DurableWakeupExtensions.cs    # Zero-arg .WithDurableWakeups(), DurableWakeupAgent & DurableAgentSessionStore
│   ├── DurableWorkerGate.cs          # Connects/disconnects the embedded DTS gRPC worker per turn or wake drain
│   ├── WakeCoordinator.cs            # @wakeup-coordinator@hub Durable Entity, earliest-deadline coalescing & re-arming
│   └── FoundryNativeReminder.cs      # Invokes Foundry's native schedule_reminder toolbox tool across ExecutionContext
├── azure.yaml                        # Azure Developer CLI (azd ai agent) configuration for Foundry Hosted Agents
├── Dockerfile                        # Multi-stage container build for container-based Hosted Agent deployments
├── Setup-AndDeploy.ps1               # Provisions DTS Task Hub, reminder_preview toolbox, RBAC & deploys via azd
└── Test-Local.ps1                    # Automated local end-to-end test across simulated scale-to-zero process restarts
```

---

## Minimal Consumer Wiring (`Program.cs`)

Register your durable agents and orchestrations using standard `ConfigureDurableAgents(...)`, then chain `.WithDurableWakeups()` onto `.AddFoundryResponses()`:

```csharp
var builder = AgentHost.CreateBuilder(args);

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
await builder.Build().RunAsync();
```

---

## Step-by-Step: Run Locally Against the DTS Emulator

### Prerequisites

1. [.NET 10.0 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
2. [Docker](https://docs.docker.com/get-docker/) (for the Durable Task Scheduler emulator)
3. [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) authenticated (`az login`) with access to a Microsoft Foundry project and model deployment

### 1. Start the Durable Task Scheduler Emulator

```powershell
docker run -d --name dts-emulator -p 8080:8080 -p 8082:8082 mcr.microsoft.com/dts/dts-emulator:latest
```

- gRPC endpoint: `http://localhost:8080`
- DTS Dashboard UI: `http://localhost:8082`

### 2. Configure Your Foundry Endpoint & Model

```powershell
$env:FOUNDRY_PROJECT_ENDPOINT = "https://<your-foundry-resource>.services.ai.azure.com/api/projects/<your-project>"
$env:FOUNDRY_MODEL = "gpt-4.1-mini"
```

### 3. Run the End-to-End Local Scale-to-Zero Test (`Test-Local.ps1`)

`Test-Local.ps1` builds and starts **Host Process #1**, stores conversation memory (`ALPHA-7`) in `@dafx-v2-order-assistant`, starts both a timer workflow (`ORD-LOCAL-1-*`) and an approval workflow (`ORD-LOCAL-2-*`) that coalesce onto a single wake token, **stops Host Process #1 completely** (simulating scale-to-zero while the timer expires), boots **Host Process #2**, sends `{"operation":"wake","drainSeconds":15}`, verifies that the timer workflow completes and re-arms for the pending approval workflow, approves the second workflow, and verifies that `ALPHA-7` is recalled from DTS across the process restart:

```powershell
cd dotnet/samples/DurableAgents/ConsoleApps/12_FoundryHostedAgent
dotnet build
.\Test-Local.ps1
```

You can also inspect any orchestration or Durable Entity in DTS directly via the built-in CLI flags:

```powershell
dotnet run -- --local --inspect ORD-LOCAL-1-abcd
dotnet run -- --local --inspect '@wakeup-coordinator@hub'
dotnet run -- --local --raise-approval ORD-LOCAL-2-abcd
```

---

## Step-by-Step: Deploy to Microsoft Foundry Hosted Agents

### Prerequisites

1. An existing **Microsoft Foundry Project** (`<your-foundry-resource>` / `<your-project>`) with a deployed model (e.g., `gpt-4.1-mini`)
2. An existing **Azure Durable Task Scheduler** resource (`<your-scheduler>`)
3. Azure Developer CLI (`azd`) with the `azd ai agent` extension installed

### 1. Deploy with `Setup-AndDeploy.ps1`

`Setup-AndDeploy.ps1` automates the complete setup and deployment:
1. Ensures the DTS Task Hub (`order-assistant-hub`) exists on your scheduler.
2. Creates the project-scoped native `reminder_preview` (`schedule_reminder`) toolbox on your Foundry project.
3. Initializes and deploys the `order-assistant` Hosted Agent using [`azure.yaml`](azure.yaml) (or [`Dockerfile`](Dockerfile) when using container deployment mode).
4. Grants the Hosted Agent's system-assigned Managed Identity:
   - **Durable Task Data Contributor** on the DTS Task Hub
   - **Azure AI User** and **Cognitive Services OpenAI User** on the Foundry resource and project

```powershell
cd dotnet/samples/DurableAgents/ConsoleApps/12_FoundryHostedAgent

.\Setup-AndDeploy.ps1 `
    -ProjectResourceId "/subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.CognitiveServices/accounts/<your-foundry-resource>/projects/<your-project>" `
    -ProjectEndpoint "https://<your-foundry-resource>.services.ai.azure.com/api/projects/<your-project>" `
    -SchedulerResourceId "/subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.DurableTask/schedulers/<your-scheduler>" `
    -SchedulerEndpoint "https://<your-scheduler>.<region>.durabletask.io" `
    -ModelDeployment "gpt-4.1-mini"
```

### 2. Test Scale-to-Zero & Automatic Wakeup on Azure

```powershell
# 1. Conversation A: Store durable memory ('OMEGA-9') in @dafx-v2-order-assistant@<convId>
#    and start timer workflow ORD-2001 (schedules a wake reminder in @wakeup-coordinator@hub)
azd ai agent invoke order-assistant `
    "Remember that our priority shipping code is OMEGA-9, and start a timer order workflow for order ORD-2001 for Alice with delaySeconds 60 and reminderMinutes 5." `
    --new-session --new-conversation

# 2. Conversation B: Start approval workflow ORD-2002
#    (automatically coalesces onto the active wake token in @wakeup-coordinator@hub)
azd ai agent invoke order-assistant `
    "Start an approval order workflow for order ORD-2002 for Bob with reminderMinutes 5." `
    --new-session --new-conversation

# 3. Allow the Hosted Agent sessions to go idle (azure.yaml sets idleTimeoutSeconds: 180).
#    Optionally raise an out-of-band approval for ORD-2002 directly in DTS while the container is idle:
dotnet run -- --raise-approval ORD-2002

# 4. After the 5-minute Foundry native reminder fires {"operation":"wake","drainSeconds":25},
#    a new container process wakes up, drains both ORD-2001 and ORD-2002 via @dafx-v2-OrderDraftingAgent,
#    and clears @wakeup-coordinator@hub. Re-invoke Conversation A to verify memory & results:
azd ai agent invoke order-assistant `
    "What is our priority shipping code, and what are the status, startedOnProcessId, completedOnProcessId, and final confirmation messages for orders ORD-2001 and ORD-2002?" `
    --conversation-id <conv-id-from-step-1> `
    --session-id <session-id-from-step-1>
```