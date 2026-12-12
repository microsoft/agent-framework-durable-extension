// Copyright (c) Microsoft. All rights reserved.

using Microsoft.Agents.AI;
using Microsoft.Agents.AI.DurableTask;
using Microsoft.DurableTask;

namespace FoundryHostedAgent;

public sealed record OrderRequest(
    string OrderId,
    string CustomerName,
    string Scenario,
    int DelaySeconds);

public sealed record OrderResult(
    string OrderId,
    string CustomerName,
    string Scenario,
    string Status,
    string DraftedMessage,
    int StartedOnProcessId,
    int CompletedOnProcessId,
    DateTimeOffset CompletedUtc);

public static class OrderApprovalWorkflow
{
    public const string Name = nameof(OrderApprovalWorkflow);
    public const string DraftingAgentName = "OrderDraftingAgent";

    public static async Task<OrderResult> RunAsync(TaskOrchestrationContext context, OrderRequest input)
    {
        int startedPid = await context.CallActivityAsync<int>("GetProcessId", "before-wait");
        context.SetCustomStatus(new
        {
            phase = "waiting",
            input.OrderId,
            input.CustomerName,
            input.Scenario,
            startedPid
        });

        if (string.Equals(input.Scenario, "approval", StringComparison.OrdinalIgnoreCase))
        {
            bool approved = await context.WaitForExternalEvent<bool>("approval", TimeSpan.FromHours(1));
            if (!approved)
            {
                int rejectedPid = await context.CallActivityAsync<int>("GetProcessId", "rejected");
                context.SetCustomStatus(new { phase = "rejected", input.OrderId, startedPid, rejectedPid });
                return new OrderResult(
                    input.OrderId,
                    input.CustomerName,
                    input.Scenario,
                    "Rejected",
                    $"Order {input.OrderId} for {input.CustomerName} was not approved.",
                    startedPid,
                    rejectedPid,
                    context.CurrentUtcDateTime);
            }
        }
        else
        {
            await context.CreateTimer(
                context.CurrentUtcDateTime.AddSeconds(Math.Max(1, input.DelaySeconds)),
                CancellationToken.None);
        }

        int completedPid = await context.CallActivityAsync<int>("GetProcessId", "after-wait");

        // Invoke the durable LLM agent registered on the worker to draft the customer confirmation.
        DurableAIAgent writer = context.GetAgent(DraftingAgentName);
        AgentSession session = await writer.CreateSessionAsync();
        AgentResponse response = await writer.RunAsync(
            $"Write a short, friendly customer order confirmation (1-2 sentences) for {input.CustomerName} " +
            $"confirming that order {input.OrderId} ({input.Scenario} workflow) has been approved and is ready to ship.",
            session);

        context.SetCustomStatus(new
        {
            phase = "completed",
            input.OrderId,
            startedPid,
            completedPid
        });

        return new OrderResult(
            input.OrderId,
            input.CustomerName,
            input.Scenario,
            "Completed",
            response.Text.Trim(),
            startedPid,
            completedPid,
            context.CurrentUtcDateTime);
    }
}
