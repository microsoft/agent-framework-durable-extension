# Release History

## [Unreleased]

- **agent-framework-durabletask**: Require a workflow name before decoding workflow outputs and events ([#202](https://github.com/microsoft/agent-framework-durable-extension/pull/202)).

## v1.0.0

- **agent-framework-durabletask**, **agent-framework-azurefunctions**: General Availability release of `agent-framework-durabletask` and `agent-framework-azurefunctions` `1.0.0`
- **agent-framework-durabletask**: Corrected source typing in state validation, response serialization, history retention, and workflow orchestration so release-build mypy checks run without error suppression ([#170](https://github.com/microsoft/agent-framework-durable-extension/pull/170))
- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Updated transitive security and test dependencies (`certifi`, `mcp`, `pyjwt`, and `oauthlib`) ([#159](https://github.com/microsoft/agent-framework-durable-extension/pull/159), [#167](https://github.com/microsoft/agent-framework-durable-extension/pull/167), [#168](https://github.com/microsoft/agent-framework-durable-extension/pull/168), [#173](https://github.com/microsoft/agent-framework-durable-extension/pull/173))

## v1.0.0b261029

- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Added two-phase in-place entity schema migration (`two_phase` deployment mode, `dafx-v2-` entity and workflow naming, work-item filtering, and `process_legacy_entities` cutover) ([#165](https://github.com/microsoft/agent-framework-durable-extension/pull/165))
- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Added opt-in Azure Blob payload offloading (`azure-blob-payloads` extra) for standalone Durable Task and Azure Functions hosts, including offloaded workflow result reference resolution ([#140](https://github.com/microsoft/agent-framework-durable-extension/pull/140))
- [BREAKING] **agent-framework-azurefunctions**: Migrated `agent-framework-azurefunctions` hosting to `azure-functions-durable` 2.x (Python 3.13+), rejected missing human-in-the-loop targets, and unified Python hosting package validation ([#136](https://github.com/microsoft/agent-framework-durable-extension/pull/136))
- [BREAKING] **agent-framework-durabletask**: Constrained standalone durable agent entity operations to explicit method references ([#135](https://github.com/microsoft/agent-framework-durable-extension/pull/135))
- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Shared the durable agent entity factory and workflow context across standalone and Azure Functions hosts ([#134](https://github.com/microsoft/agent-framework-durable-extension/pull/134))
- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Preferred camelCase names on agent HTTP requests and responses (`sessionId`, `waitForResponse`, `statusCode`, `completionOutcome`) while retaining legacy snake_case aliases ([#103](https://github.com/microsoft/agent-framework-durable-extension/pull/103))
- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Updated `agent-framework-core` dependency floor to `>=1.19.0,<2` ([#116](https://github.com/microsoft/agent-framework-durable-extension/pull/116))
- [BREAKING] **agent-framework-durabletask**, **agent-framework-azurefunctions**: Added durable agent state schema 2.0 support, durable chat history ownership and session persistence, and pressure-based durable history retention ([#123](https://github.com/microsoft/agent-framework-durable-extension/pull/123))

## v1.0.0b260922

- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Aligned workflow selector validation with `agent-framework-core` ([#102](https://github.com/microsoft/agent-framework-durable-extension/pull/102))
- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Restored final beta checkpoint and feature-usage compatibility fixes and raised `agent-framework-core` compatibility floor ([#81](https://github.com/microsoft/agent-framework-durable-extension/pull/81))
- **agent-framework-azurefunctions**: Added synchronous Durable Workflow HTTP invocation options ([#52](https://github.com/microsoft/agent-framework-durable-extension/pull/52))
- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Replaced "thread" with "session" terminology across HTTP and MCP APIs ([#47](https://github.com/microsoft/agent-framework-durable-extension/pull/47))
- **agent-framework-durabletask**, **agent-framework-azurefunctions**: Extracted `agent-framework-durabletask` and `agent-framework-azurefunctions` into `microsoft/agent-framework-durable-extension` ([#21](https://github.com/microsoft/agent-framework-durable-extension/pull/21), [#12](https://github.com/microsoft/agent-framework-durable-extension/pull/12))
