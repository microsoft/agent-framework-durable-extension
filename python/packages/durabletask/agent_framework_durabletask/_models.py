# Copyright (c) Microsoft. All rights reserved.

"""Data models for Durable Agent Framework.

This module defines the request and response models used by the framework.
"""

from __future__ import annotations

import inspect
import json
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from importlib import import_module
from typing import TYPE_CHECKING, Any, cast

from agent_framework import AgentSession

from ._constants import REQUEST_RESPONSE_FORMAT_TEXT
from ._durable_names import durable_name

if TYPE_CHECKING:  # pragma: no cover - type checking imports only
    from pydantic import BaseModel

_PydanticBaseModel: type[BaseModel] | None

try:
    from pydantic import BaseModel as _RuntimeBaseModel
except ImportError:  # pragma: no cover - optional dependency
    _PydanticBaseModel = None
else:
    _PydanticBaseModel = _RuntimeBaseModel


def serialize_response_format(response_format: type[BaseModel] | None) -> Any:
    """Serialize response format for transport across durable function boundaries."""
    if response_format is None:
        return None

    if _PydanticBaseModel is None:
        raise RuntimeError("pydantic is required to use structured response formats")

    if not inspect.isclass(response_format) or not issubclass(response_format, _PydanticBaseModel):
        raise TypeError("response_format must be a Pydantic BaseModel type")

    return {
        "__response_schema_type__": "pydantic_model",
        "module": response_format.__module__,
        "qualname": response_format.__qualname__,
    }


def _deserialize_response_format(response_format: Any) -> type[BaseModel] | None:
    """Deserialize response format back into actionable type if possible.

    Trust assumption: this helper assumes the wire ``response_format`` descriptor
    comes from a trusted caller with write access to the durable backend
    (first-party callers construct it via ``serialize_response_format``) and is
    not a security boundary against untrusted backend writers. Write access to
    the durable backend (Durable Task Scheduler roles, or the storage account or
    database for bring-your-own providers) must be restricted to trusted
    application components.

    See: https://learn.microsoft.com/agent-framework/hosting/durable-extension#production-security-and-troubleshooting
    and https://learn.microsoft.com/azure/durable-task/durable-functions/durable-functions-serialization-and-persistence#secure-your-task-hub-storage
    """
    if response_format is None:
        return None

    if (
        _PydanticBaseModel is not None
        and inspect.isclass(response_format)
        and issubclass(response_format, _PydanticBaseModel)
    ):
        return response_format

    if not isinstance(response_format, dict):
        return None

    response_dict = cast(dict[str, Any], response_format)

    if response_dict.get("__response_schema_type__") != "pydantic_model":
        return None

    module_name = response_dict.get("module")
    qualname = response_dict.get("qualname")
    if not module_name or not qualname:
        return None

    try:
        module = import_module(module_name)
    except ImportError:  # pragma: no cover - user provided module missing
        return None

    attr: Any = module
    for part in qualname.split("."):
        try:
            attr = getattr(attr, part)
        except AttributeError:  # pragma: no cover - invalid qualname
            return None

    if _PydanticBaseModel is not None and inspect.isclass(attr) and issubclass(attr, _PydanticBaseModel):
        return attr

    return None


@dataclass
class RunRequest:
    """Represents a request to run an agent with a specific message and configuration.

    Attributes:
        message: The message to send to the agent
        request_response_format: The desired response format (e.g., "text" or "json")
        role: The role of the message sender (user, system, or assistant)
        response_format: Optional Pydantic BaseModel type describing the structured response format
        enable_tool_calls: Whether to enable tool calls for this request
        wait_for_response: If True (default), caller will wait for agent response. If False,
                          returns immediately after signaling (fire-and-forget mode)
        correlation_id: Correlation ID for tracking the response to this specific request
        created_at: Optional timestamp when the request was created
        orchestration_id: Optional ID of the orchestration that initiated this request
        options: Optional options dictionary forwarded to the agent
    """

    message: str
    request_response_format: str
    correlation_id: str
    role: str = "user"
    response_format: type[BaseModel] | None = None
    enable_tool_calls: bool = True
    wait_for_response: bool = True
    created_at: datetime | None = None
    orchestration_id: str | None = None
    options: dict[str, Any] = field(default_factory=lambda: {})
    context_messages: list[dict[str, Any]] | None = None
    context_message_ids: list[str] | None = None

    def __init__(
        self,
        message: str,
        correlation_id: str,
        request_response_format: str = REQUEST_RESPONSE_FORMAT_TEXT,
        role: str | None = "user",
        response_format: type[BaseModel] | None = None,
        enable_tool_calls: bool = True,
        wait_for_response: bool = True,
        created_at: datetime | None = None,
        orchestration_id: str | None = None,
        options: dict[str, Any] | None = None,
        context_messages: list[dict[str, Any]] | None = None,
        context_message_ids: list[str] | None = None,
    ) -> None:
        if not isinstance(correlation_id, str) or not correlation_id.strip():
            raise ValueError("correlationId must be a non-empty string.")
        self.message = message
        self.correlation_id = correlation_id
        self.role = self.coerce_role(role)
        self.response_format = response_format
        self.request_response_format = request_response_format
        self.enable_tool_calls = enable_tool_calls
        self.wait_for_response = wait_for_response
        self.created_at = created_at if created_at is not None else datetime.now(tz=timezone.utc)
        self.orchestration_id = orchestration_id
        self.options = options if options is not None else {}
        self.context_messages = context_messages
        self.context_message_ids = context_message_ids
        self.validate_context()

    def validate_context(self) -> None:
        """Check mutable context envelopes before serialization or entity execution."""
        context_messages = self.context_messages
        context_message_ids = self.context_message_ids
        if context_messages is not None and (
            not isinstance(context_messages, list) or any(not isinstance(message, dict) for message in context_messages)
        ):
            raise ValueError("contextMessages must be a list of message objects.")
        if context_messages is not None and any(
            message.get("message_id") is not None and not isinstance(message["message_id"], str)
            for message in context_messages
        ):
            raise ValueError("contextMessages.message_id must be a string or None.")
        if context_message_ids is not None and (
            context_messages is None
            or not isinstance(context_message_ids, list)
            or len(context_message_ids) != len(context_messages)
            or any(not isinstance(identity, str) or not identity.strip() for identity in context_message_ids)
        ):
            raise ValueError(
                "contextMessageIds must contain one non-empty, nonblank occurrence ID per context message."
            )

    @staticmethod
    def coerce_role(value: str | None) -> str:
        """Normalize various role representations into a role string."""
        if isinstance(value, str):
            normalized = value.strip()
            if not normalized:
                return "user"
            return normalized.lower()
        return "user"

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        self.validate_context()
        result: dict[str, Any] = {
            "message": self.message,
            "enable_tool_calls": self.enable_tool_calls,
            "wait_for_response": self.wait_for_response,
            "role": self.role,
            "request_response_format": self.request_response_format,
            "correlationId": self.correlation_id,
            "options": self.options,
        }
        if self.response_format:
            result["response_format"] = serialize_response_format(self.response_format)
        if self.created_at:
            result["created_at"] = self.created_at.isoformat()
        if self.orchestration_id:
            result["orchestrationId"] = self.orchestration_id
        if self.context_messages is not None:
            result["contextMessages"] = self.context_messages
        if self.context_message_ids is not None:
            result["contextMessageIds"] = self.context_message_ids
        return result

    @classmethod
    def from_json(cls, data: str) -> RunRequest:
        """Create RunRequest from JSON string."""
        try:
            dict_data = json.loads(data)
        except json.JSONDecodeError as e:
            raise ValueError("The durable agent state is not valid JSON.") from e

        if not isinstance(dict_data, dict):
            raise ValueError("RunRequest must be a JSON object.")
        return cls.from_dict(cast("dict[str, Any]", dict_data))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RunRequest:
        """Create RunRequest from dictionary.

        Assumes the serialized request envelope originates from a trusted
        caller with write access to the durable backend; ``response_format``
        deserialization does not enforce a trust boundary against untrusted
        backend writers.
        See: https://learn.microsoft.com/agent-framework/hosting/durable-extension#production-security-and-troubleshooting
        """
        created_at = data.get("created_at")
        if isinstance(created_at, str):
            try:
                created_at = datetime.fromisoformat(created_at)
            except ValueError:
                created_at = None

        correlation_id = data.get("correlationId")
        if not correlation_id:
            raise ValueError("correlationId is required in RunRequest data")

        options = data.get("options")
        raw_context = data.get("contextMessages")
        if raw_context is not None and (
            not isinstance(raw_context, list)
            or any(not isinstance(message, dict) for message in cast("list[Any]", raw_context))
        ):
            raise ValueError("contextMessages must be a list of message objects.")
        context_messages = cast("list[dict[str, Any]] | None", raw_context)

        return cls(
            message=data.get("message", ""),
            correlation_id=correlation_id,
            request_response_format=data.get("request_response_format", REQUEST_RESPONSE_FORMAT_TEXT),
            role=cls.coerce_role(data.get("role")),
            response_format=_deserialize_response_format(data.get("response_format")),
            wait_for_response=data.get("wait_for_response", True),
            enable_tool_calls=data.get("enable_tool_calls", True),
            created_at=created_at,
            orchestration_id=data.get("orchestrationId"),
            options=cast(dict[str, Any], options) if isinstance(options, dict) else {},
            context_messages=context_messages,
            context_message_ids=data.get("contextMessageIds"),
        )


@dataclass
class AgentSessionId:
    """Represents an agent session identifier (name + key)."""

    name: str
    key: str
    entity_version: int = 1

    ENTITY_NAME_PREFIX: str = "dafx-"

    @staticmethod
    def to_entity_name(name: str, *, entity_version: int = 1) -> str:
        """Resolve an explicitly supported address generation without guessing."""
        return durable_name(name, entity_version=entity_version)

    @staticmethod
    def with_random_key(name: str, *, entity_version: int = 1) -> AgentSessionId:
        return AgentSessionId(name=name, key=uuid.uuid4().hex, entity_version=entity_version)

    @property
    def entity_name(self) -> str:
        return self.to_entity_name(self.name, entity_version=self.entity_version)

    def __str__(self) -> str:
        name = self.name if self.entity_version == 1 else self.entity_name
        return f"@{name}@{self.key}"

    def __repr__(self) -> str:
        return f"AgentSessionId(name='{self.name}', key='{self.key}')"

    @staticmethod
    def parse(
        session_id_string: str, agent_name: str | None = None, *, entity_version: int | None = None
    ) -> AgentSessionId:
        """Parses a string representation of an agent session ID.

        Args:
            session_id_string: A string in the form @name@key, or a plain key string
                when agent_name is provided.
            agent_name: Optional agent name to use instead of parsing from the string.
                If provided, only the key portion is extracted from session_id_string
                (for @name@key format) or the entire string is used as the key
                (for plain strings).
            entity_version: Explicit serialized address generation. One preserves
                historical logical names verbatim, including names containing dafx-.
                Omission recognizes versioned external addresses unless the embedded
                name matches the supplied historical logical agent name.

        Returns:
            AgentSessionId instance

        Raises:
            ValueError: If the string format is invalid and agent_name is not provided
        """
        # Check if string is in @name@key format
        if session_id_string.startswith("@") and "@" in session_id_string[1:]:
            parts = session_id_string[1:].split("@", 1)
            name, version = parts[0], 1 if entity_version is None else entity_version
            historical_name = entity_version == 1 or (entity_version is None and agent_name == name)
            match = None if historical_name else re.fullmatch(r"dafx-v([0-9]+)-(.+)", name)
            if match is not None:
                version, name = int(match[1]), match[2]
                AgentSessionId.to_entity_name(name, entity_version=version)
            if entity_version is not None and version != entity_version:
                raise ValueError("Serialized DAFX entity address version does not match its metadata.")
            name = agent_name if agent_name is not None else name
            return AgentSessionId(name=name, key=parts[1], entity_version=version)

        # Plain string format - only valid when agent_name is provided
        if agent_name is not None:
            return AgentSessionId(
                name=agent_name, key=session_id_string, entity_version=1 if entity_version is None else entity_version
            )

        raise ValueError(f"Invalid agent session ID format: {session_id_string}")


class DurableAgentSession(AgentSession):
    """Durable agent session that tracks the owning :class:`AgentSessionId`."""

    _SERIALIZED_SESSION_ID_KEY = "durable_session_id"
    _SERIALIZED_ENTITY_VERSION_KEY = "durable_entity_version"

    def __init__(
        self,
        *,
        durable_session_id: AgentSessionId | None = None,
        session_id: str | None = None,
        service_session_id: str | None = None,
    ) -> None:
        super().__init__(session_id=session_id, service_session_id=service_session_id)
        self.durable_session_id: AgentSessionId | None = durable_session_id

    def to_dict(self) -> dict[str, Any]:
        state = super().to_dict()
        if self.durable_session_id is not None:
            state[self._SERIALIZED_SESSION_ID_KEY] = str(self.durable_session_id)
            if self.durable_session_id.entity_version != 1:
                state[self._SERIALIZED_ENTITY_VERSION_KEY] = self.durable_session_id.entity_version
        return state

    @classmethod
    def from_session_id(
        cls,
        durable_session_id: AgentSessionId,
        *,
        session_id: str | None = None,
        service_session_id: str | None = None,
    ) -> DurableAgentSession:
        """Create a DurableAgentSession from an AgentSessionId."""
        return cls(
            durable_session_id=durable_session_id,
            session_id=session_id,
            service_session_id=service_session_id,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DurableAgentSession:
        """Create a DurableAgentSession from a state dict."""
        data = dict(data)  # defensive copy — avoid mutating caller's dict
        session_id_value = data.pop(cls._SERIALIZED_SESSION_ID_KEY, None)
        entity_version = data.pop(cls._SERIALIZED_ENTITY_VERSION_KEY, 1)
        if type(entity_version) is not int or entity_version not in (1, 2):
            raise ValueError("Unsupported serialized durable_entity_version.")
        session = super().from_dict(data)
        service_session_id = session.service_session_id
        if service_session_id is not None and not isinstance(service_session_id, str):
            raise ValueError("durable sessions require service_session_id to be a string when present")
        durable_session_id: AgentSessionId | None = None
        # We need to create a DurableAgentSession from the base AgentSession
        if session_id_value is not None:
            if not isinstance(session_id_value, str):
                raise ValueError("durable_session_id must be a string when present in serialized state")
            durable_session_id = AgentSessionId.parse(session_id_value, entity_version=entity_version)

        durable_session = cls(
            durable_session_id=durable_session_id,
            session_id=session.session_id,
            service_session_id=service_session_id,
        )
        durable_session.state.update(session.state)
        return durable_session
