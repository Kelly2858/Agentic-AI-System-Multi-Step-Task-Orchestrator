"""
Message type definitions for the agent communication system.
Defines the schema for all messages flowing through Redis queues.
"""

from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Any, Optional
import uuid
import time
import json


class AgentType(str, Enum):
    """Types of specialized agents available in the system."""
    PLANNER = "planner"
    RETRIEVER = "retriever"
    ANALYZER = "analyzer"
    WRITER = "writer"
    SUMMARIZER = "summarizer"


class TaskStatus(str, Enum):
    """Status of a task or step in the pipeline."""
    PENDING = "pending"
    QUEUED = "queued"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    CANCELLED = "cancelled"


class MessageType(str, Enum):
    """Types of messages flowing through the system."""
    TASK_SUBMIT = "task_submit"
    STEP_ASSIGN = "step_assign"
    STEP_RESULT = "step_result"
    STEP_FAILED = "step_failed"
    STATUS_UPDATE = "status_update"
    STREAM_CHUNK = "stream_chunk"
    TASK_COMPLETE = "task_complete"
    BATCH_REQUEST = "batch_request"


@dataclass
class TaskStep:
    """Represents a single step in a multi-step task."""
    step_id: str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    step_number: int = 0
    description: str = ""
    agent_type: str = AgentType.RETRIEVER.value
    input_data: str = ""
    output_data: str = ""
    status: str = TaskStatus.PENDING.value
    dependencies: list[str] = field(default_factory=list)
    retry_count: int = 0
    created_at: float = field(default_factory=time.time)
    completed_at: Optional[float] = None
    error_message: str = ""
    batch_id: Optional[str] = None

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "TaskStep":
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


@dataclass
class TaskMessage:
    """A message flowing through the Redis message queue."""
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    message_type: str = MessageType.TASK_SUBMIT.value
    task_id: str = ""
    step_id: str = ""
    agent_type: str = ""
    payload: dict = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)
    retry_count: int = 0

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, json_str: str) -> "TaskMessage":
        data = json.loads(json_str)
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})

    def to_redis_dict(self) -> dict[str, str]:
        """Convert to flat dict for Redis XADD."""
        return {
            "message_id": self.message_id,
            "message_type": self.message_type,
            "task_id": self.task_id,
            "step_id": self.step_id,
            "agent_type": self.agent_type,
            "payload": json.dumps(self.payload),
            "timestamp": str(self.timestamp),
            "retry_count": str(self.retry_count),
        }

    @classmethod
    def from_redis_dict(cls, data: dict) -> "TaskMessage":
        """Create from flat Redis dict."""
        return cls(
            message_id=data.get("message_id", ""),
            message_type=data.get("message_type", ""),
            task_id=data.get("task_id", ""),
            step_id=data.get("step_id", ""),
            agent_type=data.get("agent_type", ""),
            payload=json.loads(data.get("payload", "{}")),
            timestamp=float(data.get("timestamp", 0)),
            retry_count=int(data.get("retry_count", 0)),
        )


@dataclass
class TaskRequest:
    """Incoming task request from a user."""
    task_id: str = field(default_factory=lambda: str(uuid.uuid4())[:12])
    user_input: str = ""
    created_at: float = field(default_factory=time.time)
    status: str = TaskStatus.PENDING.value
    steps: list[TaskStep] = field(default_factory=list)
    final_output: str = ""
    metadata: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        d = asdict(self)
        return d

    @classmethod
    def from_dict(cls, data: dict) -> "TaskRequest":
        steps_data = data.pop("steps", [])
        obj = cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})
        obj.steps = [TaskStep.from_dict(s) if isinstance(s, dict) else s for s in steps_data]
        return obj


@dataclass
class StreamEvent:
    """An event sent via SSE to the frontend."""
    event_type: str = "status"  # status | chunk | step_complete | error | done
    task_id: str = ""
    step_id: str = ""
    agent_type: str = ""
    data: str = ""
    step_number: int = 0
    total_steps: int = 0
    timestamp: float = field(default_factory=time.time)

    def to_sse(self) -> str:
        """Format as SSE event string."""
        payload = json.dumps(asdict(self))
        return f"event: {self.event_type}\ndata: {payload}\n\n"
