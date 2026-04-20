"""
Abstract base agent class.
All specialized agents inherit from this class and implement the `execute` method.
This is a custom agent framework — no black-box agent libraries are used.
"""

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from typing import Any, AsyncGenerator, Optional

from backend.config import Config
from backend.messaging.message_types import (
    AgentType, TaskStep, TaskStatus, StreamEvent
)

logger = logging.getLogger(__name__)


class BaseAgent(ABC):
    """
    Abstract base class for all specialized agents.

    Each agent:
    - Has a clear type identifier
    - Implements async `execute()` for processing
    - Supports streaming partial results via `execute_stream()`
    - Tracks execution metrics (duration, retries)
    """

    def __init__(self, agent_type: AgentType):
        self.agent_type = agent_type
        self.name = f"{agent_type.value.capitalize()}Agent"
        self._is_initialized = False

    async def initialize(self):
        """One-time initialization (e.g., loading models, connecting to services)."""
        if not self._is_initialized:
            await self._setup()
            self._is_initialized = True
            logger.info(f"{self.name} initialized")

    async def _setup(self):
        """Override in subclasses for custom initialization."""
        pass

    @abstractmethod
    async def execute(self, step: TaskStep, context: dict[str, Any] = None) -> str:
        """
        Execute the agent's task for a given step.

        Args:
            step: The TaskStep containing the description and input data.
            context: Optional context from previous steps.

        Returns:
            The result string from this agent's processing.
        """
        pass

    async def execute_stream(
        self, step: TaskStep, context: dict[str, Any] = None
    ) -> AsyncGenerator[str, None]:
        """
        Execute the agent's task with streaming output.
        Default implementation calls execute() and yields the full result.
        Override in subclasses for true streaming.
        """
        result = await self.execute(step, context)
        yield result

    async def run(self, step: TaskStep, context: dict[str, Any] = None) -> TaskStep:
        """
        Run the agent on a step with timing and error handling.
        Returns the updated TaskStep.
        """
        await self.initialize()

        step.status = TaskStatus.PROCESSING.value
        start_time = time.time()

        try:
            logger.info(f"{self.name} processing step {step.step_id}: {step.description[:80]}")

            result = await asyncio.wait_for(
                self.execute(step, context),
                timeout=Config.AGENT_TIMEOUT,
            )

            step.output_data = result
            step.status = TaskStatus.COMPLETED.value
            step.completed_at = time.time()

            duration = time.time() - start_time
            logger.info(
                f"{self.name} completed step {step.step_id} in {duration:.2f}s "
                f"(output: {len(result)} chars)"
            )

        except asyncio.TimeoutError:
            step.status = TaskStatus.FAILED.value
            step.error_message = f"Agent timed out after {Config.AGENT_TIMEOUT}s"
            logger.error(f"{self.name} timed out on step {step.step_id}")

        except Exception as e:
            step.status = TaskStatus.FAILED.value
            step.error_message = str(e)
            logger.error(f"{self.name} failed on step {step.step_id}: {e}")

        return step

    def __repr__(self):
        return f"<{self.name} type={self.agent_type.value}>"
