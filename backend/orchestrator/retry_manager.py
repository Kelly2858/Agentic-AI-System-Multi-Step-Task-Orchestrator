"""
Retry Manager — Implements retry logic with exponential backoff.
Handles transient failures in agent execution gracefully.
"""

import asyncio
import logging
import random
from typing import Any, Callable, Coroutine

from backend.config import Config
from backend.messaging.message_types import TaskStep, TaskStatus

logger = logging.getLogger(__name__)


class RetryManager:
    """
    Manages retry logic for failed agent executions.
    
    Features:
    - Exponential backoff with jitter
    - Configurable max retries
    - Per-step retry tracking
    - Dead letter queue for permanently failed steps
    """

    def __init__(
        self,
        max_retries: int = None,
        base_delay: float = None,
    ):
        self.max_retries = max_retries or Config.MAX_RETRIES
        self.base_delay = base_delay or Config.RETRY_BASE_DELAY
        self._dead_letter_queue: list[TaskStep] = []

    def _calculate_delay(self, attempt: int) -> float:
        """
        Calculate delay using exponential backoff with jitter.
        delay = base_delay * 2^attempt + random jitter
        """
        delay = self.base_delay * (2 ** attempt)
        jitter = random.uniform(0, delay * 0.3)  # Up to 30% jitter
        return delay + jitter

    async def execute_with_retry(
        self,
        step: TaskStep,
        execute_fn: Callable[[TaskStep, dict], Coroutine[Any, Any, TaskStep]],
        context: dict[str, Any] = None,
        on_retry: Callable[[TaskStep, int, str], Coroutine] = None,
    ) -> TaskStep:
        """
        Execute a step with retry logic.

        Args:
            step: The TaskStep to execute.
            execute_fn: The async function to call (agent.run).
            context: Optional context for the agent.
            on_retry: Optional callback when a retry occurs.

        Returns:
            The completed (or permanently failed) TaskStep.
        """
        last_error = ""

        for attempt in range(self.max_retries + 1):
            step.retry_count = attempt

            if attempt > 0:
                delay = self._calculate_delay(attempt - 1)
                logger.warning(
                    f"Retrying step {step.step_id} (attempt {attempt + 1}/{self.max_retries + 1}) "
                    f"after {delay:.1f}s delay. Last error: {last_error}"
                )
                step.status = TaskStatus.RETRYING.value

                if on_retry:
                    await on_retry(step, attempt, last_error)

                await asyncio.sleep(delay)

            # Execute the step
            result_step = await execute_fn(step, context)

            if result_step.status == TaskStatus.COMPLETED.value:
                if attempt > 0:
                    logger.info(
                        f"Step {step.step_id} succeeded after {attempt + 1} attempts"
                    )
                return result_step

            # Step failed — capture error for next retry
            last_error = result_step.error_message
            logger.warning(
                f"Step {step.step_id} failed (attempt {attempt + 1}): {last_error}"
            )

        # All retries exhausted — add to dead letter queue
        step.status = TaskStatus.FAILED.value
        step.error_message = (
            f"Failed after {self.max_retries + 1} attempts. Last error: {last_error}"
        )
        self._dead_letter_queue.append(step)
        logger.error(
            f"Step {step.step_id} permanently failed after {self.max_retries + 1} attempts. "
            f"Added to dead letter queue."
        )

        return step

    @property
    def dead_letter_queue(self) -> list[TaskStep]:
        """Get steps that permanently failed."""
        return self._dead_letter_queue.copy()

    def clear_dead_letters(self):
        """Clear the dead letter queue."""
        self._dead_letter_queue.clear()

    def get_stats(self) -> dict:
        """Get retry statistics."""
        return {
            "max_retries": self.max_retries,
            "base_delay": self.base_delay,
            "dead_letter_count": len(self._dead_letter_queue),
            "dead_letters": [
                {
                    "step_id": s.step_id,
                    "description": s.description[:80],
                    "error": s.error_message,
                    "retry_count": s.retry_count,
                }
                for s in self._dead_letter_queue
            ],
        }
