"""
Batch Manager — Groups independent steps for parallel execution.
Implements manual batching logic as required by the specification.
"""

import asyncio
import logging
import time
import uuid
from typing import Any

from backend.config import Config
from backend.messaging.message_types import TaskStep, TaskStatus

logger = logging.getLogger(__name__)


class Batch:
    """Represents a batch of steps that can execute in parallel."""

    def __init__(self, batch_id: str = None):
        self.batch_id = batch_id or str(uuid.uuid4())[:8]
        self.steps: list[TaskStep] = []
        self.created_at = time.time()

    def add_step(self, step: TaskStep):
        """Add a step to this batch."""
        step.batch_id = self.batch_id
        self.steps.append(step)

    @property
    def size(self) -> int:
        return len(self.steps)

    @property
    def is_full(self) -> bool:
        return self.size >= Config.MAX_BATCH_SIZE

    def __repr__(self):
        return f"<Batch {self.batch_id} steps={self.size}>"


class BatchManager:
    """
    Groups independent task steps into batches for parallel execution.

    Manual batching logic:
    1. Analyze step dependencies to find independent groups
    2. Group independent steps into batches respecting MAX_BATCH_SIZE
    3. Execute batches in dependency order
    4. Collect and return results from all batches

    This is manual batching — no framework magic, full control over
    grouping, sizing, and execution order.
    """

    def __init__(self):
        self._batches: list[Batch] = []
        self._execution_log: list[dict] = []

    def create_batches(self, steps: list[TaskStep]) -> list[Batch]:
        """
        Analyze dependencies and group steps into ordered batches.

        Algorithm:
        1. Build a dependency graph
        2. Find steps with no unresolved dependencies (ready steps)
        3. Group ready steps into batches of MAX_BATCH_SIZE
        4. Mark those steps as 'resolved'
        5. Repeat until all steps are batched

        Args:
            steps: List of TaskStep objects with dependencies.

        Returns:
            Ordered list of Batch objects. Batches must execute in order,
            but steps within a batch can execute in parallel.
        """
        self._batches = []
        remaining = {s.step_id: s for s in steps}
        resolved_ids: set[str] = set()
        batch_order = 0

        while remaining:
            # Find steps whose dependencies are all resolved
            ready_steps = []
            for step_id, step in remaining.items():
                deps_met = all(d in resolved_ids for d in step.dependencies)
                if deps_met:
                    ready_steps.append(step)

            if not ready_steps:
                # Circular dependency or broken graph — force remaining into a batch
                logger.warning(
                    f"BatchManager: Possible circular dependency detected. "
                    f"Forcing {len(remaining)} remaining steps into batch."
                )
                ready_steps = list(remaining.values())

            # Split ready steps into batches of MAX_BATCH_SIZE
            for i in range(0, len(ready_steps), Config.MAX_BATCH_SIZE):
                chunk = ready_steps[i : i + Config.MAX_BATCH_SIZE]
                batch = Batch()
                for step in chunk:
                    batch.add_step(step)
                self._batches.append(batch)

                logger.info(
                    f"BatchManager: Created batch {batch.batch_id} "
                    f"(order={batch_order}, steps={batch.size}): "
                    f"{[s.step_id for s in chunk]}"
                )
                batch_order += 1

            # Mark ready steps as resolved and remove from remaining
            for step in ready_steps:
                resolved_ids.add(step.step_id)
                del remaining[step.step_id]

        logger.info(
            f"BatchManager: Created {len(self._batches)} batches from {len(steps)} steps"
        )
        return self._batches

    async def execute_batch(
        self,
        batch: Batch,
        execute_fn,
        context: dict[str, Any] = None,
    ) -> dict[str, TaskStep]:
        """
        Execute all steps in a batch concurrently.

        Args:
            batch: The Batch to execute.
            execute_fn: Async function (step, context) -> TaskStep.
            context: Shared context from prior batches.

        Returns:
            Dict mapping step_id -> completed TaskStep.
        """
        start_time = time.time()
        logger.info(f"BatchManager: Executing batch {batch.batch_id} ({batch.size} steps)")

        # Launch all steps in the batch concurrently
        tasks = []
        for step in batch.steps:
            task = asyncio.create_task(
                execute_fn(step, context),
                name=f"step-{step.step_id}",
            )
            tasks.append((step.step_id, task))

        # Wait for all to complete
        results = {}
        for step_id, task in tasks:
            try:
                completed_step = await task
                results[step_id] = completed_step
            except Exception as e:
                logger.error(f"BatchManager: Step {step_id} raised exception: {e}")
                # Find the original step and mark it failed
                for s in batch.steps:
                    if s.step_id == step_id:
                        s.status = TaskStatus.FAILED.value
                        s.error_message = str(e)
                        results[step_id] = s
                        break

        duration = time.time() - start_time
        completed = sum(1 for s in results.values() if s.status == TaskStatus.COMPLETED.value)
        failed = sum(1 for s in results.values() if s.status == TaskStatus.FAILED.value)

        self._execution_log.append({
            "batch_id": batch.batch_id,
            "total_steps": batch.size,
            "completed": completed,
            "failed": failed,
            "duration_seconds": round(duration, 2),
        })

        logger.info(
            f"BatchManager: Batch {batch.batch_id} completed in {duration:.2f}s "
            f"(success={completed}, failed={failed})"
        )

        return results

    @property
    def batches(self) -> list[Batch]:
        """Get created batches."""
        return self._batches

    @property
    def execution_log(self) -> list[dict]:
        """Get execution log for all batches."""
        return self._execution_log

    def get_stats(self) -> dict:
        """Get batch execution statistics."""
        return {
            "total_batches": len(self._batches),
            "execution_log": self._execution_log,
            "total_duration": sum(
                log["duration_seconds"] for log in self._execution_log
            ),
        }
