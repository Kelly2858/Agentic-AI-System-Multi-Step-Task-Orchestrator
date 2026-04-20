"""
Task Orchestrator — The central brain of the agentic system.
Coordinates task planning, agent dispatch, batch execution, and result streaming.
"""

import asyncio
import json
import logging
import time
from typing import Any, AsyncGenerator

from backend.config import Config
from backend.agents.base_agent import BaseAgent
from backend.agents.planner_agent import PlannerAgent
from backend.agents.retriever_agent import RetrieverAgent
from backend.agents.analyzer_agent import AnalyzerAgent
from backend.agents.writer_agent import WriterAgent
from backend.agents.summarizer_agent import SummarizerAgent
from backend.orchestrator.batch_manager import BatchManager
from backend.orchestrator.retry_manager import RetryManager
from backend.messaging.message_types import (
    AgentType, TaskStep, TaskStatus, TaskRequest,
    TaskMessage, MessageType, StreamEvent,
)
from backend.messaging.redis_queue import message_queue

logger = logging.getLogger(__name__)


class TaskOrchestrator:
    """
    Central orchestrator that coordinates the multi-agent pipeline.

    Flow:
    1. Receive user task
    2. PlannerAgent decomposes it into steps
    3. BatchManager groups independent steps
    4. Agents execute steps (with RetryManager handling failures)
    5. Results are streamed via SSE in real-time
    6. Final output is assembled and returned

    All communication goes through Redis message queues.
    """

    def __init__(self):
        # Agent registry
        self._agents: dict[str, BaseAgent] = {
            AgentType.PLANNER.value: PlannerAgent(),
            AgentType.RETRIEVER.value: RetrieverAgent(),
            AgentType.ANALYZER.value: AnalyzerAgent(),
            AgentType.WRITER.value: WriterAgent(),
            AgentType.SUMMARIZER.value: SummarizerAgent(),
        }

        self.batch_manager = BatchManager()
        self.retry_manager = RetryManager()

        # In-flight task tracking
        self._active_tasks: dict[str, TaskRequest] = {}

    def _get_agent(self, agent_type: str) -> BaseAgent:
        """Get an agent by type string."""
        agent = self._agents.get(agent_type)
        if not agent:
            raise ValueError(f"Unknown agent type: {agent_type}")
        return agent

    async def process_task(
        self, task_request: TaskRequest
    ) -> AsyncGenerator[StreamEvent, None]:
        """
        Process a complete task with streaming output.

        This is the main entry point for task execution.
        Yields StreamEvent objects for real-time frontend updates.

        Args:
            task_request: The incoming task request.

        Yields:
            StreamEvent objects for each stage of processing.
        """
        task_id = task_request.task_id
        self._active_tasks[task_id] = task_request
        start_time = time.time()

        logger.info(f"Orchestrator: Starting task {task_id}: {task_request.user_input[:100]}")

        try:
            # ── Phase 1: Planning ──────────────────────────────────────
            yield StreamEvent(
                event_type="status",
                task_id=task_id,
                data="🧠 Planning task decomposition...",
                agent_type="planner",
            )

            # Publish planning task to Redis
            plan_message = TaskMessage(
                message_type=MessageType.TASK_SUBMIT.value,
                task_id=task_id,
                agent_type=AgentType.PLANNER.value,
                payload={"user_input": task_request.user_input},
            )
            await message_queue.publish_task(plan_message)

            # Execute the planner
            planner = self._get_agent(AgentType.PLANNER.value)
            plan_step = TaskStep(
                description="Decompose user task into steps",
                agent_type=AgentType.PLANNER.value,
                input_data=task_request.user_input,
            )

            plan_step = await planner.run(plan_step)

            if plan_step.status != TaskStatus.COMPLETED.value:
                yield StreamEvent(
                    event_type="error",
                    task_id=task_id,
                    data=f"Planning failed: {plan_step.error_message}",
                )
                return

            # Parse the plan into TaskSteps
            planner_agent: PlannerAgent = planner
            steps = planner_agent.parse_plan(plan_step.output_data)
            task_request.steps = steps

            yield StreamEvent(
                event_type="status",
                task_id=task_id,
                data=f"📋 Task decomposed into {len(steps)} steps",
                total_steps=len(steps),
            )

            # Stream the plan details
            plan_data = json.loads(plan_step.output_data)
            for s in plan_data["steps"]:
                yield StreamEvent(
                    event_type="step_plan",
                    task_id=task_id,
                    data=json.dumps(s),
                    step_number=s["step_number"],
                    total_steps=len(steps),
                    agent_type=s["agent_type"],
                )
            
            await asyncio.sleep(0.3)

            # ── Phase 2: Batching ──────────────────────────────────────
            batches = self.batch_manager.create_batches(steps)

            yield StreamEvent(
                event_type="status",
                task_id=task_id,
                data=f"📦 Created {len(batches)} execution batches",
            )

            # Store task state in Redis
            await message_queue.store_task_state(task_id, task_request.to_dict())

            # ── Phase 3: Execution ─────────────────────────────────────
            step_results: dict[str, str] = {}  # step_id -> output
            completed_steps = 0

            for batch_idx, batch in enumerate(batches):
                yield StreamEvent(
                    event_type="status",
                    task_id=task_id,
                    data=f"⚡ Executing batch {batch_idx + 1}/{len(batches)} ({batch.size} steps in parallel)",
                )

                # Build context from previous step results
                context = dict(step_results) if step_results else None

                # Execute batch with retry logic
                async def execute_step_with_retry(step: TaskStep, ctx: dict):
                    agent = self._get_agent(step.agent_type)

                    async def retry_callback(s, attempt, error):
                        # Publish retry event to Redis
                        retry_msg = TaskMessage(
                            message_type=MessageType.STEP_FAILED.value,
                            task_id=task_id,
                            step_id=s.step_id,
                            agent_type=s.agent_type,
                            payload={"attempt": attempt, "error": error},
                        )
                        await message_queue.publish_result(retry_msg)

                    return await self.retry_manager.execute_with_retry(
                        step=step,
                        execute_fn=lambda s, c: agent.run(s, c),
                        context=ctx,
                        on_retry=retry_callback,
                    )

                batch_results = await self.batch_manager.execute_batch(
                    batch=batch,
                    execute_fn=execute_step_with_retry,
                    context=context,
                )

                # Process batch results
                for step_id, completed_step in batch_results.items():
                    completed_steps += 1

                    if completed_step.status == TaskStatus.COMPLETED.value:
                        step_results[step_id] = completed_step.output_data

                        # Publish result to Redis
                        result_msg = TaskMessage(
                            message_type=MessageType.STEP_RESULT.value,
                            task_id=task_id,
                            step_id=step_id,
                            agent_type=completed_step.agent_type,
                            payload={"output": completed_step.output_data[:500]},
                        )
                        await message_queue.publish_result(result_msg)

                        # Stream step completion to frontend
                        yield StreamEvent(
                            event_type="step_complete",
                            task_id=task_id,
                            step_id=step_id,
                            agent_type=completed_step.agent_type,
                            data=completed_step.output_data,
                            step_number=completed_step.step_number,
                            total_steps=len(steps),
                        )

                    else:
                        yield StreamEvent(
                            event_type="step_error",
                            task_id=task_id,
                            step_id=step_id,
                            agent_type=completed_step.agent_type,
                            data=f"Step failed: {completed_step.error_message}",
                            step_number=completed_step.step_number,
                            total_steps=len(steps),
                        )

            # ── Phase 4: Final Assembly ────────────────────────────────
            yield StreamEvent(
                event_type="status",
                task_id=task_id,
                data="✨ Assembling final output...",
            )

            # The last completed step's output is typically the final result
            final_output = ""
            if step_results:
                # Get the output from the highest step number
                last_step = max(steps, key=lambda s: s.step_number)
                final_output = step_results.get(last_step.step_id, "")

                # If the last step failed, concatenate all successful results
                if not final_output:
                    final_output = "\n\n---\n\n".join(step_results.values())

            task_request.final_output = final_output
            task_request.status = TaskStatus.COMPLETED.value

            # Update state in Redis
            await message_queue.store_task_state(task_id, task_request.to_dict())

            # Publish completion to Redis
            complete_msg = TaskMessage(
                message_type=MessageType.TASK_COMPLETE.value,
                task_id=task_id,
                payload={"output_length": len(final_output)},
            )
            await message_queue.publish_result(complete_msg)

            duration = time.time() - start_time

            yield StreamEvent(
                event_type="done",
                task_id=task_id,
                data=json.dumps({
                    "final_output": final_output,
                    "total_steps": len(steps),
                    "completed_steps": completed_steps,
                    "duration_seconds": round(duration, 2),
                    "batches_used": len(batches),
                    "retry_stats": self.retry_manager.get_stats(),
                    "batch_stats": self.batch_manager.get_stats(),
                }),
            )

            logger.info(
                f"Orchestrator: Task {task_id} completed in {duration:.2f}s "
                f"({completed_steps}/{len(steps)} steps)"
            )

        except Exception as e:
            logger.error(f"Orchestrator: Task {task_id} failed with error: {e}", exc_info=True)
            yield StreamEvent(
                event_type="error",
                task_id=task_id,
                data=f"Task failed: {str(e)}",
            )

        finally:
            # Cleanup
            self._active_tasks.pop(task_id, None)

    def get_active_tasks(self) -> dict:
        """Get information about currently active tasks."""
        return {
            task_id: {
                "user_input": req.user_input[:100],
                "status": req.status,
                "steps": len(req.steps),
                "created_at": req.created_at,
            }
            for task_id, req in self._active_tasks.items()
        }


# Singleton
orchestrator = TaskOrchestrator()
