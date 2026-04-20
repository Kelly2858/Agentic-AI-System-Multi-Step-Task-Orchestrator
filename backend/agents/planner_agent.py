"""
Planner Agent — Decomposes complex user tasks into ordered steps.
Uses Google GenAI (Gemini) to intelligently break down tasks and assign agents.
"""

import json
import logging
from typing import Any

from google import genai
from google.genai import types

from backend.config import Config
from backend.agents.base_agent import BaseAgent
from backend.messaging.message_types import AgentType, TaskStep

logger = logging.getLogger(__name__)

PLANNER_SYSTEM_PROMPT = """You are a Task Planner Agent in a multi-agent AI system. Your job is to decompose a complex user task into a sequence of actionable steps.

Available agents:
- retriever: Gathers information, searches for data, looks up facts
- analyzer: Analyzes data, finds patterns, compares options, evaluates information
- writer: Generates written content, drafts text, creates summaries, composes responses
- summarizer: Condenses long content into concise summaries

Rules:
1. Break the task into 3-6 clear, actionable steps
2. Assign each step to the most appropriate agent type
3. Mark dependencies between steps (which steps must complete before others can start)
4. Steps with no dependencies can run in parallel (batched)
5. Each step should have a clear, specific description of what to do
6. The final step should typically be a writer or summarizer that produces the user-facing output

Output ONLY valid JSON in this exact format:
{
  "steps": [
    {
      "step_number": 1,
      "description": "Clear description of what this step does",
      "agent_type": "retriever",
      "dependencies": []
    },
    {
      "step_number": 2,
      "description": "Analyze the retrieved information to find key patterns",
      "agent_type": "analyzer",
      "dependencies": [1]
    }
  ]
}
"""


class PlannerAgent(BaseAgent):
    """
    Decomposes complex tasks into ordered steps with agent assignments.
    Uses Gemini to intelligently plan task execution.
    """

    def __init__(self):
        super().__init__(AgentType.PLANNER)
        self._client = None

    async def _setup(self):
        """Initialize the GenAI client."""
        self._client = genai.Client(api_key=Config.GEMINI_API_KEY)
        logger.info("PlannerAgent: GenAI client initialized")

    async def execute(self, step: TaskStep, context: dict[str, Any] = None) -> str:
        """
        Plan the task decomposition.

        Args:
            step: TaskStep where input_data contains the user's original task.
            context: Not used for planner.

        Returns:
            JSON string with the planned steps.
        """
        user_task = step.input_data

        prompt = f"""Decompose this user task into steps:

USER TASK: {user_task}

Remember: Output ONLY valid JSON with the steps array. No markdown, no explanation."""

        try:
            response = await self._client.aio.models.generate_content(
                model=Config.GEMINI_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(
                    system_instruction=PLANNER_SYSTEM_PROMPT,
                    temperature=0.3,
                    max_output_tokens=2000,
                ),
            )

            raw_text = response.text.strip()

            # Clean up markdown code fences if present
            if raw_text.startswith("```"):
                lines = raw_text.split("\n")
                raw_text = "\n".join(lines[1:-1]) if lines[-1].strip() == "```" else "\n".join(lines[1:])
                raw_text = raw_text.strip()

            # Validate JSON
            parsed = json.loads(raw_text)
            if "steps" not in parsed:
                raise ValueError("Response missing 'steps' key")

            # Validate agent types
            valid_agents = {"retriever", "analyzer", "writer", "summarizer"}
            for s in parsed["steps"]:
                if s.get("agent_type") not in valid_agents:
                    s["agent_type"] = "writer"  # Default fallback

            logger.info(f"PlannerAgent: Decomposed task into {len(parsed['steps'])} steps")
            return json.dumps(parsed)

        except json.JSONDecodeError as e:
            logger.error(f"PlannerAgent: Invalid JSON response: {e}")
            # Fallback: create a simple 3-step plan
            fallback = {
                "steps": [
                    {
                        "step_number": 1,
                        "description": f"Research and gather information about: {user_task}",
                        "agent_type": "retriever",
                        "dependencies": [],
                    },
                    {
                        "step_number": 2,
                        "description": f"Analyze the gathered information and identify key insights",
                        "agent_type": "analyzer",
                        "dependencies": [1],
                    },
                    {
                        "step_number": 3,
                        "description": f"Write a comprehensive response based on the analysis",
                        "agent_type": "writer",
                        "dependencies": [2],
                    },
                ]
            }
            return json.dumps(fallback)

    def parse_plan(self, plan_json: str) -> list[TaskStep]:
        """
        Convert the JSON plan into TaskStep objects.

        Args:
            plan_json: JSON string from execute().

        Returns:
            List of TaskStep objects ready for execution.
        """
        parsed = json.loads(plan_json)
        steps = []

        step_id_map = {}  # step_number -> step_id

        for s in parsed["steps"]:
            task_step = TaskStep(
                step_number=s["step_number"],
                description=s["description"],
                agent_type=s["agent_type"],
                input_data=s["description"],
            )
            step_id_map[s["step_number"]] = task_step.step_id

            # Convert dependency step numbers to step IDs
            deps = s.get("dependencies", [])
            task_step.dependencies = [
                step_id_map[d] for d in deps if d in step_id_map
            ]

            steps.append(task_step)

        return steps
