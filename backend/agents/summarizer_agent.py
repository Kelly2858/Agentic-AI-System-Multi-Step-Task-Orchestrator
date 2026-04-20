"""
Summarizer Agent — Condenses long content into concise summaries.
Uses Google GenAI (Gemini) for summarization.
"""

import logging
from typing import Any

from google import genai
from google.genai import types

from backend.config import Config
from backend.agents.base_agent import BaseAgent
from backend.messaging.message_types import AgentType, TaskStep

logger = logging.getLogger(__name__)

SUMMARIZER_SYSTEM_PROMPT = """You are a Summarizer Agent in a multi-agent AI system. Your role is to condense long content into clear, concise summaries.

Your responsibilities:
- Extract the most important points from the provided content
- Create concise but comprehensive summaries
- Preserve key details and nuances
- Organize the summary logically
- Ensure nothing critical is lost in condensation

Output a well-structured summary that captures the essence of the input."""


class SummarizerAgent(BaseAgent):
    """
    Condenses long content into concise, well-structured summaries.
    Uses Gemini API for summarization.
    """

    def __init__(self):
        super().__init__(AgentType.SUMMARIZER)
        self._client = None

    async def _setup(self):
        """Initialize the GenAI client."""
        self._client = genai.Client(api_key=Config.GEMINI_API_KEY)

    async def execute(self, step: TaskStep, context: dict[str, Any] = None) -> str:
        """
        Summarize content from prior steps.

        Args:
            step: TaskStep with the summarization task.
            context: Content from previous steps to summarize.

        Returns:
            Concise summary of the content.
        """
        task_description = step.input_data or step.description

        prompt_parts = [f"Summarize the following:\n\n{task_description}"]

        if context:
            prompt_parts.append("\n\n--- CONTENT TO SUMMARIZE ---\n")
            for step_id, output in context.items():
                prompt_parts.append(f"\n[Step {step_id}]:\n{output}\n")

        prompt_parts.append(
            "\n\nProvide a clear, concise summary that captures all key points. "
            "Be thorough but brief."
        )

        prompt = "".join(prompt_parts)

        response = await self._client.aio.models.generate_content(
            model=Config.GEMINI_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=SUMMARIZER_SYSTEM_PROMPT,
                temperature=0.3,
                max_output_tokens=2000,
            ),
        )

        result = response.text.strip()
        logger.info(f"SummarizerAgent: Produced {len(result)} chars summary for step {step.step_id}")
        return result
