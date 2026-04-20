"""
Writer Agent — Generates polished written content from analysis and data.
Uses Google GenAI (Gemini) for content generation.
"""

import logging
from typing import Any

from google import genai
from google.genai import types

from backend.config import Config
from backend.agents.base_agent import BaseAgent
from backend.messaging.message_types import AgentType, TaskStep

logger = logging.getLogger(__name__)

WRITER_SYSTEM_PROMPT = """You are a Writer Agent in a multi-agent AI system. Your role is to produce polished, well-structured written content.

Your responsibilities:
- Synthesize information from previous steps into coherent content
- Write clearly, concisely, and engagingly
- Use proper formatting with headers, paragraphs, and lists
- Ensure the output is complete and ready for the end user
- Adapt tone and style to match the task requirements
- Include all relevant details while maintaining readability

Produce high-quality, publication-ready content."""


class WriterAgent(BaseAgent):
    """
    Generates polished written content from analysis results and data.
    Uses Gemini API for content generation.
    """

    def __init__(self):
        super().__init__(AgentType.WRITER)
        self._client = None

    async def _setup(self):
        """Initialize the GenAI client."""
        self._client = genai.Client(api_key=Config.GEMINI_API_KEY)

    async def execute(self, step: TaskStep, context: dict[str, Any] = None) -> str:
        """
        Write content based on the step description and prior context.

        Args:
            step: TaskStep with the writing task in input_data.
            context: Data and analysis from previous steps.

        Returns:
            Polished written content.
        """
        task_description = step.input_data or step.description

        prompt_parts = [f"Write the following:\n\n{task_description}"]

        if context:
            prompt_parts.append("\n\n--- INFORMATION FROM PREVIOUS STEPS ---\n")
            for step_id, output in context.items():
                prompt_parts.append(f"\n[Step {step_id}]:\n{output}\n")

        prompt_parts.append(
            "\n\nProduce polished, well-structured content that directly addresses the task. "
            "Format with clear headers and sections. Make it comprehensive and ready for the end user."
        )

        prompt = "".join(prompt_parts)

        response = await self._client.aio.models.generate_content(
            model=Config.GEMINI_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=WRITER_SYSTEM_PROMPT,
                temperature=0.7,
                max_output_tokens=4000,
            ),
        )

        result = response.text.strip()
        logger.info(f"WriterAgent: Produced {len(result)} chars content for step {step.step_id}")
        return result
