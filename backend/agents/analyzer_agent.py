"""
Analyzer Agent — Analyzes data, finds patterns, and produces insights.
Uses Google GenAI (Gemini) for analytical processing.
"""

import logging
from typing import Any

from google import genai
from google.genai import types

from backend.config import Config
from backend.agents.base_agent import BaseAgent
from backend.messaging.message_types import AgentType, TaskStep

logger = logging.getLogger(__name__)

ANALYZER_SYSTEM_PROMPT = """You are an Analyzer Agent in a multi-agent AI system. Your role is to analyze information, find patterns, compare options, and produce actionable insights.

Your responsibilities:
- Analyze provided data and information thoroughly
- Identify key patterns, trends, and relationships
- Evaluate pros and cons when applicable
- Provide clear, data-driven conclusions
- Structure your analysis with clear sections
- Highlight the most important findings

Output your analysis in a clear, structured format with sections and bullet points."""


class AnalyzerAgent(BaseAgent):
    """
    Analyzes data, finds patterns, and produces structured insights.
    Uses Gemini API for analytical processing.
    """

    def __init__(self):
        super().__init__(AgentType.ANALYZER)
        self._client = None

    async def _setup(self):
        """Initialize the GenAI client."""
        self._client = genai.Client(api_key=Config.GEMINI_API_KEY)

    async def execute(self, step: TaskStep, context: dict[str, Any] = None) -> str:
        """
        Analyze data based on the step description and context.

        Args:
            step: TaskStep with the analysis task in input_data.
            context: Data from previous steps to analyze.

        Returns:
            Analysis results as formatted text.
        """
        task_description = step.input_data or step.description

        prompt_parts = [f"Analyze the following:\n\n{task_description}"]

        if context:
            prompt_parts.append("\n\n--- DATA FROM PREVIOUS STEPS ---\n")
            for step_id, output in context.items():
                prompt_parts.append(f"\n[Step {step_id}]:\n{output}\n")

        prompt_parts.append(
            "\n\nProvide a thorough, structured analysis with clear insights and conclusions."
        )

        prompt = "".join(prompt_parts)

        response = await self._client.aio.models.generate_content(
            model=Config.GEMINI_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=ANALYZER_SYSTEM_PROMPT,
                temperature=0.3,
                max_output_tokens=3000,
            ),
        )

        result = response.text.strip()
        logger.info(f"AnalyzerAgent: Produced {len(result)} chars analysis for step {step.step_id}")
        return result
