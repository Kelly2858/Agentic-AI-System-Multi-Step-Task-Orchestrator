"""
Retriever Agent — Gathers information and generates research content.
Uses Google GenAI (Gemini) for knowledge retrieval.
"""

import logging
from typing import Any

from google import genai
from google.genai import types

from backend.config import Config
from backend.agents.base_agent import BaseAgent
from backend.messaging.message_types import AgentType, TaskStep

logger = logging.getLogger(__name__)

RETRIEVER_SYSTEM_PROMPT = """You are a Retriever Agent in a multi-agent AI system. Your role is to gather information, research topics, and collect relevant data.

Your responsibilities:
- Research and gather comprehensive information on the given topic
- Provide factual, well-structured data
- Include relevant details, examples, and data points
- Organize information clearly with headers and bullet points
- Focus on breadth of coverage while maintaining accuracy

Output your findings as well-organized research notes. Be thorough but concise."""


class RetrieverAgent(BaseAgent):
    """
    Gathers information and research content on specified topics.
    Uses Gemini API for knowledge retrieval.
    """

    def __init__(self):
        super().__init__(AgentType.RETRIEVER)
        self._client = None

    async def _setup(self):
        """Initialize the GenAI client."""
        self._client = genai.Client(api_key=Config.GEMINI_API_KEY)

    async def execute(self, step: TaskStep, context: dict[str, Any] = None) -> str:
        """
        Retrieve information based on the step description.

        Args:
            step: TaskStep with the retrieval query in input_data.
            context: Optional context from previous steps.

        Returns:
            Retrieved information as formatted text.
        """
        query = step.input_data or step.description

        # Build prompt with context from prior steps if available
        prompt_parts = [f"Research and gather information on the following:\n\n{query}"]

        if context:
            prior_results = "\n\n".join(
                f"[Prior Step - {k}]: {v[:500]}" for k, v in context.items()
            )
            prompt_parts.append(
                f"\n\nContext from previous steps:\n{prior_results}"
            )

        prompt_parts.append(
            "\n\nProvide thorough, well-organized research findings."
        )

        prompt = "".join(prompt_parts)

        response = await self._client.aio.models.generate_content(
            model=Config.GEMINI_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=RETRIEVER_SYSTEM_PROMPT,
                temperature=0.4,
                max_output_tokens=3000,
            ),
        )

        result = response.text.strip()
        logger.info(f"RetrieverAgent: Retrieved {len(result)} chars for step {step.step_id}")
        return result
