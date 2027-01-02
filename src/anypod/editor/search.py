"""Web search for the editor and the spelling reviews, to settle how a name is spelled.

One tool, answered by anypod itself from Parallel's search API, so it is the
same for every model. A server without ``PARALLEL_API_KEY`` has no such tool,
and its prompts do not mention one. A search that fails is told to the
model, which goes on without it, so it never fails a run.
"""

from dataclasses import dataclass, field
import logging
import os
from typing import Any

import httpx
from pydantic import BaseModel
from pydantic_ai import FunctionToolset, Tool

from ..http_client import new_http_client
from ..metrics import MetricEvent, error_field
from ..transcripts.edit import tokens
from .prompt import (
    NO_SEARCH_RESULTS,
    SEARCH_FAILED,
    WEB_SEARCH,
    WEB_SEARCH_DESCRIPTION,
    WEB_SEARCH_PARAMETERS,
    search_objective,
)

logger = logging.getLogger(__name__)

SEARCH_URL = "https://api.parallel.ai/v1/search"

RESULTS = 3
"""The most results a search shows."""

EXCERPT_WORDS = 50
"""The most words shown of each: those that say the most of the query, since every later request of the run sends them again."""


class _Result(BaseModel):
    """One page found."""

    url: str
    title: str | None = None
    excerpts: list[str]


class _Results(BaseModel):
    """What the search API answers."""

    results: list[_Result]


def _excerpt(text: str, query: str) -> str:
    """Cut the stretch of ``EXCERPT_WORDS`` words that says the most different words of a query, the first of them."""
    wanted = set(tokens(query))
    words = text.split()
    said = [wanted.intersection(tokens(word)) for word in words]
    first = max(
        range(max(1, len(words) - EXCERPT_WORDS + 1)),
        key=lambda at: len(set[str]().union(*said[at : at + EXCERPT_WORDS])),
    )
    return " ".join(words[first : first + EXCERPT_WORDS])


def _shown(result: _Result, query: str) -> str:
    """Write one page as the model reads it."""
    title = " ".join((result.title or "Untitled").split())
    return f"- {title} ({result.url}): {_excerpt(' '.join(result.excerpts), query)}"


@dataclass(slots=True)
class WebSearch:
    """The web searches of one run.

    Attributes:
        key: The server's key for the search API.
        log_params: What the run works on, for the log.
        made: How many searches it made, those that failed included.
    """

    key: str = field(repr=False)
    log_params: dict[str, str]
    made: int = 0

    async def web_search(self, query: str) -> str:
        """Search the web; see ``WEB_SEARCH_DESCRIPTION``.

        Returns:
            One line per page, or that the search found nothing or failed.
        """
        self.made += 1
        metric = {**self.log_params, "event": MetricEvent.WEB_SEARCH, "query": query}
        try:
            async with new_http_client() as client:
                response = await client.post(
                    SEARCH_URL,
                    headers={"x-api-key": self.key},
                    json={
                        "objective": search_objective(query),
                        "search_queries": [query],
                        "mode": "fast",
                        "advanced_settings": {"max_results": RESULTS},
                    },
                )
            response.raise_for_status()
            found = _Results.model_validate_json(response.content).results
        except (httpx.HTTPError, ValueError) as e:
            logger.warning(
                "A web search failed; the model goes on without it.",
                extra={**metric, "outcome": "failed", "error": error_field(e)},
            )
            return SEARCH_FAILED
        reply = (
            "\n".join(_shown(r, query) for r in found[:RESULTS]) or NO_SEARCH_RESULTS
        )
        logger.info(
            "The model searched the web.",
            extra={**metric, "outcome": "ok", "reply": reply},
        )
        return reply

    def toolset(self) -> FunctionToolset[Any]:
        """Return the tool, for a run to be given."""
        return FunctionToolset(
            [
                Tool.from_schema(
                    self.web_search,
                    name=WEB_SEARCH,
                    description=WEB_SEARCH_DESCRIPTION,
                    json_schema=WEB_SEARCH_PARAMETERS,
                )
            ]
        )


def web_search(log_params: dict[str, str]) -> WebSearch | None:
    """Return web search for one run, or None on a server without a key for it.

    Args:
        log_params: What the run works on, for the log.
    """
    key = os.environ.get("PARALLEL_API_KEY")
    return WebSearch(key, log_params) if key else None
