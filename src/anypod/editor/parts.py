"""The loop both editor runs share: one conversation that reads the transcript part by part through ``next_part``.

The first message sends the first part. The model reads each next part by
calling ``next_part``, which returns it as the transcript reads by then, and
after the last part says the transcript has ended. A reply before then is
answered with ``NOT_ENDED``; the reply after it is the run's closing
sentence, and one the provider cut off or filtered fails the run. Pydantic
AI runs the tool calls. Two limits stop a run, keeping what it did: a part
still being worked on after ``PART_REQUEST_LIMIT`` requests, counted from one
``next_part`` to the next, and ``EARLY_REPLY_LIMIT`` replies in a row before
the end. Each request extends the conversation before it, so the provider's
cache serves every earlier part again.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field, replace
import logging
from typing import Any

import pydantic_ai
from pydantic_ai import Agent, AgentRunResult, RunContext, Tool, UsageLimits
from pydantic_ai.models import Model
from pydantic_ai.settings import ModelSettings
from pydantic_ai.tools import ToolDefinition
from pydantic_ai.usage import RunUsage

from ..exceptions import EditorReplyIncompleteError
from ..metrics import MetricEvent, ended_by
from .limits import EARLY_REPLY_LIMIT, PART_REQUEST_LIMIT, Stop
from .prompt import NEXT_PART, NEXT_PART_DESCRIPTION, NEXT_PART_PARAMETERS, NOT_ENDED

logger = logging.getLogger(__name__)

# anypod's logs are its own output; the banner Pydantic AI prints on a first run is not.
pydantic_ai.BANNER_ENABLED = False

TOOL_RETRIES = 3
"""How often a tool call with malformed arguments is sent back to be made again."""

SETTINGS = ModelSettings(max_tokens=32_000, thinking=True, cache=True)
"""Every request of a run sends the whole conversation so far again, so the
provider is asked to cache it; Anthropic caches only when asked."""


@dataclass(frozen=True, slots=True)
class PartsRun:
    """How one run of the loop went.

    Attributes:
        stopped: Why it was stopped; None when it closed.
        note: Its closing sentence; None when it was stopped, or closed
            with no text.
        usage: The requests and tokens it used.
    """

    stopped: Stop | None
    note: str | None
    usage: RunUsage


def _usage_fields(usage: RunUsage, since: RunUsage) -> dict[str, int]:
    """Return what was used between two readings of a run's usage, as an ``editor_part`` metric event's fields."""
    return {
        "requests": usage.requests - since.requests,
        "input_tokens": usage.input_tokens - since.input_tokens,
        "cache_read_tokens": usage.cache_read_tokens - since.cache_read_tokens,
        "cache_write_tokens": usage.cache_write_tokens - since.cache_write_tokens,
        "output_tokens": usage.output_tokens - since.output_tokens,
    }


@dataclass(kw_only=True)
class PartReader(ABC):
    """Where a run is in the transcript, and what it has spent on the part it reads.

    Each run's tools work on a subclass, which says how a part and the end
    read.

    Attributes:
        starts: When each part starts, as ``part_starts`` gives them.
        log_params: The episode, the editor model and the run, for the log.
        sent: How many parts the model has been sent; one more than there
            are once it was told the transcript has ended.
        requests: Requests sent since the last ``next_part``.
        early: Replies in a row before the transcript has ended.
        part_usage: The run's usage when the part being read was sent.
    """

    starts: list[float]
    log_params: dict[str, str]
    sent: int = 1
    requests: int = 0
    early: int = 0
    part_usage: RunUsage = field(default_factory=RunUsage)

    @property
    def parts(self) -> int:
        """How many parts the transcript has."""
        return len(self.starts) - 1

    @property
    def ended(self) -> bool:
        """Whether the model has been told the transcript has ended."""
        return self.sent > self.parts

    @property
    def reading(self) -> tuple[float, float]:
        """The part last sent, from the time its words start at to the time they stop."""
        part = min(self.sent, self.parts)
        return (self.starts[part - 1], self.starts[part])

    @abstractmethod
    async def part(self, part: int) -> str:
        """Write one part, after the first, as the transcript reads now."""

    @abstractmethod
    async def end(self) -> str:
        """Write the reply that says the transcript has ended."""

    def log_part(self, usage: RunUsage, ended: dict[str, Any], stopped: bool) -> None:
        """Log the ``editor_part`` metric event of the part being read, or of the closing."""
        at = {} if self.ended else {"part": self.sent, "parts": self.parts}
        failed = ended.get("outcome") not in ("ok", "interrupted")
        logger.log(
            logging.WARNING if failed else logging.INFO,
            "The editor read a part." if at else "The editor closed.",
            extra={
                **self.log_params,
                **at,
                **_usage_fields(usage, self.part_usage),
                "event": MetricEvent.EDITOR_PART,
                **ended,
                "stopped": stopped,
            },
        )
        self.part_usage = replace(usage)


async def next_part(ctx: RunContext[PartReader]) -> str:
    """Send the next part, or say the transcript has ended; see ``NEXT_PART_DESCRIPTION``.

    Returns:
        The part, or the reply that says the transcript has ended, again
        each time it is asked for after that.
    """
    reader = ctx.deps
    if reader.ended:
        return await reader.end()
    reader.log_part(ctx.usage, {"outcome": "ok"}, stopped=False)
    reader.sent += 1
    reader.requests = 0
    reader.early = 0
    if reader.ended:
        return await reader.end()
    return await reader.part(reader.sent)


async def _next_part_definition(
    ctx: RunContext[PartReader], definition: ToolDefinition
) -> ToolDefinition:
    return replace(
        definition,
        description=NEXT_PART_DESCRIPTION,
        parameters_json_schema=NEXT_PART_PARAMETERS,
    )


NEXT_PART_TOOL: Tool[Any] = Tool(
    next_part,
    name=NEXT_PART,
    max_retries=TOOL_RETRIES,
    sequential=True,
    prepare=_next_part_definition,
)
"""``next_part``, as both runs offer it."""


async def read_in_parts[R: PartReader](
    agent: Agent[R, str],
    reader: R,
    instructions: str,
    first_message: str,
    model: Model,
) -> PartsRun:
    """Run one conversation over the transcript, part by part, until it closes or is stopped.

    Args:
        agent: The run's agent, with ``NEXT_PART_TOOL`` among its tools.
        reader: What its tools work on, at the first part.
        instructions: The system prompt.
        first_message: The message that starts it, with the first part.
        model: The model to run on.

    Returns:
        How the run went.

    Raises:
        EditorReplyIncompleteError: If the closing reply was cut off or filtered.
        Exception: Whatever the model's provider or Pydantic AI raised.
    """
    usage = RunUsage()
    prompt = first_message
    result: AgentRunResult[str] | None = None
    while True:
        stopped: Stop | None = None
        async with agent.iter(
            prompt,
            message_history=None if result is None else result.all_messages(),
            model=model,
            deps=reader,
            instructions=instructions,
            model_settings=SETTINGS,
            usage=usage,
            # The limit is per part (PART_REQUEST_LIMIT); a whole run has none.
            usage_limits=UsageLimits(request_limit=None),
        ) as agent_run:
            try:
                async for node in agent_run:
                    if Agent.is_model_request_node(node):
                        if reader.requests >= PART_REQUEST_LIMIT:
                            stopped = Stop.REQUEST_LIMIT
                            break
                        reader.requests += 1
            except BaseException as e:
                # The requests that were answered are spent all the same.
                _, ended = ended_by(e)
                reader.log_part(usage, ended, stopped=False)
                raise
        if stopped is None and not reader.ended:
            reader.early += 1
            if reader.early >= EARLY_REPLY_LIMIT:
                stopped = Stop.EARLY_REPLIES
        if stopped is not None:
            reader.log_part(usage, {"outcome": "ok"}, stopped=True)
            return PartsRun(stopped=stopped, note=None, usage=usage)
        result = agent_run.result
        assert result is not None
        if not reader.ended:
            prompt = NOT_ENDED
            continue
        reader.log_part(usage, {"outcome": "ok"}, stopped=False)
        finish = result.response.finish_reason
        if finish == "length":
            raise EditorReplyIncompleteError(
                "the model's closing reply was cut off at its length limit"
            )
        if finish == "content_filter":
            raise EditorReplyIncompleteError(
                "the provider's content filter stopped the model's closing reply"
            )
        return PartsRun(stopped=None, note=result.output.strip() or None, usage=usage)
