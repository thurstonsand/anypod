"""A scripted stand-in for the editor's model, for tests of its runs."""

from collections.abc import Awaitable, Callable, Sequence

from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    ModelResponsePart,
    ToolCallPart,
    ToolReturnPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

type Turn = (
    Sequence[ModelResponsePart]
    | ModelResponse
    | Callable[[], Awaitable[Sequence[ModelResponsePart]]]
)


class Script:
    """A model that answers each request with the next turn, recording what it was sent.

    Attributes:
        turns: What to answer, in order; the last one answers every request after it.
        requests: The messages of each request.
        info: The tool definitions and instructions of each request.
    """

    def __init__(self, *turns: Turn) -> None:
        self.turns = turns
        self.requests: list[list[ModelMessage]] = []
        self.info: list[AgentInfo] = []

    async def __call__(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> ModelResponse:
        """Answer one request with the next turn."""
        self.requests.append(list(messages))
        self.info.append(info)
        turn = self.turns[min(len(self.requests), len(self.turns)) - 1]
        if isinstance(turn, ModelResponse):
            return turn
        parts = await turn() if callable(turn) else turn
        return ModelResponse(parts=list(parts))

    @property
    def model(self) -> FunctionModel:
        """The script as a Pydantic AI model."""
        return FunctionModel(self)

    def replies(self, tool: str | None = None) -> list[str]:
        """Every reply the model was sent from one tool, or from every tool but ``next_part``, in order."""
        last = self.requests[-1] if self.requests else []
        return [
            str(part.content)
            for message in last
            if isinstance(message, ModelRequest)
            for part in message.parts
            if isinstance(part, ToolReturnPart)
            and (part.tool_name == tool if tool else part.tool_name != "next_part")
        ]


def next_part() -> ToolCallPart:
    """A call of ``next_part``."""
    return ToolCallPart("next_part", {})
