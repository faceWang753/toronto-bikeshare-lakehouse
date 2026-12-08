"""Run one question through the agent and report what it did and what it cost.

python -m bikeshare.agent.ask "Which station was empty most often?"
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from dataclasses import asdict, dataclass, field

from google.adk.runners import InMemoryRunner
from google.genai import types

from bikeshare.agent.agent import MODEL, build_agent

APP = "bikeshare"

# USD per million tokens. Set these to the current list price of AGENT_MODEL to
# get a cost estimate; left at 0 the report shows tokens only.
PRICE_IN = float(os.environ.get("AGENT_PRICE_IN_PER_M", "0"))
PRICE_OUT = float(os.environ.get("AGENT_PRICE_OUT_PER_M", "0"))


@dataclass
class Turn:
    question: str
    answer: str = ""
    tool_calls: list[dict] = field(default_factory=list)
    tool_errors: int = 0
    model_calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    seconds: float = 0.0
    model: str = MODEL

    @property
    def cost_usd(self) -> float:
        return (self.input_tokens * PRICE_IN + self.output_tokens * PRICE_OUT) / 1_000_000

    def as_dict(self) -> dict:
        return {**asdict(self), "cost_usd": round(self.cost_usd, 6)}


async def ask_async(question: str, model: str | None = None) -> Turn:
    runner = InMemoryRunner(agent=build_agent(model), app_name=APP)
    session = await runner.session_service.create_session(app_name=APP, user_id="cli")
    turn = Turn(question=question, model=model or MODEL)
    started = time.perf_counter()
    message = types.Content(role="user", parts=[types.Part(text=question)])
    async for event in runner.run_async(user_id="cli", session_id=session.id, new_message=message):
        usage = getattr(event, "usage_metadata", None)
        if usage is not None:
            turn.model_calls += 1
            turn.input_tokens += usage.prompt_token_count or 0
            turn.output_tokens += (usage.candidates_token_count or 0) + (
                getattr(usage, "thoughts_token_count", None) or 0
            )
        for call in event.get_function_calls():
            turn.tool_calls.append({"name": call.name, "args": dict(call.args or {})})
        for response in event.get_function_responses():
            if isinstance(response.response, dict) and "error" in response.response:
                turn.tool_errors += 1
        if event.is_final_response() and event.content and event.content.parts:
            parts = [p for p in event.content.parts if not getattr(p, "thought", False)]
            text = "".join(p.text or "" for p in parts)
            if text.strip():
                turn.answer = text.strip()
    turn.seconds = round(time.perf_counter() - started, 2)
    return turn


def ask(question: str, model: str | None = None) -> Turn:
    return asyncio.run(ask_async(question, model))


def main() -> None:
    if len(sys.argv) < 2:
        raise SystemExit('usage: python -m bikeshare.agent.ask "your question"')
    turn = ask(" ".join(sys.argv[1:]))
    print(turn.answer)
    print()
    for call in turn.tool_calls:
        print(f"  tool: {call['name']} {json.dumps(call['args'])[:200]}")
    cost = f", ${turn.cost_usd:.5f}" if PRICE_IN or PRICE_OUT else ""
    print(
        f"  {turn.model}: {turn.model_calls} model calls, {turn.input_tokens} in / "
        f"{turn.output_tokens} out tokens, {turn.seconds}s{cost}"
    )


if __name__ == "__main__":
    main()
