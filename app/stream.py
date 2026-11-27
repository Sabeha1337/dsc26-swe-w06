"""The streaming core: provider fallback, two deadlines, budget reserve/settle.

Keep `Event` and `explain_stream` exactly as named; the public and hidden tests import them."""
import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import aclosing
from dataclasses import dataclass, field

from app.budget import DailyBudget, actual_cost_usd, estimate_cost_usd
from app.providers import LLMProvider, ProviderError


@dataclass(frozen=True)
class Event:
    kind: str                       # "meta" | "token" | "done" | "error"
    data: dict = field(default_factory=dict)


async def explain_stream(prompt: str, providers: Sequence[LLMProvider], *, tenant: str,
                         budget: DailyBudget, ttft_timeout_s: float, total_timeout_s: float,
                         max_output_tokens: int) -> AsyncIterator[Event]:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + total_timeout_s
    attempted = False
    sent = 0

    for provider in providers:
        if loop.time() >= deadline:
            yield Event("error", {"code": "deadline_exceeded", "partial": sent > 0})
            return

        estimate = estimate_cost_usd(provider, prompt, max_output_tokens)
        if not budget.try_reserve(tenant, estimate):
            continue
        attempted = True

        produced = 0
        settled = False

        def settle() -> None:
            nonlocal settled
            if settled:
                return
            settled = True
            spent = actual_cost_usd(provider, prompt, produced) if produced else 0.0
            budget.settle(tenant, estimate, spent)

        past_deadline = False
        try:
            try:
                async with aclosing(provider.stream(prompt, max_output_tokens)) as stream:
                    wait = min(ttft_timeout_s, deadline - loop.time())
                    first = None
                    if wait <= 0:
                        past_deadline = True
                    else:
                        try:
                            async with asyncio.timeout(wait):
                                first = await anext(stream)
                        except TimeoutError:
                            past_deadline = loop.time() >= deadline
                        except (ProviderError, StopAsyncIteration):
                            first = None

                    if first is not None:
                        produced += 1
                        sent += 1
                        yield Event("meta", {"provider": provider.name})
                        yield Event("token", {"text": first})

                        while True:
                            wait = deadline - loop.time()
                            if wait <= 0:
                                past_deadline = True
                                break
                            try:
                                async with asyncio.timeout(wait):
                                    token = await anext(stream)
                            except StopAsyncIteration:
                                break
                            except TimeoutError:
                                past_deadline = True
                                break
                            except ProviderError:
                                yield Event("error", {"code": "upstream_interrupted",
                                                      "partial": True})
                                return
                            produced += 1
                            sent += 1
                            yield Event("token", {"text": token})

                        if not past_deadline:
                            settle()
                            yield Event("done", {
                                "provider": provider.name,
                                "output_tokens": produced,
                                "cost_usd": actual_cost_usd(provider, prompt, produced),
                            })
                            return
            except ProviderError:
                # provider.stream() itself refused the call, before yielding anything
                pass
        finally:
            settle()

        if past_deadline:
            yield Event("error", {"code": "deadline_exceeded", "partial": sent > 0})
            return

    yield Event("error", {"code": "all_providers_failed" if attempted else "budget_exhausted"})
