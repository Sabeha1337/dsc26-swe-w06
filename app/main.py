"""The HTTP layer around explain_stream.

Keep `StreamSettings` and `create_app` exactly as named; the public and hidden tests import
them."""
from collections.abc import AsyncIterator, Sequence
from contextlib import aclosing
from dataclasses import dataclass
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import BaseModel, ConfigDict, Field

from app.budget import DailyBudget, estimate_cost_usd
from app.providers import LLMProvider, build_prompt
from app.stream import explain_stream


@dataclass
class StreamSettings:
    ttft_timeout_s: float = 2.0
    total_timeout_s: float = 20.0
    max_output_tokens: int = 400


class ExplainBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    clause_text: str = Field(min_length=1, max_length=8000)
    language: Literal["ar", "en"]


class BudgetExhausted(Exception):
    pass


def create_app(providers: Sequence[LLMProvider], budget: DailyBudget,
               settings: StreamSettings | None = None) -> FastAPI:
    settings = settings or StreamSettings()
    providers = list(providers)
    app = FastAPI()

    def tenant_id(
        x_tenant_id: Annotated[str, Header(alias="X-Tenant-ID", min_length=1, max_length=64)],
    ) -> str:
        return x_tenant_id

    def prompt_for(body: ExplainBody) -> str:
        return build_prompt(body.clause_text, body.language)

    def require_budget(body: ExplainBody, tenant: str = Depends(tenant_id)) -> None:
        prompt = prompt_for(body)
        cheapest = min(
            (estimate_cost_usd(p, prompt, settings.max_output_tokens) for p in providers),
            default=None,
        )
        if cheapest is None or budget.remaining(tenant) < cheapest:
            raise BudgetExhausted()

    @app.exception_handler(BudgetExhausted)
    async def budget_error(_: Request, __: BudgetExhausted) -> JSONResponse:
        return JSONResponse(
            {"type": "/problems/budget-exhausted",
             "title": "Daily AI budget exhausted",
             "status": 429},
            status_code=429,
            media_type="application/problem+json",
        )

    @app.post("/v1/clauses/explain", response_class=EventSourceResponse)
    async def explain(
        body: ExplainBody,
        tenant: str = Depends(tenant_id),
        _: None = Depends(require_budget),
    ) -> AsyncIterator[ServerSentEvent]:
        prompt = prompt_for(body)
        async with aclosing(explain_stream(
            prompt, providers, tenant=tenant, budget=budget,
            ttft_timeout_s=settings.ttft_timeout_s,
            total_timeout_s=settings.total_timeout_s,
            max_output_tokens=settings.max_output_tokens,
        )) as events:
            async for event in events:
                yield ServerSentEvent(event=event.kind, data=event.data)

    return app
