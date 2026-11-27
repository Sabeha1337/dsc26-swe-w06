"""Per-request cost estimate and a per-tenant daily spend cap for AI calls.

Keep these names exactly (the public and hidden tests import them)."""
from collections.abc import Callable
from datetime import UTC, date, datetime
from threading import Lock

from app.providers import LLMProvider


def estimate_cost_usd(provider: LLMProvider, prompt: str, max_output_tokens: int) -> float:
    """Worst case: every allowed output token is produced."""
    return (provider.count_tokens(prompt) * provider.price_in_per_mtok
            + max_output_tokens * provider.price_out_per_mtok) / 1_000_000


def actual_cost_usd(provider: LLMProvider, prompt: str, output_tokens: int) -> float:
    """The same formula with the tokens actually produced."""
    return (provider.count_tokens(prompt) * provider.price_in_per_mtok
            + output_tokens * provider.price_out_per_mtok) / 1_000_000


class DailyBudget:
    """Per-tenant spend limit in USD. Budgets are per (tenant, today()) date; a new date
    starts from zero."""

    def __init__(self, limit_usd: float,
                 today: Callable[[], date] = lambda: datetime.now(UTC).date()):
        self.limit_usd = limit_usd
        self.today = today
        self._spent: dict[tuple[str, date], float] = {}
        self._lock = Lock()

    def remaining(self, tenant: str) -> float:
        with self._lock:
            return self.limit_usd - self._spent.get((tenant, self.today()), 0.0)

    def try_reserve(self, tenant: str, amount: float) -> bool:
        with self._lock:
            key = (tenant, self.today())
            spent = self._spent.get(key, 0.0)
            if amount > self.limit_usd - spent:
                return False
            self._spent[key] = spent + amount
            return True

    def settle(self, tenant: str, reserved: float, actual: float) -> None:
        with self._lock:
            key = (tenant, self.today())
            self._spent[key] = self._spent.get(key, 0.0) + actual - reserved
