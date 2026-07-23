from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Settings:
    private_key: str = ""
    copy_amount: float = 10.0
    min_win_rate: float = 0.60
    min_trades: int = 10
    poll_interval: int = 30
    max_price: float = 0.65
    min_price: float = 0.03
    max_signal_age: int = 10
    min_edge: float = 0.05
    daily_spend_limit: float = 0.0
    telegram_token: str = ""
    telegram_chat_id: str = ""
    simulation_mode: bool = True
    copy_sells: bool = True
    min_wallet_bet: float = 900.0
    min_entry: float = 1.0
    max_inactivity_days: int = 90
    max_market_exposure: float = 0.0
    global_cap: float = 0.0
    stop_loss: float = 0.0
    take_profit: float = 0.0
    sim_starting_balance: float = 1000.0
    sim_balance: float = 1000.0
    daily_limit_pct: float = 0.05
    blocked_categories: list = field(default_factory=list)
    min_wallet_volume: float = 50000.0
    min_wallet_pnl: float = 0.0
    top_wallet_multiplier: float = 2.0
    copy_factor: float = 0.316
    max_copy_size: float = 50.0
    fees_enabled: bool = True

    def __repr__(self) -> str:
        d = {k: ("***" if k == "private_key" else v) for k, v in self.__dict__.items()}
        return f"Settings({d})"


@dataclass
class TradeEvent:
    id: str
    wallet: str
    token_id: str
    side: str
    price: float
    size: float
    copy_amount: float
    status: str        # "copied" | "skipped" | "failed"
    error: str = ""
    their_bet_usdc: float = 0.0
    market_question: str = ""
    mode: str = "sim"
    timestamp: int = field(default_factory=lambda: int(time.time()))

    def to_dict(self) -> dict:
        return self.__dict__.copy()


class UserState:
    def __init__(self, user_id: str = "") -> None:
        self.user_id = user_id
        self._hydrated: bool = False
        self._lock = threading.Lock()
        self.settings = Settings()
        self.tracked_wallets: dict[str, dict] = {}
        self.trade_log: deque = deque(maxlen=200)
        self.running = False
        self._ws_listeners: list[Any] = []
        self._listeners_lock = threading.Lock()
        self._daily_spend: float = 0.0
        self._daily_spend_date: str = ""
        self._market_exposure: dict[str, float] = {}
        self._open_positions: dict[str, dict] = {}
        self._blocked_wallets: set = set()

    def adjust_sim_balance(self, delta: float) -> float:
        with self._lock:
            self.settings.sim_balance = round(self.settings.sim_balance + delta, 4)
            return self.settings.sim_balance

    def record_spend(self, amount: float) -> float:
        from datetime import datetime, timezone
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        with self._lock:
            if self._daily_spend_date != today:
                self._daily_spend = 0.0
                self._daily_spend_date = today
            self._daily_spend += amount
            return self._daily_spend

    def get_market_exposure(self, token_id: str) -> float:
        with self._lock:
            return self._market_exposure.get(token_id, 0.0)

    def add_market_exposure(self, token_id: str, amount: float) -> None:
        with self._lock:
            self._market_exposure[token_id] = self._market_exposure.get(token_id, 0.0) + amount

    def open_position(self, token_id: str, wallet: str, entry_price: float, amount_usdc: float, market_question: str = "", their_size: float = 0.0, condition_id: str = "", opened_at: int = 0, stop_loss_pct: float = 0.0, entry_fee_usdc: float = 0.0, mode: str = "sim") -> None:
        with self._lock:
            self._open_positions[token_id] = {
                "token_id": token_id,
                "wallet": wallet,
                "entry_price": entry_price,
                "amount_usdc": amount_usdc,
                "their_size": their_size,
                "market_question": market_question,
                "condition_id": condition_id,
                "opened_at": opened_at or int(time.time()),
                "stop_loss_pct": stop_loss_pct,
                "entry_fee_usdc": entry_fee_usdc,
                "mode": mode,
            }

    def close_position(self, token_id: str) -> dict | None:
        with self._lock:
            return self._open_positions.pop(token_id, None)

    def peek_scale_position(self, token_id: str, ratio: float) -> tuple[float, float]:
        """Read-only: compute exit_amount and remaining without mutating state."""
        with self._lock:
            pos = self._open_positions.get(token_id)
            if pos is None:
                return 0.0, 0.0
            exit_amount = round(pos["amount_usdc"] * ratio, 4)
            remaining = round(pos["amount_usdc"] - exit_amount, 4)
            return exit_amount, (0.0 if remaining <= 0.01 else remaining)

    def commit_scale_position(self, token_id: str, exit_amount: float, remaining: float) -> None:
        """Apply a previously peeked scale. Call only after confirmed execution."""
        with self._lock:
            pos = self._open_positions.get(token_id)
            if pos is None:
                return
            if remaining <= 0.0:
                self._open_positions.pop(token_id, None)
            else:
                pos["amount_usdc"] = remaining

    def get_open_positions(self) -> list[dict]:
        with self._lock:
            return [dict(v) for v in self._open_positions.values()]

    def get_total_exposure(self) -> float:
        with self._lock:
            return sum(self._market_exposure.values())

    def try_reserve_exposure(
        self,
        token_id: str,
        amount: float,
        global_cap: float,
        per_market_cap: float,
    ) -> float:
        """Atomically check both caps and reserve exposure. Returns approved amount (0 = rejected)."""
        with self._lock:
            total = sum(self._market_exposure.values())
            current = self._market_exposure.get(token_id, 0.0)
            if global_cap > 0:
                available_global = global_cap - total
                if available_global <= 0:
                    return 0.0
                amount = min(amount, available_global)
            if per_market_cap > 0:
                available_market = per_market_cap - current
                if available_market <= 0:
                    return 0.0
                amount = min(amount, available_market)
            amount = round(amount, 4)
            if amount <= 0:
                return 0.0
            self._market_exposure[token_id] = current + amount
            return amount

    def reduce_market_exposure(self, token_id: str, amount: float) -> None:
        with self._lock:
            current = self._market_exposure.get(token_id, 0.0)
            self._market_exposure[token_id] = max(0.0, current - amount)

    def get_daily_spend(self) -> float:
        from datetime import datetime, timezone
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        with self._lock:
            if self._daily_spend_date != today:
                return 0.0
            return self._daily_spend

    # ------------------------------------------------------------------

    def add_wallet(self, address: str, stats: dict | None = None) -> None:
        with self._lock:
            self.tracked_wallets[address.lower()] = stats or {}

    def remove_wallet(self, address: str) -> None:
        with self._lock:
            self.tracked_wallets.pop(address.lower(), None)

    def update_wallet_stats(self, address: str, stats: dict) -> None:
        with self._lock:
            existing = self.tracked_wallets.get(address.lower(), {})
            existing.update(stats)
            self.tracked_wallets[address.lower()] = existing

    def log_trade(self, event: TradeEvent) -> None:
        with self._lock:
            self.trade_log.append(event)
        self._broadcast({"type": "trade", "data": event.to_dict()})

    def get_trade_log(self) -> list[dict]:
        with self._lock:
            return [t.to_dict() for t in reversed(self.trade_log)]

    def get_wallets(self) -> list[dict]:
        with self._lock:
            wallets = [{"address": addr, **stats} for addr, stats in self.tracked_wallets.items()]
        wallets.sort(key=lambda w: w.get("score", 0.0), reverse=True)
        return wallets

    # ------------------------------------------------------------------
    # WebSocket broadcast
    # ------------------------------------------------------------------

    def register_listener(self, loop: Any, queue: Any) -> None:
        with self._listeners_lock:
            self._ws_listeners.append((loop, queue))

    def unregister_listener(self, queue: Any) -> None:
        with self._listeners_lock:
            new_list = [(l, q) for l, q in self._ws_listeners if q is not queue]
            self._ws_listeners = new_list

    def _broadcast(self, msg: dict) -> None:
        import json
        data = json.dumps(msg)
        with self._listeners_lock:
            listeners = list(self._ws_listeners)
        for loop, queue in listeners:
            try:
                loop.call_soon_threadsafe(queue.put_nowait, data)
            except Exception:
                self.unregister_listener(queue)

    def broadcast_status(self) -> None:
        self._broadcast({"type": "status", "running": self.running})


# Backward-compat alias
BotState = UserState


class StateRegistry:
    def __init__(self) -> None:
        self._users: dict[str, UserState] = {}
        self._lock = threading.Lock()

    def get_or_create(self, user_id: str) -> UserState:
        with self._lock:
            if user_id not in self._users:
                self._users[user_id] = UserState(user_id=user_id)
            return self._users[user_id]

    def all_active(self) -> list[UserState]:
        with self._lock:
            return [u for u in self._users.values() if u.running]

    def all_users(self) -> list[UserState]:
        with self._lock:
            return list(self._users.values())

    def get_global_wallet_set(self) -> dict[str, list[str]]:
        """Return {wallet_addr: [user_id, ...]} for all active users' enabled wallets."""
        result: dict[str, list[str]] = {}
        with self._lock:
            active = [u for u in self._users.values() if u.running]
        for ustate in active:
            with ustate._lock:
                for addr, info in ustate.tracked_wallets.items():
                    if info.get("enabled", True):
                        result.setdefault(addr, []).append(ustate.user_id)
        return result
