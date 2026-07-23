from __future__ import annotations

import logging

import requests
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import MarketOrderArgs, OrderType
from py_clob_client.order_builder.constants import BUY, SELL

import config
from tracker import RecentTrade

logger = logging.getLogger(__name__)


def geoblock_check() -> str | None:
    """Returns the geoblock error message if this server's IP is blocked from trading, else None."""
    try:
        resp = requests.post(f"{config.CLOB_HOST}/order", json={}, timeout=8)
        if resp.status_code == 403 and "restricted" in resp.text.lower():
            return resp.json().get("error", "Trading restricted in your region")
    except Exception:
        pass
    return None


class Trader:
    def __init__(self, private_key: str | None = None) -> None:
        key = private_key or config.PRIVATE_KEY
        if not key:
            raise ValueError("Private key is required to trade")
        self._client = ClobClient(
            host=config.CLOB_HOST,
            key=key,
            chain_id=config.CHAIN_ID,
        )
        logger.info("Deriving/fetching API credentials …")
        self._client.set_api_creds(self._client.create_or_derive_api_creds())
        logger.info("Trader ready. Wallet: %s", self._client.get_address())

    def copy_trade(self, trade: RecentTrade, amount: float) -> dict | None:
        """amount is USDC for BUY orders, shares for SELL orders (py-clob-client MarketOrderArgs semantics)."""
        if trade.side not in ("BUY", "SELL"):
            logger.error("Unknown trade side '%s' — skipping", trade.side)
            return None
        side = BUY if trade.side == "BUY" else SELL

        logger.info(
            "Copying %s %s on token %s… | %s",
            side,
            trade.wallet[:8],
            trade.token_id[:12],
            f"${amount:.2f} USDC" if side == BUY else f"{amount:.4f} shares",
        )

        try:
            order_args = MarketOrderArgs(
                token_id=trade.token_id,
                amount=amount,
                side=side,
            )
            signed_order = self._client.create_market_order(order_args)
            resp = self._client.post_order(signed_order, OrderType.FOK)

            if resp.get("success"):
                logger.info(
                    "Order placed ✓ | orderID=%s | status=%s",
                    resp.get("orderID"),
                    resp.get("status"),
                )
            else:
                logger.warning("Order NOT filled: %s", resp.get("errorMsg"))

            return resp

        except Exception as exc:
            logger.error("Failed to place order: %s", exc)
            return {"success": False, "errorMsg": str(exc)[:300]}

    def get_balance(self) -> float:
        try:
            bal = self._client.get_balance()
            return float(bal)
        except Exception as exc:
            logger.warning("Could not fetch balance: %s", exc)
            return 0.0
