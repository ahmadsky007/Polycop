from __future__ import annotations

import asyncio
import json
import logging
import queue
import threading
import time
from typing import Callable

import websockets

from tracker import RecentTrade

logger = logging.getLogger(__name__)

# Polymarket exchange contracts on Polygon
CTF_EXCHANGE      = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E"
NEG_RISK_EXCHANGE = "0xC5d563A36AE78145C45a50134d48A1215220f80a"

# keccak256("OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)")
ORDER_FILLED_TOPIC = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"

# Free public Polygon WebSocket — override with POLYGON_WSS env var for Alchemy/QuickNode
DEFAULT_WSS = "wss://polygon-bor-rpc.publicnode.com"

RECONNECT_DELAY = 5


def _decode_order_filled(log: dict) -> dict | None:
    try:
        topics = log.get("topics", [])
        if len(topics) < 4:
            return None

        # topics[2] = maker address (indexed, left-padded to 32 bytes)
        maker = "0x" + topics[2][-40:]

        raw = log.get("data", "0x")[2:]
        if len(raw) < 320:  # 5 x 32 bytes = 160 bytes = 320 hex chars
            return None

        def word(i: int) -> int:
            return int(raw[i * 64:(i + 1) * 64], 16)

        maker_asset_id    = word(0)
        taker_asset_id    = word(1)
        maker_amount      = word(2)
        taker_amount      = word(3)

        # asset ID 0 = USDC collateral; non-zero = outcome token
        if maker_asset_id == 0:
            side     = "BUY"
            token_id = str(taker_asset_id)
            usdc     = maker_amount / 1e6
            shares   = taker_amount / 1e6
        else:
            side     = "SELL"
            token_id = str(maker_asset_id)
            usdc     = taker_amount / 1e6
            shares   = maker_amount / 1e6

        if shares <= 0 or usdc <= 0:
            return None

        price = round(usdc / shares, 6)
        if not (0 < price <= 1.0):
            return None

        return {
            "maker":    maker.lower(),
            "token_id": token_id,
            "side":     side,
            "price":    price,
            "size":     round(shares, 6),
        }

    except Exception as exc:
        logger.debug("Event decode error: %s", exc)
        return None


class BlockchainMonitor:
    def __init__(self, on_trade: Callable[[RecentTrade], None], wss_url: str = DEFAULT_WSS):
        self._on_trade  = on_trade
        self._wss_url   = wss_url
        self._wallets:  set[str] = set()
        self._lock      = threading.Lock()
        self._running   = False
        self._thread:   threading.Thread | None = None

    def set_wallets(self, addresses: list[str]) -> None:
        with self._lock:
            self._wallets = {a.lower() for a in addresses}

    def add_wallet(self, address: str) -> None:
        with self._lock:
            self._wallets.add(address.lower())

    def remove_wallet(self, address: str) -> None:
        with self._lock:
            self._wallets.discard(address.lower())

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run_loop, daemon=True, name="blockchain-monitor")
        self._thread.start()
        logger.info("BlockchainMonitor started — wss=%s", self._wss_url)

    def stop(self) -> None:
        self._running = False
        logger.info("BlockchainMonitor stopped")

    def _run_loop(self) -> None:
        while self._running:
            try:
                asyncio.run(self._listen())
            except Exception as exc:
                logger.error("BlockchainMonitor crashed: %s — reconnecting in %ds", exc, RECONNECT_DELAY)
            if self._running:
                time.sleep(RECONNECT_DELAY)

    async def _listen(self) -> None:
        async with websockets.connect(
            self._wss_url,
            ping_interval=None,
            open_timeout=15,
            close_timeout=5,
        ) as ws:
            logger.info("Blockchain WebSocket connected")

            await ws.send(json.dumps({
                "jsonrpc": "2.0", "id": 1,
                "method": "eth_subscribe",
                "params": ["logs", {
                    "address": [CTF_EXCHANGE, NEG_RISK_EXCHANGE],
                    "topics":  [ORDER_FILLED_TOPIC],
                }],
            }))

            resp = json.loads(await ws.recv())
            sub_id = resp.get("result")
            logger.info("Subscribed to OrderFilled — sub_id=%s", sub_id)

            while self._running:
                try:
                    message = await asyncio.wait_for(ws.recv(), timeout=30)
                except asyncio.TimeoutError:
                    continue
                try:
                    data = json.loads(message)
                    log  = data.get("params", {}).get("result", {})
                    if not log:
                        continue

                    decoded = _decode_order_filled(log)
                    if not decoded:
                        continue

                    with self._lock:
                        if decoded["maker"] not in self._wallets:
                            continue

                    trade = RecentTrade(
                        wallet=decoded["maker"],
                        token_id=decoded["token_id"],
                        condition_id="",
                        side=decoded["side"],
                        price=decoded["price"],
                        size=decoded["size"],
                        timestamp=int(time.time()),
                        market_question="",
                    )

                    logger.info(
                        "🔗 Blockchain trade: %s %s %s @ %.4f",
                        decoded["maker"][:10], decoded["side"],
                        decoded["token_id"][:12], decoded["price"],
                    )

                    try:
                        self._on_trade(trade)
                    except Exception as exc:
                        logger.error("on_trade callback error: %s", exc)

                except Exception as exc:
                    logger.warning("Message error: %s", exc)
