"""
Telegram alert helper. Sends a message via the Bot API.
Set TELEGRAM_TOKEN and TELEGRAM_CHAT_ID in .env to enable.
"""

from __future__ import annotations

import logging
import threading

import requests

logger = logging.getLogger(__name__)


def send(token: str, chat_id: str, text: str) -> None:
    """Fire-and-forget Telegram message. Runs in a daemon thread so it never blocks the bot loop."""
    if not token or not chat_id:
        return
    threading.Thread(target=_send, args=(token, chat_id, text), daemon=True).start()


def _send(token: str, chat_id: str, text: str) -> None:
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
            timeout=8,
        )
        if not resp.ok:
            logger.warning("Telegram send failed: %s", resp.text[:120].replace(token, "***"))
    except Exception as exc:
        logger.warning("Telegram error: %s", str(exc).replace(token, "***"))
