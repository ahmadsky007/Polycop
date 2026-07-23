"""
Central configuration loaded from environment / .env file.
"""

import os
from dotenv import load_dotenv

load_dotenv()


def _list_env(key: str) -> list[str]:
    raw = os.getenv(key, "").strip()
    if not raw:
        return []
    return [addr.strip().lower() for addr in raw.split(",") if addr.strip()]


# --- Trading (can also be set via GUI) ---
PRIVATE_KEY: str = os.getenv("PRIVATE_KEY", "")
COPY_AMOUNT: float = float(os.getenv("COPY_AMOUNT", "10"))

# --- Wallet Filtering ---
MIN_WIN_RATE: float = float(os.getenv("MIN_WIN_RATE", "0.60"))
MIN_TRADES: int = int(os.getenv("MIN_TRADES", "10"))

# --- Trade Filtering ---
MAX_PRICE: float = float(os.getenv("MAX_PRICE", "0.65"))        # decimal 0.0–1.0, skip if price above this
MIN_PRICE: float = float(os.getenv("MIN_PRICE", "0.03"))        # decimal 0.0–1.0, skip if price below this
MAX_SIGNAL_AGE: int = int(os.getenv("MAX_SIGNAL_AGE", "10"))    # ignore trades older than N minutes
MIN_EDGE: float = float(os.getenv("MIN_EDGE", "0.05"))          # min (win_rate - price) to copy
MIN_WALLET_BET: float = float(os.getenv("MIN_WALLET_BET", "900"))   # min USDC the whale must have bet to copy
MIN_ENTRY: float = float(os.getenv("MIN_ENTRY", "1"))               # min USDC for our own copy trade (skip if computed amount is below this)

# --- Risk Management ---
DAILY_SPEND_LIMIT: float = float(os.getenv("DAILY_SPEND_LIMIT", "0"))      # 0 = disabled
MAX_MARKET_EXPOSURE: float = float(os.getenv("MAX_MARKET_EXPOSURE", "0"))   # 0 = disabled
GLOBAL_CAP: float = float(os.getenv("GLOBAL_CAP", "0"))      # 0 = disabled, max USDC deployed across all open positions
STOP_LOSS: float = float(os.getenv("STOP_LOSS", "0"))        # 0 = disabled, e.g. 0.5 = exit if price drops 50%
TAKE_PROFIT: float = float(os.getenv("TAKE_PROFIT", "0"))    # 0 = disabled, e.g. 1.0 = exit if price doubles
SIM_BALANCE: float = float(os.getenv("SIM_BALANCE", "1000")) # starting paper balance for simulation mode

# --- Telegram Alerts ---
TELEGRAM_TOKEN:   str = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")

# --- Auth (for hosting) ---
ADMIN_USER: str = os.getenv("ADMIN_USER", "")
ADMIN_PASS: str = os.getenv("ADMIN_PASS", "")
DEMO_USER: str = os.getenv("DEMO_USER", "")
DEMO_PASS: str = os.getenv("DEMO_PASS", "")
SECRET_KEY: str = os.getenv("SECRET_KEY", "")
ALLOWED_ORIGIN: str = os.getenv("ALLOWED_ORIGIN", "")

# --- OAuth ---
GOOGLE_CLIENT_ID: str = os.getenv("GOOGLE_CLIENT_ID", "")
GOOGLE_CLIENT_SECRET: str = os.getenv("GOOGLE_CLIENT_SECRET", "")
GITHUB_CLIENT_ID: str = os.getenv("GITHUB_CLIENT_ID", "")
GITHUB_CLIENT_SECRET: str = os.getenv("GITHUB_CLIENT_SECRET", "")
DISCORD_CLIENT_ID: str = os.getenv("DISCORD_CLIENT_ID", "")
DISCORD_CLIENT_SECRET: str = os.getenv("DISCORD_CLIENT_SECRET", "")
APPLE_CLIENT_ID: str = os.getenv("APPLE_CLIENT_ID", "")
APPLE_TEAM_ID: str = os.getenv("APPLE_TEAM_ID", "")
APPLE_KEY_ID: str = os.getenv("APPLE_KEY_ID", "")
APPLE_PRIVATE_KEY: str = os.getenv("APPLE_PRIVATE_KEY", "").replace("\\n", "\n")
ALLOWED_ORIGINS: list[str] = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", ALLOWED_ORIGIN).split(",") if o.strip()]

# --- Runtime ---
POLL_INTERVAL: int = int(os.getenv("POLL_INTERVAL", "30"))

# --- Wallet Quality Gates ---
MIN_WALLET_VOLUME: float = float(os.getenv("MIN_WALLET_VOLUME", "50000"))
MIN_WALLET_PNL: float = float(os.getenv("MIN_WALLET_PNL", "0"))       # 0 = disabled; >0 = require at least N USDC total PnL
TOP_WALLET_MULTIPLIER: float = float(os.getenv("TOP_WALLET_MULTIPLIER", "2.0"))
COPY_FACTOR: float = float(os.getenv("COPY_FACTOR", "0.316"))
MAX_COPY_SIZE: float = float(os.getenv("MAX_COPY_SIZE", "50"))

# --- Category Filtering ---
BLOCKED_CATEGORIES: list[str] = [c.strip() for c in os.getenv("BLOCKED_CATEGORIES", "Crypto,Tennis,UFC Props,Esports").split(",") if c.strip()]

# --- Wallet Lists ---
TRACKED_WALLETS: list[str] = _list_env("TRACKED_WALLETS")
SCAN_ADDRESSES:  list[str] = _list_env("SCAN_ADDRESSES")

# --- Polymarket endpoints ---
CLOB_HOST = "https://clob.polymarket.com"
DATA_API = "https://data-api.polymarket.com"
GAMMA_API = "https://gamma-api.polymarket.com"

CHAIN_ID = 137  # Polygon mainnet
AUTO_START: bool = os.getenv("AUTO_START", "false").lower() == "true"
