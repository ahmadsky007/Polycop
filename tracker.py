from __future__ import annotations

import logging
import math
import random
import threading
import time
from dataclasses import dataclass, field

import requests
from requests.adapters import HTTPAdapter

import config

logger = logging.getLogger(__name__)

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"})
_adapter = HTTPAdapter(pool_connections=25, pool_maxsize=25)
SESSION.mount("https://", _adapter)
SESSION.mount("http://", _adapter)

_LOG_NORM = math.log1p(99)  # normalizes log-compressed EV to [-1, 1] range
_dead_token_ids: set[str] = set()


def is_market_dead(token_id: str) -> bool:
    return token_id in _dead_token_ids


def compute_score(win_rate: float, volume_usdc: float, last_trade_ts: int, avg_ev: float = 0.0) -> float:
    if win_rate <= 0:
        return 0.0
    days_since = max(0.0, (time.time() - last_trade_ts) / 86400) if last_trade_ts > 0 else 0.0
    recency = math.exp(-days_since / 30)
    volume_factor = math.log1p(max(0.0, volume_usdc) / 1000)
    ev_clamped = max(-1.0, min(1.0, avg_ev / _LOG_NORM))
    quality = win_rate * 0.4 + ev_clamped * 0.6
    return round(max(0.0, quality) * volume_factor * recency, 4)


# Cache market questions so we don't re-fetch the same market repeatedly
_CACHE_MAX = 2000
_market_question_cache: dict[str, str] = {}
_market_question_lock = threading.Lock()

_market_category_cache: dict[str, str] = {}
_market_category_lock = threading.Lock()

_CRYPTO_KEYWORDS = {
    "bitcoin", "ethereum", "btc", "eth", "solana", "sol", "dogecoin", "doge",
    "xrp", "ripple", "crypto", "usdc", "usdt", "stablecoin", "defi", "nft",
    "up or down", "price of", "will the price",
}
_TENNIS_KEYWORDS = {
    "madrid open", "french open", "roland garros", "wimbledon", "us open",
    "australian open", "miami open", "indian wells", "monte-carlo", "rome open",
    "hamburg open", "atp", "wta", "grand slam", "davis cup", "fed cup",
    "set handicap",
}

_UFC_PROPS_KEYWORDS = {"(prelims)", " rounds"}

_ESPORTS_KEYWORDS = {
    "lol:", "dota", "counter-strike", "cs:", "valorant", "iem ", "dreamleague",
    "cblol", " lpl ", " lck ", " lcs ", " lec ", "esport", "game winner",
    "game handicap", "map winner", "map handicap", "map 1", "map 2", "map 3",
    "total kills", "first blood", "vct ", "weibo", "jd gaming", "t1 vs",
    "heroic vs", "natus vincere", "vitality vs", "faze vs",
}

def _infer_category_from_question(question: str) -> str:
    q = question.lower()
    if any(k in q for k in _CRYPTO_KEYWORDS):
        return "Crypto"
    if any(k in q for k in _TENNIS_KEYWORDS):
        return "Tennis"
    if any(k in q for k in _UFC_PROPS_KEYWORDS):
        return "UFC Props"
    if any(k in q for k in _ESPORTS_KEYWORDS):
        return "Esports"
    return ""

# token_id → (condition_id, expiry_ts) — failed lookups cached for 5 min
_token_condition_cache: dict[str, tuple[str, float]] = {}
_token_condition_lock = threading.Lock()

def get_condition_id_from_token(token_id: str) -> str:
    """Resolve a CLOB token ID to its market condition ID. Cached. Failed lookups suppressed 5 min."""
    if not token_id:
        return ""
    with _token_condition_lock:
        cached = _token_condition_cache.get(token_id)
        if cached is not None:
            condition_id, expiry = cached
            if time.time() < expiry:
                return condition_id
    try:
        data = _get(f"{config.GAMMA_API}/markets", params={"clob_token_ids": token_id})
        markets = data if isinstance(data, list) else data.get("markets", [])
        if not markets:
            data = _get(f"{config.GAMMA_API}/markets", params={"clob_token_ids": token_id, "closed": "true"})
            markets = data if isinstance(data, list) else data.get("markets", [])
        condition_id = markets[0].get("conditionId", "") if markets else ""
        expiry = time.time() + (86400 if condition_id else 300)
        with _token_condition_lock:
            if len(_token_condition_cache) >= _CACHE_MAX:
                _token_condition_cache.pop(next(iter(_token_condition_cache)))
            _token_condition_cache[token_id] = (condition_id, expiry)
        return condition_id
    except Exception:
        with _token_condition_lock:
            _token_condition_cache[token_id] = ("", time.time() + 300)
        return ""


def get_market_category(condition_id: str) -> str:
    if not condition_id:
        return ""
    with _market_category_lock:
        if condition_id in _market_category_cache:
            return _market_category_cache[condition_id]
    try:
        data = _get(f"{config.GAMMA_API}/markets", params={"condition_ids": condition_id})
        markets = data if isinstance(data, list) else data.get("markets", [])
        if not markets:
            data = _get(f"{config.GAMMA_API}/markets", params={"condition_ids": condition_id, "closed": "true"})
            markets = data if isinstance(data, list) else data.get("markets", [])
        market = next((m for m in markets if m.get("conditionId") == condition_id), None)
        category = (market.get("category") or "").strip() if market else ""
        if not category and market:
            question = market.get("question", "") or market.get("groupItemTitle", "")
            category = _infer_category_from_question(question)
        with _market_category_lock:
            if len(_market_category_cache) >= _CACHE_MAX:
                _market_category_cache.pop(next(iter(_market_category_cache)))
            _market_category_cache[condition_id] = category
        return category
    except Exception:
        return ""


def get_market_question(condition_id: str) -> str:
    if not condition_id:
        return ""
    with _market_question_lock:
        if condition_id in _market_question_cache:
            return _market_question_cache[condition_id]
    try:
        data = _get(f"{config.CLOB_HOST}/markets/{condition_id}")
        question = data.get("question", "") if isinstance(data, dict) else ""
        if question:
            with _market_question_lock:
                if len(_market_question_cache) >= _CACHE_MAX:
                    _market_question_cache.pop(next(iter(_market_question_cache)))
                _market_question_cache[condition_id] = question
        return question
    except Exception:
        return ""


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------

@dataclass
class WalletStats:
    address: str
    total_resolved: int = 0
    wins: int = 0
    total_volume_usdc: float = 0.0
    pnl_usdc: float = 0.0
    last_trade_ts: int = 0
    avg_ev: float = 0.0
    traded_condition_ids: set = field(default_factory=set)

    @property
    def win_rate(self) -> float:
        if self.total_resolved == 0:
            return 0.0
        return self.wins / self.total_resolved

    def __str__(self) -> str:
        return (
            f"{self.address[:8]}… | win_rate={self.win_rate:.1%} "
            f"({self.wins}/{self.total_resolved}) | PnL=${self.pnl_usdc:+.2f}"
        )


@dataclass
class RecentTrade:
    wallet: str
    token_id: str
    condition_id: str
    side: str
    price: float
    size: float
    timestamp: int
    market_question: str = ""

    @property
    def trade_id(self) -> str:
        return f"{self.wallet}:{self.token_id}:{self.timestamp}"


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

_RETRYABLE_STATUS = {429, 500, 502, 503, 504}

def _get(url: str, params: dict | None = None, retries: int = 3) -> dict | list:
    for attempt in range(retries):
        try:
            resp = SESSION.get(url, params=params, timeout=10)
            resp.raise_for_status()
            return resp.json()
        except requests.HTTPError as exc:
            code = exc.response.status_code if exc.response is not None else 0
            if code in _RETRYABLE_STATUS:
                wait = 2 ** attempt + random.uniform(0, 1)
                if code == 429:
                    logger.warning("Rate limited – waiting %.1fs", wait)
                else:
                    logger.warning("HTTP %d – waiting %.1fs (attempt %d)", code, wait, attempt + 1)
                time.sleep(wait)
            else:
                raise
        except requests.RequestException as exc:
            logger.debug("Request failed (attempt %d): %s", attempt + 1, exc)
            time.sleep(1 + random.uniform(0, 1))
    raise RuntimeError(f"Failed to GET {url} after {retries} attempts")


# ---------------------------------------------------------------------------
# Win-rate calculation
# ---------------------------------------------------------------------------

def get_wallet_stats(address: str, pnl_hint: float = 0.0, vol_hint: float = 0.0) -> WalletStats:
    stats = WalletStats(address=address.lower())
    stats.pnl_usdc = pnl_hint
    stats.total_volume_usdc = vol_hint

    try:
        trades_raw: list = _get(
            f"{config.DATA_API}/activity",
            params={"user": address, "type": "TRADE", "limit": 500},
        )
    except Exception as exc:
        logger.error("Error fetching trades for %s: %s", address, exc)
        return stats

    try:
        redeems_raw: list = _get(
            f"{config.DATA_API}/activity",
            params={"user": address, "type": "REDEEM", "limit": 500},
        )
    except Exception as exc:
        logger.error("Error fetching redeems for %s: %s", address, exc)
        redeems_raw = []

    traded_conditions: set[str] = set()
    sold_conditions: set[str] = set()
    condition_buy_usdc: dict[str, float] = {}
    condition_buy_shares: dict[str, float] = {}

    for t in trades_raw:
        cid = t.get("conditionId", "")
        side = t.get("side", "").upper()
        if cid:
            traded_conditions.add(cid)
            stats.traded_condition_ids.add(cid)
            if side == "SELL":
                sold_conditions.add(cid)
        if not vol_hint:
            try:
                stats.total_volume_usdc += float(t.get("usdcSize", 0) or 0)
            except (TypeError, ValueError):
                pass
        try:
            ts = int(t.get("timestamp", 0) or 0)
            if ts > stats.last_trade_ts:
                stats.last_trade_ts = ts
        except (TypeError, ValueError):
            pass
        if cid and side == "BUY":
            try:
                usdc = float(t.get("usdcSize", 0) or 0)
                shares = float(t.get("size", 0) or 0)
                if usdc > 0 and shares > 0:
                    condition_buy_usdc[cid] = condition_buy_usdc.get(cid, 0.0) + usdc
                    condition_buy_shares[cid] = condition_buy_shares.get(cid, 0.0) + shares
            except (TypeError, ValueError):
                pass

    redeemed_conditions: set[str] = set()
    for r in redeems_raw:
        cid = r.get("conditionId", "")
        if cid:
            redeemed_conditions.add(cid)

    closed_conditions = redeemed_conditions | sold_conditions
    resolved_conditions = traded_conditions & closed_conditions

    won = traded_conditions & redeemed_conditions
    stats.wins = len(won)
    stats.total_resolved = len(resolved_conditions)

    ev_values: list[float] = []
    for cid in resolved_conditions:
        usdc = condition_buy_usdc.get(cid, 0.0)
        shares = condition_buy_shares.get(cid, 0.0)
        if shares > 0 and usdc > 0:
            avg_buy_price = usdc / shares
            outcome = 1.0 if cid in redeemed_conditions else 0.0
            raw_return = (outcome - avg_buy_price) / avg_buy_price
            compressed = math.log1p(abs(raw_return)) * (1.0 if raw_return >= 0 else -1.0)
            ev_values.append(compressed)
    stats.avg_ev = round(sum(ev_values) / len(ev_values), 4) if ev_values else 0.0

    if not pnl_hint:
        pnl = 0.0
        for cid in resolved_conditions:
            usdc = condition_buy_usdc.get(cid, 0.0)
            shares = condition_buy_shares.get(cid, 0.0)
            if usdc <= 0:
                continue
            if cid in redeemed_conditions:
                pnl += shares - usdc
            else:
                pnl -= usdc
        stats.pnl_usdc = round(pnl, 2)

    return stats


# ---------------------------------------------------------------------------
# Activity polling (for copy-trading)
# ---------------------------------------------------------------------------

def estimate_fill_price(token_id: str, side: str, amount_usdc: float) -> float | None:
    """
    Walk the CLOB order book and return the estimated weighted-average fill price
    for `amount_usdc` of the given token. Returns None on insufficient liquidity or error.
    """
    try:
        data = _get(f"{config.CLOB_HOST}/book", params={"token_id": token_id})
    except Exception as exc:
        logger.warning("Order book fetch failed for %s: %s", token_id[:12], exc)
        return None

    raw_levels = data.get("asks", []) if side == "BUY" else data.get("bids", [])
    try:
        levels = sorted(
            [{"price": float(l["price"]), "size": float(l["size"])} for l in raw_levels],
            key=lambda x: x["price"] if side == "BUY" else -x["price"],
        )
    except (KeyError, TypeError, ValueError):
        return None

    remaining = amount_usdc
    total_shares = 0.0
    for level in levels:
        if remaining <= 0:
            break
        level_usdc = level["size"] * level["price"]
        fill_usdc = min(remaining, level_usdc)
        total_shares += fill_usdc / level["price"]
        remaining -= fill_usdc

    if remaining > 0.01 or total_shares == 0:
        return None

    return amount_usdc / total_shares


def get_token_midprice(token_id: str) -> float | None:
    try:
        data = _get(f"{config.CLOB_HOST}/book", params={"token_id": token_id})
        bids = data.get("bids", [])
        asks = data.get("asks", [])
        best_bid = max((float(l["price"]) for l in bids), default=None)
        best_ask = min((float(l["price"]) for l in asks), default=None)
        if best_bid is None or best_ask is None:
            return None
        mid = (best_bid + best_ask) / 2
        spread = best_ask - best_bid
        if spread > max(0.05, 0.10 * mid):
            logger.debug("Midprice rejected for %s: spread=%.4f bid=%.4f ask=%.4f", token_id[:12], spread, best_bid, best_ask)
            return None
        return mid
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            if token_id not in _dead_token_ids:
                logger.info("Market dead (404) for token %s — flagging for auto-close", token_id[:12])
                _dead_token_ids.add(token_id)
            return None
        logger.warning("Midprice fetch failed for %s: %s", token_id[:12], exc)
        return None
    except Exception as exc:
        logger.warning("Midprice fetch failed for %s: %s", token_id[:12], exc)
        return None


def get_token_best_bid(token_id: str) -> float | None:
    """Return best bid from the order book even on thin/one-sided books."""
    try:
        data = _get(f"{config.CLOB_HOST}/book", params={"token_id": token_id})
        bids = data.get("bids", [])
        return max((float(l["price"]) for l in bids), default=None)
    except Exception:
        return None


def estimate_sell_fill_price(token_id: str, amount_usdc: float) -> float | None:
    try:
        data = _get(f"{config.CLOB_HOST}/book", params={"token_id": token_id})
    except Exception as exc:
        logger.warning("Order book fetch failed for %s: %s", token_id[:12], exc)
        return None

    raw_bids = data.get("bids", [])
    try:
        levels = sorted(
            [{"price": float(l["price"]), "size": float(l["size"])} for l in raw_bids],
            key=lambda x: -x["price"],
        )
    except (KeyError, TypeError, ValueError):
        return None

    best_bid = levels[0]["price"] if levels else None
    if best_bid is None:
        return None

    shares_to_sell = amount_usdc / best_bid
    remaining_shares = shares_to_sell
    total_usdc = 0.0
    for level in levels:
        if remaining_shares <= 0:
            break
        fill_shares = min(remaining_shares, level["size"])
        total_usdc += fill_shares * level["price"]
        remaining_shares -= fill_shares

    if remaining_shares > shares_to_sell * 0.01 or shares_to_sell == 0:
        return None

    return total_usdc / shares_to_sell


def get_recent_trades(address: str, since: int = 0) -> list[RecentTrade]:
    trades: list[RecentTrade] = []

    try:
        activities: list = _get(
            f"{config.DATA_API}/activity",
            params={"user": address, "type": "TRADE", "limit": 20},
        )
    except Exception as exc:
        logger.debug("Error fetching activity for %s: %s", address, exc)
        return trades

    for act in activities:
        try:
            ts = int(act.get("timestamp", 0))
            if ts > 2_000_000_000:
                ts = ts // 1000
            if ts <= since:
                continue

            side = act.get("side", "").upper()
            if side not in ("BUY", "SELL"):
                continue

            if act.get("isCombo"):
                continue

            token_id = act.get("asset", "")
            condition_id = act.get("conditionId", "")
            price = float(act.get("price", 0) or 0)
            size = float(act.get("size", 0) or 0)

            if not token_id or not (0 < price <= 1.0) or size <= 0:
                continue

            trades.append(
                RecentTrade(
                    wallet=address.lower(),
                    token_id=token_id,
                    condition_id=condition_id,
                    side=side,
                    price=price,
                    size=size,
                    timestamp=ts,
                    market_question=act.get("title", "") or "",
                )
            )
        except Exception as exc:
            logger.warning("Skipping malformed activity entry: %s", exc)

    return trades


# ---------------------------------------------------------------------------
# Wallet discovery helpers
# ---------------------------------------------------------------------------

LEADERBOARD_URL = f"{config.DATA_API}/v1/leaderboard"


PAGE_SIZE = 50  # Polymarket API hard cap per request


def _parse_leaderboard_page(data) -> list[dict]:
    if isinstance(data, dict):
        data = data.get("data", data.get("leaderboard", []))
    entries = []
    for entry in data:
        addr = entry.get("proxyWallet") or entry.get("address") or entry.get("wallet", "")
        if addr and addr.startswith("0x"):
            entries.append({
                "address": addr.lower(),
                "pnl": float(entry.get("pnl", 0) or 0),
                "vol": float(entry.get("vol", 0) or 0),
                "name": entry.get("userName", ""),
            })
    return entries


def fetch_leaderboard(limit: int = 500, time_period: str = "ALL") -> list[dict]:
    """
    Pull top traders from the Polymarket leaderboard by paginating with offset.
    The API returns at most PAGE_SIZE (50) per request, so we loop until we
    have `limit` results or the API returns an empty page.
    """
    all_entries: list[dict] = []
    seen: set[str] = set()
    offset = 0

    while len(all_entries) < limit:
        batch_size = min(PAGE_SIZE, limit - len(all_entries))
        try:
            data = _get(
                LEADERBOARD_URL,
                params={
                    "limit": batch_size,
                    "offset": offset,
                    "orderBy": "PNL",
                    "timePeriod": time_period,
                },
            )
        except Exception as exc:
            logger.error("Leaderboard fetch failed at offset=%d: %s", offset, exc)
            break

        page = _parse_leaderboard_page(data)
        if not page:
            break  # no more results

        for entry in page:
            if entry["address"] not in seen:
                seen.add(entry["address"])
                all_entries.append(entry)

        logger.info("Leaderboard page offset=%d → %d wallets (total so far: %d)", offset, len(page), len(all_entries))

        if len(page) < batch_size:
            break  # last page was smaller than requested — we've hit the end

        offset += len(page)
        time.sleep(0.3)  # be polite between pages

    logger.info("Leaderboard fetch complete: %d wallets", len(all_entries))
    return all_entries


def discover_top_wallets(
    min_win_rate: float = config.MIN_WIN_RATE,
    min_trades: int = config.MIN_TRADES,
    scan_limit: int = 500,
    on_progress: object = None,
    time_period: str = "ALL",
) -> list[tuple[str, WalletStats]]:
    candidates = fetch_leaderboard(limit=scan_limit, time_period=time_period)
    if not candidates:
        logger.warning("No candidates returned from leaderboard (%s)", time_period)
        return []

    results: list[tuple[str, WalletStats]] = []
    for i, entry in enumerate(candidates):
        addr = entry["address"]
        logger.info("[%s] Evaluating %d/%d: %s …", time_period, i + 1, len(candidates), addr[:10])

        if on_progress:
            try:
                on_progress(i + 1, len(candidates), addr, time_period)
            except Exception:
                pass

        stats = get_wallet_stats(addr, pnl_hint=entry["pnl"], vol_hint=entry["vol"])
        time.sleep(0.5)

        if stats.total_resolved < min_trades:
            logger.info("  Skipped (%d trades < %d)", stats.total_resolved, min_trades)
            continue

        if stats.win_rate < min_win_rate:
            logger.info("  Skipped (win_rate=%.1f%%)", stats.win_rate * 100)
            continue

        logger.info("  ✓ Qualified: %s", stats)
        results.append((addr, stats))

    results.sort(key=lambda x: x[1].win_rate, reverse=True)
    logger.info("[%s] Discovery complete: %d/%d wallets qualified", time_period, len(results), len(candidates))
    return results


def compute_wallet_correlations(wallet_conditions: dict[str, set[str]]) -> dict[str, float]:
    """
    Given a map of {wallet: set_of_condition_ids}, compute a correlation score
    for each wallet — how much overlap it has with the other tracked wallets.
    Returns {wallet: overlap_ratio} where 1.0 = completely overlapping with others.
    High overlap means the wallet is likely copying others or trading the same ideas.
    """
    wallets = list(wallet_conditions.keys())
    if len(wallets) < 2:
        return {w: 0.0 for w in wallets}

    all_conditions = set().union(*wallet_conditions.values())
    if not all_conditions:
        return {w: 0.0 for w in wallets}

    correlations: dict[str, float] = {}
    for wallet in wallets:
        own = wallet_conditions[wallet]
        if not own:
            correlations[wallet] = 0.0
            continue
        others_union = set().union(*(
            conds for w, conds in wallet_conditions.items() if w != wallet
        ))
        overlap = len(own & others_union) / len(own)
        correlations[wallet] = round(overlap, 4)

    return correlations


def filter_wallets(
    addresses: list[str],
    min_win_rate: float = config.MIN_WIN_RATE,
    min_trades: int = config.MIN_TRADES,
) -> list[tuple[str, WalletStats]]:
    """Evaluate a fixed list of addresses against thresholds."""
    results: list[tuple[str, WalletStats]] = []
    for addr in addresses:
        stats = get_wallet_stats(addr)
        if stats.total_resolved >= min_trades and stats.win_rate >= min_win_rate:
            results.append((addr.lower(), stats))
    results.sort(key=lambda x: x[1].win_rate, reverse=True)
    return results


def get_market_resolution(condition_id: str, token_id: str) -> float | None:
    """Return settled price (1.0 win / 0.0 loss) if market is closed, else None."""
    import json as _json
    try:
        data = _get(f"{config.CLOB_HOST}/markets/{condition_id}")
        if isinstance(data, dict) and data.get("tokens"):
            if not data.get("closed"):
                return None
            for t in data["tokens"]:
                if str(t.get("token_id")) == str(token_id):
                    try:
                        return float(t.get("price"))
                    except (TypeError, ValueError):
                        break
    except Exception as exc:
        logger.debug("CLOB resolution check failed for %s: %s", condition_id[:12], exc)
    try:
        data = _get(f"{config.GAMMA_API}/markets", params={"condition_ids": condition_id, "closed": "true"})
        markets = data if isinstance(data, list) else data.get("markets", [])
        market = next((m for m in markets if m.get("conditionId") == condition_id), None)
        if not market:
            return None
        if not market.get("closed") and not market.get("resolved"):
            return None
        raw_ids = market.get("clobTokenIds") or []
        raw_prices = market.get("outcomePrices") or []
        if isinstance(raw_ids, str):
            try:
                raw_ids = _json.loads(raw_ids)
            except Exception:
                return None
        if isinstance(raw_prices, str):
            try:
                raw_prices = _json.loads(raw_prices)
            except Exception:
                return None
        for i, tid in enumerate(raw_ids):
            if str(tid) == str(token_id):
                try:
                    return float(raw_prices[i])
                except (IndexError, TypeError, ValueError):
                    pass
        return None
    except Exception as exc:
        logger.warning("Resolution check failed for %s: %s", condition_id[:12], exc)
        return None
