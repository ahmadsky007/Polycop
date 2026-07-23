from __future__ import annotations

import asyncio
import collections
import logging
import math
import re
import threading
import time
from pathlib import Path

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import base64
import collections as _collections
import hashlib
import hmac
import random as _random
import secrets as _secrets
import uuid as _uuid
import bcrypt
import httpx
from cryptography.fernet import Fernet
import jwt as _jwt
from urllib.parse import urlencode as _urlencode

_rate_limits: dict[str, _collections.deque] = {}
_rate_lock = threading.Lock()

_admin_uid: str = "__admin__"

def _real_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[-1].strip()
    return request.client.host or "unknown"


def _check_rate_limit(key: str, max_calls: int, window_secs: int) -> bool:
    now = time.time()
    with _rate_lock:
        if len(_rate_limits) > 1000:
            for k in [k for k, d in _rate_limits.items() if not d or d[-1] < now - 3600]:
                del _rate_limits[k]
        dq = _rate_limits.setdefault(key, _collections.deque())
        while dq and dq[0] < now - window_secs:
            dq.popleft()
        if len(dq) >= max_calls:
            return False
        dq.append(now)
        return True

import config
import db
import telegram_notify
from bot_state import UserState, StateRegistry, Settings, TradeEvent

registry = StateRegistry()
state: UserState = registry.get_or_create("__admin__")
import queue as _queue
from blockchain_monitor import BlockchainMonitor
from tracker import RecentTrade, get_wallet_stats, get_recent_trades, compute_score, get_market_question, estimate_fill_price, estimate_sell_fill_price, get_token_midprice, get_token_best_bid, compute_wallet_correlations, get_market_resolution, get_market_category, _infer_category_from_question, get_condition_id_from_token, is_market_dead

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s – %(message)s")

_stats_sem = threading.Semaphore(5)

app = FastAPI(title="Polymarket Copy Bot")

_LOCAL_ORIGINS = ["http://localhost:8000", "http://127.0.0.1:8000"]
_allowed_origins = _LOCAL_ORIGINS + config.ALLOWED_ORIGINS
app.add_middleware(
    CORSMiddleware,
    allow_origins=_allowed_origins,
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
    allow_headers=["Content-Type"],
    allow_credentials=True,
)

from fastapi import Form
from fastapi.responses import Response, RedirectResponse
from typing import Any

_SESSION_TTL = 3600

if not config.SECRET_KEY or not config.ADMIN_USER or not config.ADMIN_PASS:
    raise RuntimeError("SECRET_KEY, ADMIN_USER and ADMIN_PASS must be set — refusing to start unauthenticated")


POLYMARKET_TAKER_FEES: dict[str, float] = {
    "crypto":      0.0180,
    "economics":   0.0150,
    "mentions":    0.0156,
    "culture":     0.0125,
    "weather":     0.0125,
    "finance":     0.0100,
    "politics":    0.0100,
    "tech":        0.0100,
    "sports":      0.0075,
    "geopolitics": 0.0000,
}
_DEFAULT_TAKER_FEE = 0.0100


def _compute_fee(category: str, price: float, notional_usdc: float) -> float:
    if not (notional_usdc > 0 and 0 < price < 1):
        return 0.0
    rate = POLYMARKET_TAKER_FEES.get((category or "").lower(), _DEFAULT_TAKER_FEE)
    return round(rate * (1.0 - price) * notional_usdc, 6)


def _calc_pnl(exit_price: float, entry_price: float, amount: float,
              entry_fee: float = 0.0, exit_fee: float = 0.0) -> tuple[float, float]:
    fees = (entry_fee or 0.0) + (exit_fee or 0.0)
    if entry_price <= 0 or amount <= 0:
        return -fees, 0.0
    gross = (exit_price - entry_price) * (amount / entry_price)
    net = gross - fees
    pct = (net / amount) * 100.0
    return net, pct


def _issue_session(uid: str) -> str:
    expires = int(time.time() + _SESSION_TTL)
    payload = f"{uid}:{expires}"
    sig = hmac.new(config.SECRET_KEY.encode(), payload.encode(), hashlib.sha256).hexdigest()
    return f"{payload}:{sig}"


def _session_uid(token: str) -> str | None:
    try:
        uid, exp_s, sig = token.rsplit(":", 2)
        expires = int(exp_s)
    except (ValueError, AttributeError):
        return None
    payload = f"{uid}:{expires}"
    expected = hmac.new(config.SECRET_KEY.encode(), payload.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        return None
    if time.time() > expires:
        return None
    return uid


def _valid_session(token: str) -> bool:
    return _session_uid(token) is not None


def _get_user_id(request: Request) -> str | None:
    return _session_uid(request.cookies.get("session", ""))


def _pk_cipher() -> Fernet:
    key = base64.urlsafe_b64encode(hashlib.sha256(config.SECRET_KEY.encode()).digest())
    return Fernet(key)


def _hydrate_user_state(ustate: UserState) -> None:
    if ustate._hydrated:
        return
    uid = ustate.user_id
    # Restore persisted per-user settings
    user_row = db.get_user_by_id(uid)
    if user_row and user_row.get("settings_json"):
        try:
            import json as _json
            saved = _json.loads(user_row["settings_json"])
            for k, v in saved.items():
                if hasattr(ustate.settings, k):
                    setattr(ustate.settings, k, v)
        except Exception:
            logger.exception("Corrupt settings_json for user %s — using defaults", uid[:8])
    if not ustate.settings.private_key and user_row and user_row.get("private_key_enc"):
        try:
            ustate.settings.private_key = _pk_cipher().decrypt(user_row["private_key_enc"].encode()).decode()
        except Exception:
            logger.warning("Could not decrypt stored private key for user %s", uid[:8])
    # Enforce config ceilings so stale/UI-saved values can't bypass the hard limit
    ustate.settings.max_price = min(ustate.settings.max_price, config.MAX_PRICE)
    ustate.settings.min_price = max(ustate.settings.min_price, config.MIN_PRICE)
    ustate._blocked_wallets = db.load_blocked_wallets(uid)
    for w in db.load_wallets(uid):
        addr = w.pop("address")
        with ustate._lock:
            ustate.tracked_wallets.setdefault(addr, w)
    saved_bal = db.load_sim_balance(uid)
    if saved_bal is not None:
        ustate.settings.sim_balance = saved_bal
    for pos in db.load_positions(uid):
        ustate.open_position(
            token_id=pos["token_id"],
            wallet=pos.get("wallet", ""),
            entry_price=pos.get("entry_price", 0.0),
            amount_usdc=pos.get("amount_usdc", 0.0),
            market_question=pos.get("market_question", ""),
            their_size=pos.get("their_size", 0.0),
            condition_id=pos.get("condition_id", ""),
            opened_at=pos.get("opened_at", 0),
            stop_loss_pct=pos.get("stop_loss_pct") or 0.50,
            entry_fee_usdc=pos.get("entry_fee_usdc", 0.0),
            mode=pos.get("mode", "sim"),
        )
        ustate.add_market_exposure(pos["token_id"], pos.get("amount_usdc", 0.0))
    from datetime import datetime as _dt, timezone as _tz
    _today = _dt.now(_tz.utc).strftime("%Y-%m-%d")
    _spent = db.load_daily_spend(uid, _today)
    with ustate._lock:
        ustate._daily_spend = _spent
        ustate._daily_spend_date = _today
    for t in db.load_trades(uid, limit=200):
        try:
            event = TradeEvent(
                id=t["id"], wallet=t["wallet"], token_id=t["token_id"],
                side=t["side"], price=t["price"], size=t["size"],
                copy_amount=t["copy_amount"], status=t["status"],
                error=t.get("error") or "",
                market_question=t.get("market_question") or "",
                mode=t.get("mode") or "sim",
                timestamp=t["timestamp"],
            )
            with ustate._lock:
                ustate.trade_log.append(event)
        except Exception:
            pass
    ustate._hydrated = True
    _closed_sum = sum(r.get("pnl_usdc") or 0 for r in db.load_closed_positions(uid))
    _start_est = ustate.settings.sim_balance - _closed_sum
    threading.Thread(target=_backfill_realized_equity, args=(uid, _start_est), daemon=True).start()


def _get_user_state(request: Request) -> UserState:
    uid = _get_user_id(request) or _admin_uid
    ustate = registry.get_or_create(uid)
    if not ustate._hydrated:
        _hydrate_user_state(ustate)
    return ustate


def _oauth_redirect_uri(provider: str) -> str:
    base = config.ALLOWED_ORIGIN.rstrip("/") if config.ALLOWED_ORIGIN else "http://localhost:8000"
    return f"{base}/auth/{provider}/callback"


def _apple_client_secret() -> str:
    now = int(time.time())
    return _jwt.encode(
        {"iss": config.APPLE_TEAM_ID, "iat": now, "exp": now + 86400,
         "aud": "https://appleid.apple.com", "sub": config.APPLE_CLIENT_ID},
        config.APPLE_PRIVATE_KEY, algorithm="ES256",
        headers={"kid": config.APPLE_KEY_ID},
    )


async def _oauth_login(request: Request, provider: str, provider_id: str,
                       email: str, display_name: str) -> "RedirectResponse":
    user = db.get_user_by_oauth(provider, provider_id)
    if not user:
        import re as _re
        base = _re.sub(r"[^a-zA-Z0-9_]", "", (email.split("@")[0] if email else display_name)) or "user"
        username, counter = base[:32], 1
        while db.get_user_by_username(username):
            username = f"{base[:28]}{counter}"
            counter += 1
        user_id = db.create_user(username, "")
        db.upsert_oauth_account(provider, provider_id, user_id, email)
        user = db.get_user_by_id(user_id)
    token = _issue_session(user["id"])
    _secure = bool(config.ALLOWED_ORIGIN and config.ALLOWED_ORIGIN.startswith("https"))
    resp = RedirectResponse(url="/dashboard", status_code=302)
    resp.set_cookie("session", token, httponly=True, samesite="lax", max_age=_SESSION_TTL, secure=_secure)
    return resp


_PUBLIC_PATHS = {"/", "/login", "/logout", "/register"}

@app.middleware("http")
async def _auth_middleware(request: Request, call_next):
    path = request.url.path
    if not config.ADMIN_USER or not config.ADMIN_PASS:
        return await call_next(request)
    if path in _PUBLIC_PATHS or path.startswith("/auth/") or path.startswith("/static/"):
        return await call_next(request)
    token = request.cookies.get("session", "")
    if _valid_session(token):
        return await call_next(request)
    if path.startswith("/api/") or path == "/ws":
        return Response(status_code=401, content="Unauthorized")
    return RedirectResponse(url="/login", status_code=302)


@app.get("/login", response_class=HTMLResponse)
def login_page():
    return HTMLResponse((STATIC / "login.html").read_text())


@app.post("/login")
def login(request: Request, username: str = Form(...), password: str = Form(...)):
    if not _check_rate_limit(f"login:{_real_ip(request)}", 5, 60):
        return RedirectResponse(url="/login?error=2", status_code=302)
    user = db.get_user_by_username(username)
    if user and user["password_hash"]:
        try:
            valid = bcrypt.checkpw(password.encode(), user["password_hash"].encode())
        except Exception:
            valid = False
        if valid:
            token = _issue_session(user["id"])
            resp = RedirectResponse(url="/dashboard", status_code=302)
            _secure = bool(config.ALLOWED_ORIGIN and config.ALLOWED_ORIGIN.startswith("https"))
            resp.set_cookie("session", token, httponly=True, samesite="lax", max_age=_SESSION_TTL, secure=_secure)
            return resp
    return RedirectResponse(url="/login?error=1", status_code=302)


@app.post("/logout")
def logout(request: Request):
    resp = RedirectResponse(url="/", status_code=302)
    resp.delete_cookie("session")
    return resp


@app.post("/register")
def register(request: Request, username: str = Form(...),
                   password: str = Form(...), confirm: str = Form(...)):
    if not _check_rate_limit(f"register:{_real_ip(request)}", 3, 300):
        return RedirectResponse(url="/login?tab=register&error=rate", status_code=302)
    username = username.strip()
    if not re.match(r"^[a-zA-Z0-9_]{3,32}$", username):
        return RedirectResponse(url="/login?tab=register&error=invalid", status_code=302)
    if password != confirm:
        return RedirectResponse(url="/login?tab=register&error=mismatch", status_code=302)
    if len(password) < 8:
        return RedirectResponse(url="/login?tab=register&error=short", status_code=302)
    if db.get_user_by_username(username):
        return RedirectResponse(url="/login?tab=register&error=taken", status_code=302)
    pw_hash = bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()
    try:
        user_id = db.create_user(username, pw_hash)
    except ValueError:
        return RedirectResponse(url="/login?tab=register&error=taken", status_code=302)
    token = _issue_session(user_id)
    _secure = bool(config.ALLOWED_ORIGIN and config.ALLOWED_ORIGIN.startswith("https"))
    resp = RedirectResponse(url="/dashboard", status_code=302)
    resp.set_cookie("session", token, httponly=True, samesite="lax", max_age=_SESSION_TTL, secure=_secure)
    return resp


@app.get("/auth/google")
def auth_google():
    if not config.GOOGLE_CLIENT_ID:
        raise HTTPException(status_code=501, detail="Google OAuth not configured")
    params = {"client_id": config.GOOGLE_CLIENT_ID, "redirect_uri": _oauth_redirect_uri("google"),
              "response_type": "code", "scope": "openid email profile", "access_type": "online"}
    return RedirectResponse(url=f"https://accounts.google.com/o/oauth2/v2/auth?{_urlencode(params)}", status_code=302)


@app.get("/auth/google/callback")
async def auth_google_callback(request: Request, code: str = ""):
    if not code:
        return RedirectResponse(url="/login?error=oauth", status_code=302)
    try:
        async with httpx.AsyncClient() as client:
            tr = await client.post("https://oauth2.googleapis.com/token", data={
                "code": code, "client_id": config.GOOGLE_CLIENT_ID,
                "client_secret": config.GOOGLE_CLIENT_SECRET,
                "redirect_uri": _oauth_redirect_uri("google"), "grant_type": "authorization_code",
            })
            tr.raise_for_status()
            ur = await client.get("https://www.googleapis.com/oauth2/v2/userinfo",
                                  headers={"Authorization": f"Bearer {tr.json()['access_token']}"})
            ur.raise_for_status()
            info = ur.json()
        return await _oauth_login(request, "google", info["id"], info.get("email", ""), info.get("name", ""))
    except Exception as exc:
        logger.warning("Google OAuth error: %s", exc)
        return RedirectResponse(url="/login?error=oauth", status_code=302)


@app.get("/auth/github")
def auth_github():
    if not config.GITHUB_CLIENT_ID:
        raise HTTPException(status_code=501, detail="GitHub OAuth not configured")
    params = {"client_id": config.GITHUB_CLIENT_ID, "redirect_uri": _oauth_redirect_uri("github"),
              "scope": "user:email"}
    return RedirectResponse(url=f"https://github.com/login/oauth/authorize?{_urlencode(params)}", status_code=302)


@app.get("/auth/github/callback")
async def auth_github_callback(request: Request, code: str = ""):
    if not code:
        return RedirectResponse(url="/login?error=oauth", status_code=302)
    try:
        async with httpx.AsyncClient() as client:
            tr = await client.post("https://github.com/login/oauth/access_token", data={
                "client_id": config.GITHUB_CLIENT_ID, "client_secret": config.GITHUB_CLIENT_SECRET,
                "code": code, "redirect_uri": _oauth_redirect_uri("github"),
            }, headers={"Accept": "application/json"})
            tr.raise_for_status()
            access_token = tr.json()["access_token"]
            ur = await client.get("https://api.github.com/user",
                                  headers={"Authorization": f"Bearer {access_token}",
                                           "Accept": "application/json"})
            ur.raise_for_status()
            info = ur.json()
            email = info.get("email") or ""
            if not email:
                er = await client.get("https://api.github.com/user/emails",
                                      headers={"Authorization": f"Bearer {access_token}",
                                               "Accept": "application/json"})
                for e in er.json():
                    if e.get("primary"):
                        email = e["email"]
                        break
        return await _oauth_login(request, "github", str(info["id"]), email, info.get("login", ""))
    except Exception as exc:
        logger.warning("GitHub OAuth error: %s", exc)
        return RedirectResponse(url="/login?error=oauth", status_code=302)


@app.get("/auth/discord")
def auth_discord():
    if not config.DISCORD_CLIENT_ID:
        raise HTTPException(status_code=501, detail="Discord OAuth not configured")
    params = {"client_id": config.DISCORD_CLIENT_ID, "redirect_uri": _oauth_redirect_uri("discord"),
              "response_type": "code", "scope": "identify email"}
    return RedirectResponse(url=f"https://discord.com/api/oauth2/authorize?{_urlencode(params)}", status_code=302)


@app.get("/auth/discord/callback")
async def auth_discord_callback(request: Request, code: str = ""):
    if not code:
        return RedirectResponse(url="/login?error=oauth", status_code=302)
    try:
        async with httpx.AsyncClient() as client:
            tr = await client.post("https://discord.com/api/oauth2/token", data={
                "client_id": config.DISCORD_CLIENT_ID, "client_secret": config.DISCORD_CLIENT_SECRET,
                "grant_type": "authorization_code", "code": code,
                "redirect_uri": _oauth_redirect_uri("discord"),
            }, headers={"Content-Type": "application/x-www-form-urlencoded"})
            tr.raise_for_status()
            ur = await client.get("https://discord.com/api/users/@me",
                                  headers={"Authorization": f"Bearer {tr.json()['access_token']}"})
            ur.raise_for_status()
            info = ur.json()
        return await _oauth_login(request, "discord", info["id"], info.get("email", ""),
                                  info.get("username", ""))
    except Exception as exc:
        logger.warning("Discord OAuth error: %s", exc)
        return RedirectResponse(url="/login?error=oauth", status_code=302)


@app.get("/auth/apple")
def auth_apple():
    if not config.APPLE_CLIENT_ID:
        raise HTTPException(status_code=501, detail="Apple Sign In not configured")
    params = {"client_id": config.APPLE_CLIENT_ID, "redirect_uri": _oauth_redirect_uri("apple"),
              "response_type": "code", "scope": "name email", "response_mode": "form_post"}
    return RedirectResponse(url=f"https://appleid.apple.com/auth/authorize?{_urlencode(params)}", status_code=302)


@app.post("/auth/apple/callback")
async def auth_apple_callback(request: Request):
    form = await request.form()
    code = form.get("code", "")
    id_token_str = form.get("id_token", "")
    if not code and not id_token_str:
        return RedirectResponse(url="/login?error=oauth", status_code=302)
    try:
        if not id_token_str:
            async with httpx.AsyncClient() as client:
                tr = await client.post("https://appleid.apple.com/auth/token", data={
                    "client_id": config.APPLE_CLIENT_ID,
                    "client_secret": _apple_client_secret(),
                    "grant_type": "authorization_code", "code": code,
                    "redirect_uri": _oauth_redirect_uri("apple"),
                })
                tr.raise_for_status()
                id_token_str = tr.json().get("id_token", "")
        header = _jwt.get_unverified_header(id_token_str)
        async with httpx.AsyncClient() as client:
            keys_resp = await client.get("https://appleid.apple.com/auth/keys")
            keys_resp.raise_for_status()
            jwks = keys_resp.json()
        from jwt.algorithms import RSAAlgorithm
        pub_key = None
        for k in jwks["keys"]:
            if k["kid"] == header.get("kid"):
                pub_key = RSAAlgorithm.from_jwk(k)
                break
        claims = _jwt.decode(id_token_str, pub_key, algorithms=["RS256"],
                             audience=config.APPLE_CLIENT_ID)
        sub = claims["sub"]
        email = claims.get("email", "")
        display_name = ""
        user_json = form.get("user", "")
        if user_json:
            import json as _json2
            ud = _json2.loads(user_json)
            fn = ud.get("name", {})
            display_name = f"{fn.get('firstName', '')} {fn.get('lastName', '')}".strip()
        return await _oauth_login(request, "apple", sub, email, display_name or email.split("@")[0])
    except Exception as exc:
        logger.warning("Apple OAuth error: %s", exc)
        return RedirectResponse(url="/login?error=oauth", status_code=302)


@app.get("/api/me")
def api_me(request: Request):
    uid = _get_user_id(request)
    if not uid:
        raise HTTPException(status_code=401)
    user = db.get_user_by_id(uid)
    if not user:
        raise HTTPException(status_code=401)
    return {"id": user["id"], "username": user["username"], "is_admin": bool(user.get("is_admin"))}


STATIC = Path(__file__).parent / "static"
STATIC.mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC), name="static")

@app.on_event("startup")
def _load_defaults() -> None:
    global _admin_uid
    db.init_db()
    if config.ADMIN_USER and config.ADMIN_PASS:
        if not db.get_user_by_username(config.ADMIN_USER):
            _pw = bcrypt.hashpw(config.ADMIN_PASS.encode(), bcrypt.gensalt()).decode()
            db.create_user(config.ADMIN_USER, _pw, is_admin=True)
    if config.DEMO_USER and config.DEMO_PASS:
        if not db.get_user_by_username(config.DEMO_USER):
            _pw = bcrypt.hashpw(config.DEMO_PASS.encode(), bcrypt.gensalt()).decode()
            db.create_user(config.DEMO_USER, _pw, is_admin=False)
    if config.ADMIN_USER:
        _admin = db.get_user_by_username(config.ADMIN_USER)
        if _admin:
            _admin_uid = _admin["id"]
            db.migrate_legacy_to_user(_admin_uid)
            global state
            state = registry.get_or_create(_admin_uid)
    state.settings.private_key = config.PRIVATE_KEY
    state.settings.copy_amount = config.COPY_AMOUNT
    state.settings.min_win_rate = config.MIN_WIN_RATE
    state.settings.min_trades = config.MIN_TRADES
    state.settings.poll_interval = config.POLL_INTERVAL
    state.settings.max_price = config.MAX_PRICE
    state.settings.min_price = config.MIN_PRICE
    state.settings.max_signal_age = config.MAX_SIGNAL_AGE
    state.settings.min_edge = config.MIN_EDGE
    state.settings.daily_spend_limit = config.DAILY_SPEND_LIMIT
    state.settings.min_wallet_bet = config.MIN_WALLET_BET
    state.settings.max_market_exposure = config.MAX_MARKET_EXPOSURE
    state.settings.global_cap = config.GLOBAL_CAP
    state.settings.stop_loss = config.STOP_LOSS
    state.settings.take_profit = config.TAKE_PROFIT
    state.settings.sim_starting_balance = config.SIM_BALANCE
    state.settings.blocked_categories = list(config.BLOCKED_CATEGORIES)
    state.settings.min_wallet_volume = config.MIN_WALLET_VOLUME
    state.settings.min_wallet_pnl = config.MIN_WALLET_PNL
    state.settings.top_wallet_multiplier = config.TOP_WALLET_MULTIPLIER
    state.settings.copy_factor   = config.COPY_FACTOR
    state.settings.max_copy_size = config.MAX_COPY_SIZE
    state.settings.min_entry = config.MIN_ENTRY
    _saved_bal = db.load_sim_balance(_admin_uid)
    state.settings.sim_balance = _saved_bal if _saved_bal is not None else config.SIM_BALANCE
    state.settings.telegram_token = config.TELEGRAM_TOKEN
    state.settings.telegram_chat_id = config.TELEGRAM_CHAT_ID
    _admin_row = db.get_user_by_id(_admin_uid)
    if _admin_row and _admin_row.get("settings_json"):
        try:
            import json as _json
            for k, v in _json.loads(_admin_row["settings_json"]).items():
                if k != "private_key" and hasattr(state.settings, k):
                    setattr(state.settings, k, v)
        except Exception:
            logger.exception("Corrupt settings_json for admin — using config defaults")
    state.settings.max_price = min(state.settings.max_price, config.MAX_PRICE)
    state.settings.min_price = max(state.settings.min_price, config.MIN_PRICE)
    if _saved_bal is not None:
        state.settings.sim_balance = _saved_bal
    state._blocked_wallets = db.load_blocked_wallets(_admin_uid)
    for w in db.load_wallets(_admin_uid):
        addr = w.pop("address")
        with state._lock:
            state.tracked_wallets[addr] = w
    threading.Thread(target=_run_inactive_cleanup, daemon=True).start()
    threading.Thread(target=_run_daily_report, daemon=True).start()
    threading.Thread(target=_run_stats_refresh, daemon=True).start()
    threading.Thread(target=_run_position_monitor, daemon=True).start()
    threading.Thread(target=_run_balance_flush, daemon=True).start()
    threading.Thread(target=_run_bot_global, daemon=True).start()
    threading.Thread(target=_run_equity_snapshotter, daemon=True).start()
    threading.Thread(target=_backfill_realized_equity, args=(_admin_uid, config.SIM_BALANCE), daemon=True).start()
    for addr in config.TRACKED_WALLETS:
        if addr not in state.tracked_wallets:
            state.add_wallet(addr)
            db.add_wallet(_admin_uid, addr)
    for t in db.load_trades(_admin_uid, limit=200):
        try:
            event = TradeEvent(
                id=t["id"], wallet=t["wallet"], token_id=t["token_id"],
                side=t["side"], price=t["price"], size=t["size"],
                copy_amount=t["copy_amount"], status=t["status"],
                error=t.get("error") or "",
                market_question=t.get("market_question") or "",
                mode=t.get("mode") or "sim",
                timestamp=t["timestamp"],
            )
            with state._lock:
                state.trade_log.append(event)
        except Exception as exc:
            logger.warning("Skipped malformed trade row id=%s: %s", t.get("id"), exc)

    for pos in db.load_positions(_admin_uid):
        cid = pos.get("condition_id", "")
        mq = pos.get("market_question", "")
        if cid:
            fresh = get_market_question(cid)
            if fresh:
                mq = fresh
                db.save_position(_admin_uid, {**pos, "market_question": mq})
        state.open_position(
            token_id=pos["token_id"],
            wallet=pos.get("wallet", ""),
            entry_price=pos.get("entry_price", 0.0),
            amount_usdc=pos.get("amount_usdc", 0.0),
            market_question=mq,
            their_size=pos.get("their_size", 0.0),
            condition_id=cid,
            opened_at=pos.get("opened_at", 0),
            stop_loss_pct=pos.get("stop_loss_pct") or 0.50,
            entry_fee_usdc=pos.get("entry_fee_usdc", 0.0),
        )
        state.add_market_exposure(pos["token_id"], pos.get("amount_usdc", 0.0))

    from datetime import datetime, timezone as _tz
    _today = datetime.now(_tz.utc).strftime("%Y-%m-%d")
    _spent = db.load_daily_spend(_admin_uid, _today)
    with state._lock:
        state._daily_spend = _spent
        state._daily_spend_date = _today
    logger.info("Restored %d open positions, daily spend=$%.2f", len(db.load_positions(_admin_uid)), _spent)
    state._hydrated = True
    if config.AUTO_START:
        state.running = True
        state.broadcast_status()
        logger.info("AUTO_START enabled — bot will be picked up by global loop")


class WalletAdd(BaseModel):
    address: str

class WalletToggle(BaseModel):
    enabled: bool

class SettingsUpdate(BaseModel):
    private_key: str | None = None
    copy_amount: float | None = None
    min_win_rate: float | None = None
    min_trades: int | None = None
    poll_interval: int | None = None
    max_price: float | None = None
    min_price: float | None = None
    max_signal_age: int | None = None
    min_edge: float | None = None
    daily_spend_limit: float | None = None
    telegram_token: str | None = None
    telegram_chat_id: str | None = None
    simulation_mode: bool | None = None
    copy_sells: bool | None = None
    min_wallet_bet: float | None = None
    max_inactivity_days: int | None = None
    max_market_exposure: float | None = None
    global_cap: float | None = None
    stop_loss: float | None = None
    take_profit: float | None = None
    sim_starting_balance: float | None = None
    daily_limit_pct: float | None = None
    blocked_categories: list[str] | None = None
    min_wallet_volume: float | None = None
    min_wallet_pnl: float | None = None
    top_wallet_multiplier: float | None = None
    copy_factor: float | None = None
    max_copy_size: float | None = None
    min_entry: float | None = None
    fees_enabled: bool | None = None



@app.get("/", response_class=HTMLResponse)
def landing() -> HTMLResponse:
    return HTMLResponse((STATIC / "landing.html").read_text())


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard() -> HTMLResponse:
    return HTMLResponse((STATIC / "index.html").read_text())



@app.get("/api/settings")
def get_settings(request: Request) -> dict:
    state = _get_user_state(request)
    s = state.settings
    return {
        "private_key": "•" * 10 if s.private_key else "",
        "copy_amount": s.copy_amount,
        "min_win_rate": s.min_win_rate,
        "min_trades": s.min_trades,
        "poll_interval": s.poll_interval,
        "max_price": s.max_price,
        "min_price": s.min_price,
        "max_signal_age": s.max_signal_age,
        "min_edge": s.min_edge,
        "daily_spend_limit": s.daily_spend_limit,
        "daily_spend_today": round(state.get_daily_spend(), 2),
        "telegram_configured": bool(s.telegram_token and s.telegram_chat_id),
        "has_key": bool(s.private_key),
        "simulation_mode": s.simulation_mode,
        "copy_sells": s.copy_sells,
        "min_wallet_bet": s.min_wallet_bet,
        "max_inactivity_days": s.max_inactivity_days,
        "max_market_exposure": s.max_market_exposure,
        "global_cap": s.global_cap,
        "total_exposure": round(state.get_total_exposure(), 2),
        "stop_loss": s.stop_loss,
        "take_profit": s.take_profit,
        "open_positions": len(state.get_open_positions()),
        "sim_balance": round(s.sim_balance, 2),
        "sim_starting_balance": round(s.sim_starting_balance, 2),
        "daily_limit_pct": s.daily_limit_pct,
        "blocked_categories": s.blocked_categories,
        "min_wallet_volume": s.min_wallet_volume,
        "min_wallet_pnl": s.min_wallet_pnl,
        "top_wallet_multiplier": s.top_wallet_multiplier,
        "copy_factor":    s.copy_factor,
        "max_copy_size":  s.max_copy_size,
        "min_entry":      s.min_entry,
        "fees_enabled":   s.fees_enabled,
    }


@app.put("/api/settings")
def update_settings(request: Request, body: SettingsUpdate) -> dict:
    state = _get_user_state(request)
    def _finite(v: float) -> bool:
        return v == v and v != float("inf") and v != float("-inf")

    if body.copy_amount is not None and (not _finite(body.copy_amount) or body.copy_amount <= 0):
        raise HTTPException(400, "copy_amount must be a finite number > 0")
    if body.poll_interval is not None and not (5 <= body.poll_interval <= 3600):
        raise HTTPException(400, "poll_interval must be 5–3600 seconds")
    if body.min_win_rate is not None and not (0.0 <= body.min_win_rate <= 1.0):
        raise HTTPException(400, "min_win_rate must be between 0.0 and 1.0")
    if body.max_price is not None and not (0.01 <= body.max_price <= config.MAX_PRICE):
        raise HTTPException(400, f"max_price must be between 0.01 and {config.MAX_PRICE}")
    if body.min_price is not None and not (config.MIN_PRICE <= body.min_price <= 1.0):
        raise HTTPException(400, f"min_price must be between {config.MIN_PRICE} and 1.0")
    if body.min_trades is not None and body.min_trades < 1:
        raise HTTPException(400, "min_trades must be >= 1")
    if body.min_edge is not None and not (0.0 <= body.min_edge <= 1.0):
        raise HTTPException(400, "min_edge must be between 0.0 and 1.0")
    if body.max_signal_age is not None and body.max_signal_age < 1:
        raise HTTPException(400, "max_signal_age must be >= 1")
    if body.daily_spend_limit is not None and (not _finite(body.daily_spend_limit) or body.daily_spend_limit < 0):
        raise HTTPException(400, "daily_spend_limit must be a finite number >= 0")
    if body.simulation_mode is False and state.settings.simulation_mode:
        import trader as _trader_mod
        _geo_err = _trader_mod.geoblock_check()
        if _geo_err:
            raise HTTPException(400, f"Live trading unavailable from this server: {_geo_err}")
    s = state.settings
    if body.private_key is not None:
        if not re.fullmatch(r'[0-9a-fA-F]{64}', body.private_key):
            raise HTTPException(400, "Invalid private key format")
        s.private_key = body.private_key
        try:
            db.save_user_private_key(state.user_id, _pk_cipher().encrypt(body.private_key.encode()).decode())
        except Exception:
            logger.exception("Failed to persist encrypted private key for user %s", state.user_id[:8])
    if body.copy_amount is not None:
        s.copy_amount = body.copy_amount
    if body.min_win_rate is not None:
        s.min_win_rate = body.min_win_rate
    if body.min_trades is not None:
        s.min_trades = body.min_trades
    if body.poll_interval is not None:
        s.poll_interval = body.poll_interval
    if body.max_price is not None:
        s.max_price = min(body.max_price, config.MAX_PRICE)
    if body.min_price is not None:
        s.min_price = max(body.min_price, config.MIN_PRICE)
    if body.max_signal_age is not None:
        s.max_signal_age = body.max_signal_age
    if body.min_edge is not None:
        s.min_edge = body.min_edge
    if body.daily_spend_limit is not None:
        s.daily_spend_limit = body.daily_spend_limit
    if body.telegram_token is not None:
        s.telegram_token = body.telegram_token
    if body.telegram_chat_id is not None:
        s.telegram_chat_id = body.telegram_chat_id
    if body.simulation_mode is not None:
        s.simulation_mode = body.simulation_mode
    if body.copy_sells is not None:
        s.copy_sells = body.copy_sells
    if body.min_wallet_bet is not None:
        if not _finite(body.min_wallet_bet) or body.min_wallet_bet < 0:
            raise HTTPException(400, "min_wallet_bet must be a finite number >= 0")
        s.min_wallet_bet = body.min_wallet_bet
    if body.max_inactivity_days is not None:
        if body.max_inactivity_days < 1:
            raise HTTPException(400, "max_inactivity_days must be >= 1")
        s.max_inactivity_days = body.max_inactivity_days
    if body.max_market_exposure is not None:
        if body.max_market_exposure < 0:
            raise HTTPException(400, "max_market_exposure must be >= 0")
        s.max_market_exposure = body.max_market_exposure
    if body.global_cap is not None:
        if not _finite(body.global_cap) or not (0.0 <= body.global_cap < 1_000_000):
            raise HTTPException(400, "global_cap must be a finite number between 0 and 1,000,000")
        s.global_cap = body.global_cap
    if body.stop_loss is not None:
        if not (0.0 <= body.stop_loss < 1.0):
            raise HTTPException(400, "stop_loss must be between 0.0 and 0.99")
        s.stop_loss = body.stop_loss
    if body.take_profit is not None:
        if body.take_profit < 0:
            raise HTTPException(400, "take_profit must be >= 0")
        s.take_profit = body.take_profit
    if body.daily_limit_pct is not None:
        if not (0.0 <= body.daily_limit_pct <= 1.0):
            raise HTTPException(400, "daily_limit_pct must be between 0.0 and 1.0")
        s.daily_limit_pct = body.daily_limit_pct
    if body.sim_starting_balance is not None:
        if body.sim_starting_balance <= 0:
            raise HTTPException(400, "sim_starting_balance must be > 0")
        s.sim_starting_balance = round(body.sim_starting_balance, 2)
        s.sim_balance = round(body.sim_starting_balance, 2)
        db.save_sim_balance(state.user_id, s.sim_balance)
        state._broadcast({"type": "sim_balance", "balance": s.sim_balance, "starting": s.sim_starting_balance})
    if body.blocked_categories is not None:
        s.blocked_categories = [c.strip() for c in body.blocked_categories if c.strip()]
    if body.min_wallet_volume is not None:
        if body.min_wallet_volume < 0:
            raise HTTPException(400, "min_wallet_volume must be >= 0")
        s.min_wallet_volume = body.min_wallet_volume
    if body.min_wallet_pnl is not None:
        s.min_wallet_pnl = body.min_wallet_pnl
    if body.top_wallet_multiplier is not None:
        if not (1.0 <= body.top_wallet_multiplier <= 10.0):
            raise HTTPException(400, "top_wallet_multiplier must be between 1.0 and 10.0")
        s.top_wallet_multiplier = body.top_wallet_multiplier
    if body.copy_factor is not None:
        if not _finite(body.copy_factor) or body.copy_factor <= 0:
            raise HTTPException(400, "copy_factor must be a finite number > 0")
        s.copy_factor = body.copy_factor
    if body.max_copy_size is not None:
        if not _finite(body.max_copy_size) or body.max_copy_size <= 0:
            raise HTTPException(400, "max_copy_size must be a finite number > 0")
        s.max_copy_size = body.max_copy_size
    if body.min_entry is not None:
        if not _finite(body.min_entry) or body.min_entry < 0:
            raise HTTPException(400, "min_entry must be a finite number >= 0")
        s.min_entry = body.min_entry
    if body.fees_enabled is not None:
        s.fees_enabled = body.fees_enabled
    # Persist per-user settings to DB so they survive restarts
    try:
        import json as _json
        _settings_payload = {
            k: v for k, v in s.__dict__.items() if k != "private_key"
        }
        db.update_user_settings(state.user_id, _json.dumps(_settings_payload))
    except Exception as _exc:
        logger.warning("Settings persist failed: %s", _exc)
    return {"ok": True}




@app.post("/api/sim/hard-reset")
def hard_reset(request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    s = state.settings
    with state._lock:
        state._open_positions.clear()
        state._market_exposure.clear()
        state.trade_log.clear()
        state._daily_spend = 0.0
        state._daily_spend_date = ""
    db.full_wipe(uid, s.sim_starting_balance)
    s.sim_balance = s.sim_starting_balance
    state._broadcast({"type": "sim_balance", "balance": s.sim_balance, "starting": s.sim_starting_balance})
    return {"ok": True, "balance": s.sim_balance}


@app.post("/api/sim/reset-balance")
def reset_sim_balance(request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    s = state.settings
    s.sim_balance = s.sim_starting_balance
    db.save_sim_balance(uid, s.sim_balance)
    state._broadcast({"type": "sim_balance", "balance": s.sim_balance, "starting": s.sim_starting_balance})
    return {"ok": True, "balance": s.sim_balance}


@app.get("/api/wallets")
def list_wallets(request: Request) -> list:
    state = _get_user_state(request)
    return state.get_wallets()


@app.get("/api/wallets/export")
def export_wallets(request: Request):
    import csv, io
    from datetime import datetime, timezone
    from fastapi.responses import StreamingResponse
    state = _get_user_state(request)
    wallets = state.get_wallets()
    now = time.time()

    with state._lock:
        enabled_scores = sorted(
            [w.get("score", 0.0) for w in state.tracked_wallets.values() if w.get("enabled", True) and (w.get("score") or 0) > 0],
            reverse=True,
        )
    boost_cutoff = enabled_scores[max(1, int(len(enabled_scores) * 0.2)) - 1] if enabled_scores else None

    fields = [
        # Identity
        "address",
        # Performance
        "win_rate_pct", "loss_rate_pct", "wins", "losses", "total_resolved",
        "pnl_usdc", "avg_ev_pct", "score",
        # Volume & sizing
        "total_volume_usdc", "avg_trade_size_usdc",
        # Correlation / clustering
        "correlation_pct",
        # Temporal
        "last_trade_ts", "last_active_date", "days_since_last_trade",
        # Flags & metadata
        "boost", "enabled", "auto_discovered", "source",
        # ML-derived labels
        "is_profitable", "is_top20pct",
    ]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    for w in wallets:
        score       = w.get("score") or 0
        win_rate    = (w.get("win_rate") or 0)
        wins        = w.get("wins", 0) or 0
        total_res   = w.get("total_resolved", 0) or 0
        losses      = max(0, total_res - wins)
        loss_rate   = round((1.0 - win_rate) * 100, 2) if total_res > 0 else ""
        vol         = w.get("total_volume_usdc") or 0
        avg_size    = round(vol / total_res, 2) if total_res > 0 else ""
        lts         = w.get("last_trade_ts") or 0
        days_ago    = round((now - lts) / 86400, 1) if lts > 0 else ""
        last_date   = datetime.fromtimestamp(lts, tz=timezone.utc).strftime("%Y-%m-%d") if lts > 0 else ""
        boost       = "YES" if (boost_cutoff and score > 0 and score >= boost_cutoff) else "NO"
        writer.writerow({
            "address":               w.get("address", ""),
            "win_rate_pct":          round(win_rate * 100, 2),
            "loss_rate_pct":         loss_rate,
            "wins":                  wins,
            "losses":                losses,
            "total_resolved":        total_res,
            "pnl_usdc":              round(w.get("pnl_usdc") or 0, 2),
            "avg_ev_pct":            round((w.get("avg_ev") or 0) * 100, 2),
            "score":                 round(score, 4),
            "total_volume_usdc":     round(vol, 2),
            "avg_trade_size_usdc":   avg_size,
            "correlation_pct":       round((w.get("correlation") or 0) * 100, 1),
            "last_trade_ts":         lts if lts > 0 else "",
            "last_active_date":      last_date,
            "days_since_last_trade": days_ago,
            "boost":                 boost,
            "enabled":               int(bool(w.get("enabled", True))),
            "auto_discovered":       int(bool(w.get("auto_discovered", False))),
            "source":                w.get("source", "manual"),
            "is_profitable":         int((w.get("pnl_usdc") or 0) > 0) if total_res > 0 else "",
            "is_top20pct":           int(boost == "YES"),
        })

    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=targets.csv"},
    )


_HEX_CHARS = frozenset("0123456789abcdef")

@app.post("/api/wallets")
def add_wallet(request: Request, body: WalletAdd) -> dict:
    if not _check_rate_limit(_real_ip(request), 20, 60):
        raise HTTPException(429, "Rate limit exceeded")
    addr = body.address.strip().lower()
    if not addr.startswith("0x") or len(addr) != 42 or not all(c in _HEX_CHARS for c in addr[2:]):
        raise HTTPException(400, "Invalid Ethereum address")
    state = _get_user_state(request)
    with state._lock:
        already_exists = addr in state.tracked_wallets
    if not already_exists:
        uid = state.user_id
        state.add_wallet(addr, {"loading": True})
        db.add_wallet(uid, addr)
        def _fetch_then_correlate(a: str) -> None:
            _fetch_and_store_stats(a)
            _recompute_correlations()
        threading.Thread(target=_fetch_then_correlate, args=(addr,), daemon=True).start()
    return {"ok": True, "address": addr}


def _validate_address(address: str) -> str:
    addr = address.strip().lower()
    if not addr.startswith("0x") or len(addr) != 42 or not all(c in _HEX_CHARS for c in addr[2:]):
        raise HTTPException(400, "Invalid Ethereum address")
    return addr


@app.patch("/api/wallets/{address}")
def toggle_wallet(address: str, body: WalletToggle, request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    addr = _validate_address(address)
    db.set_wallet_enabled(uid, addr, body.enabled)
    state.update_wallet_stats(addr, {"enabled": body.enabled})
    state._broadcast({"type": "wallet_update", "address": addr})
    return {"ok": True}


@app.delete("/api/wallets/{address}")
def remove_wallet(address: str, request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    addr = _validate_address(address)
    state.remove_wallet(addr)
    db.remove_wallet(uid, addr)
    return {"ok": True}


@app.post("/api/wallets/{address}/top")
def mark_top_wallet(address: str, request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    addr = _validate_address(address)
    state.update_wallet_stats(addr, {"top_wallet": True})
    db.update_wallet_stats(uid, addr, {"top_wallet": True})
    state._broadcast({"type": "wallet_update", "address": addr})
    return {"ok": True, "top_wallet": True}


@app.delete("/api/wallets/{address}/top")
def unmark_top_wallet(address: str, request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    addr = _validate_address(address)
    state.update_wallet_stats(addr, {"top_wallet": False})
    db.update_wallet_stats(uid, addr, {"top_wallet": False})
    state._broadcast({"type": "wallet_update", "address": addr})
    return {"ok": True, "top_wallet": False}


@app.post("/api/wallets/{address}/block")
def block_wallet(address: str, request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    addr = _validate_address(address)
    state.remove_wallet(addr)
    db.block_wallet(uid, addr)
    with state._lock:
        state._blocked_wallets.add(addr)
    return {"ok": True, "blocked": addr}


@app.delete("/api/wallets/{address}/block")
def unblock_wallet(address: str, request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    addr = _validate_address(address)
    db.unblock_wallet(uid, addr)
    with state._lock:
        state._blocked_wallets.discard(addr)
    return {"ok": True, "unblocked": addr}


@app.get("/api/wallets/blocked")
def list_blocked(request: Request) -> list:
    state = _get_user_state(request)
    with state._lock:
        return sorted(state._blocked_wallets)


@app.get("/api/wallets/{address}/stats")
def wallet_stats(address: str) -> dict:
    addr = _validate_address(address)
    threading.Thread(target=_fetch_and_store_stats, args=(addr,), daemon=True).start()
    return {"ok": True, "address": addr}


@app.get("/api/wallets/{address}/profile")
def wallet_profile_endpoint(address: str, request: Request) -> dict:
    uid = _get_user_id(request)
    if not uid:
        raise HTTPException(status_code=401, detail="Not authenticated")
    addr = _validate_address(address)
    return db.wallet_profile(uid, addr)



@app.post("/api/discover")
def discover_wallets(request: Request) -> dict:
    raise HTTPException(403, "Auto-discovery is disabled on this instance. Add wallets manually.")



@app.post("/api/wallets/purge")
def purge_underperformers(request: Request) -> dict:
    state = _get_user_state(request)
    removed = []
    with state._lock:
        wallets_snapshot = dict(state.tracked_wallets)
    for addr, info in wallets_snapshot.items():
        if not info.get("auto_discovered"):
            continue
        wr = info.get("win_rate", 0)
        resolved = info.get("total_resolved", 0)
        avg_ev = info.get("avg_ev", 0)
        is_monthly = info.get("source") == "month"
        wr_floor = 0.80 if is_monthly else state.settings.min_win_rate
        min_resolved = state.settings.min_trades
        below = resolved >= min_resolved and wr < wr_floor
        too_few = resolved < min_resolved
        negative_ev = resolved >= min_resolved and avg_ev < 0
        zero_wins = resolved > 0 and info.get("wins", 0) == 0
        if below or too_few or negative_ev or zero_wins:
            state.remove_wallet(addr)
            db.remove_wallet(state.user_id, addr)
            state._broadcast({"type": "wallet_removed", "address": addr})
            removed.append(addr)
    return {"ok": True, "removed": len(removed)}


@app.post("/api/telegram/test")
def telegram_test(request: Request) -> dict:
    if not _check_rate_limit(_real_ip(request), 5, 60):
        raise HTTPException(429, "Rate limit exceeded")
    state = _get_user_state(request)
    t = state.settings.telegram_token
    c = state.settings.telegram_chat_id
    if not t or not c:
        raise HTTPException(400, "Telegram not configured")
    telegram_notify.send(t, c, "📡 <b>Polymarket Bot</b> — Telegram alerts are working!")
    return {"ok": True}



@app.get("/api/bot/status")
def bot_status(request: Request) -> dict:
    state = _get_user_state(request)
    return {"running": state.running}


@app.post("/api/bot/start")
def bot_start(request: Request) -> dict:
    if not _check_rate_limit(_real_ip(request), 5, 60):
        raise HTTPException(429, "Rate limit exceeded")
    state = _get_user_state(request)
    if not state.settings.simulation_mode and not state.settings.private_key:
        raise HTTPException(400, "Private key is required for live trading. Enable Simulation Mode or add your key.")
    with state._lock:
        has_wallets = bool(state.tracked_wallets)
    if not has_wallets:
        raise HTTPException(400, "No wallets to track. Add at least one wallet first.")
    with state._lock:
        if state.running:
            return {"ok": True, "message": "Already running"}
        state.running = True
    state.broadcast_status()
    return {"ok": True}


@app.post("/api/bot/stop")
def bot_stop(request: Request) -> dict:
    state = _get_user_state(request)
    with state._lock:
        state.running = False
    state.broadcast_status()
    return {"ok": True}



@app.get("/api/positions")
def get_positions(request: Request, mode: str | None = None) -> list:
    state = _get_user_state(request)
    positions = state.get_open_positions()
    if mode:
        positions = [p for p in positions if p.get("mode", "sim") == mode]
    enriched = []
    for p in positions:
        mid = get_token_midprice(p["token_id"])
        enriched.append({**p, "current_price": mid})
    return enriched


@app.delete("/api/positions/{token_id}")
def close_position_manual(token_id: str, request: Request) -> dict:
    state = _get_user_state(request)
    uid = state.user_id
    pos = state.close_position(token_id)
    if pos is None:
        raise HTTPException(404, "Position not found")
    db.delete_position(uid, token_id)
    state.reduce_market_exposure(token_id, pos["amount_usdc"])
    import uuid as _uuid
    mid = get_token_midprice(token_id)
    if mid is None:
        cid = pos.get("condition_id", "")
        mid = get_market_resolution(cid, token_id) if cid else None
    entry_price = pos["entry_price"]
    voided = mid is None
    exec_price = entry_price if voided else mid
    exec_size = round(pos["amount_usdc"] / max(exec_price, 1e-9), 4)
    _pos_mode = pos.get("mode", "sim")
    _man_cat = get_market_category(pos.get("condition_id", ""))
    _man_entry_fee = pos.get("entry_fee_usdc", 0.0)
    _man_exit_fee = 0.0 if voided else (_compute_fee(_man_cat, exec_price, pos["amount_usdc"]) if state.settings.fees_enabled else 0.0)
    pnl, pnl_pct = _calc_pnl(exec_price, entry_price, pos["amount_usdc"],
                              entry_fee=_man_entry_fee, exit_fee=_man_exit_fee)
    event = TradeEvent(
        id=str(_uuid.uuid4()),
        wallet=pos["wallet"],
        token_id=token_id,
        side="SELL",
        price=exec_price,
        size=exec_size,
        copy_amount=pos["amount_usdc"],
        status="simulated" if _pos_mode == "sim" else "copied",
        error="manual close (voided at entry — no market price)" if voided else "manual close",
        market_question=pos.get("market_question", ""),
        mode=_pos_mode,
        timestamp=int(time.time()),
    )
    state.log_trade(event)
    db.save_trade(uid, event, mode=_pos_mode)
    db.save_closed_position(uid, {
        "id": str(_uuid.uuid4()),
        "wallet": pos.get("wallet", ""),
        "token_id": token_id,
        "market_question": pos.get("market_question", ""),
        "entry_price": entry_price,
        "exit_price": exec_price,
        "amount_usdc": pos["amount_usdc"],
        "pnl_usdc": round(pnl, 4),
        "pnl_pct": round(pnl_pct, 2),
        "exit_reason": "manual",
        "opened_at": pos.get("opened_at", 0),
        "closed_at": int(time.time()),
        "entry_fee_usdc": _man_entry_fee,
        "exit_fee_usdc": _man_exit_fee,
    }, mode=_pos_mode)
    if _pos_mode == "sim" and entry_price > 0:
        proceeds = round((exec_price / entry_price) * pos["amount_usdc"] - _man_exit_fee, 4)
        new_bal = state.adjust_sim_balance(proceeds)
        db.save_sim_balance(uid, new_bal)
        state._broadcast({"type": "sim_balance", "balance": new_bal, "starting": state.settings.sim_starting_balance})
    _snapshot_user_equity(uid, state)
    return {"ok": True, "pnl": round(pnl, 4)}


@app.get("/api/closed-positions")
def get_closed_positions(request: Request, mode: str | None = None) -> dict:
    uid = _get_user_state(request).user_id
    rows = db.load_closed_positions(uid, mode=mode)
    winners = [r for r in rows if r["pnl_usdc"] >= 0]
    losers  = [r for r in rows if r["pnl_usdc"] < 0]
    return {
        "winners": winners,
        "losers": losers,
        "total_winner_pnl": round(sum(r["pnl_usdc"] for r in winners), 4),
        "total_loser_pnl": round(sum(r["pnl_usdc"] for r in losers), 4),
    }


@app.get("/api/trades")
def trade_log(request: Request, mode: str | None = None) -> list:
    state = _get_user_state(request)
    return db.load_trades(state.user_id, mode=mode)


@app.get("/api/equity/history")
def equity_history(request: Request, period: str = "ALL") -> dict:
    from datetime import datetime as _dt, timezone as _tz
    uid = _get_user_id(request)
    if not uid:
        raise HTTPException(status_code=401, detail="Not authenticated")
    now = int(time.time())
    since = {
        "1D": now - 86400,
        "1W": now - 7 * 86400,
        "1M": now - 30 * 86400,
        "1Y": now - 365 * 86400,
        "YTD": int(_dt(_dt.now(_tz.utc).year, 1, 1, tzinfo=_tz.utc).timestamp()),
        "ALL": 0,
    }.get(period, 0)
    rows = db.load_balance_history(uid, since)
    if len(rows) > 120:
        step = max(len(rows) // 120, 1)
        sampled = rows[::step]
        if (len(rows) - 1) % step != 0:
            sampled.append(rows[-1])
        rows = sampled
    pnl = (rows[-1]["equity"] - rows[0]["equity"]) if len(rows) >= 2 else 0.0
    pnl_pct = (pnl / rows[0]["equity"] * 100) if (rows and rows[0]["equity"]) else 0.0
    return {
        "period": period,
        "points": [{"ts": r["ts"], "equity": r["equity"]} for r in rows],
        "start_equity": rows[0]["equity"] if rows else 0.0,
        "end_equity": rows[-1]["equity"] if rows else 0.0,
        "pnl": round(pnl, 4),
        "pnl_pct": round(pnl_pct, 2),
    }


@app.get("/api/trades/export")
def export_trades(request: Request):
    import csv
    import io
    from datetime import datetime, timezone
    from fastapi.responses import StreamingResponse
    from collections import defaultdict, deque as _deque

    ustate = _get_user_state(request)
    uid    = ustate.user_id
    now    = time.time()

    raw            = db.load_trades(uid, limit=10_000)
    closed_rows    = db.load_closed_positions(uid)
    wallet_rows    = db.load_wallets(uid)

    # Build wallet stats lookup: address → stats dict
    wallet_stats: dict[str, dict] = {}
    for wr in wallet_rows:
        addr = wr.pop("address", None) or wr.get("addr")
        if addr:
            wallet_stats[addr] = wr

    # Score cutoff for top-20% flag
    scores = sorted(
        [w.get("score", 0.0) for w in wallet_stats.values() if (w.get("score") or 0) > 0],
        reverse=True,
    )
    _boost_cutoff = scores[max(1, int(len(scores) * 0.2)) - 1] if scores else None

    # Index closed positions by token_id (FIFO queue — oldest exit matched to earliest SELL)
    _closed_by_token: dict = defaultdict(_deque)
    for cp in sorted(closed_rows, key=lambda x: x.get("closed_at") or 0):
        _closed_by_token[cp["token_id"]].append(cp)

    _cp_by_trade_id: dict = {}
    for t in sorted(raw, key=lambda x: x.get("timestamp") or 0):
        if t.get("side") == "SELL" and t.get("status") in ("copied", "simulated"):
            q = _closed_by_token.get(t.get("token_id", ""))
            if q:
                _cp_by_trade_id[t.get("id")] = q.popleft()

    _FORMULA_CHARS = frozenset("=+-@\t\r")

    def _safe(val) -> str:
        s = str(val) if val is not None else ""
        return "\t" + s if s and s[0] in _FORMULA_CHARS else s

    def _dt(ts) -> str:
        return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if ts else ""

    def enrich(t: dict) -> dict:
        ts           = t.get("timestamp") or 0
        lt           = t.get("logged_at") or 0
        price        = t.get("price") or 0
        copy_amount  = t.get("copy_amount") or 0
        side         = t.get("side", "")
        wallet       = t.get("wallet", "")
        token_id     = t.get("token_id", "")
        shares       = round(copy_amount / price, 6) if price else 0

        # Match SELL to its closed position (pre-paired chronologically)
        cp = _cp_by_trade_id.get(t.get("id")) if side == "SELL" else None

        # Timing features
        opened_at     = cp["opened_at"]    if cp and cp.get("opened_at") else 0
        closed_at     = cp["closed_at"]    if cp and cp.get("closed_at") else 0
        hold_secs     = (closed_at - opened_at) if opened_at and closed_at else ""
        hold_hours    = round(hold_secs / 3600, 3) if isinstance(hold_secs, (int, float)) else ""

        # Price/probability features
        entry_price   = round(cp["entry_price"], 6)  if cp else ""
        exit_price    = round(cp["exit_price"],  6)  if cp else ""
        pnl_usdc      = round(cp["pnl_usdc"],    4)  if cp else ""
        pnl_pct       = round(cp["pnl_pct"],     2)  if cp else ""
        exit_reason   = cp["exit_reason"]             if cp else ""
        price_move    = round((cp["exit_price"] - cp["entry_price"]) / max(cp["entry_price"], 1e-9) * 100, 2) if cp and cp.get("entry_price") else ""
        roi_pct       = round(cp["pnl_usdc"] / copy_amount * 100, 2) if cp and copy_amount else ""

        # Trader skill features (from wallet stats)
        ws             = wallet_stats.get(wallet, {})
        w_wr           = ws.get("win_rate") or 0
        w_score        = ws.get("score") or 0
        edge           = round((w_wr - price) * 100, 2) if price and side == "BUY" else ""

        return {
            # ── Identity ──────────────────────────────────
            "id":                      t.get("id", ""),
            "datetime":                _dt(ts),
            "timestamp_unix":          ts,
            "logged_at":               _dt(lt),
            "logged_at_unix":          lt,
            # ── Market ────────────────────────────────────
            "market_question":         _safe(t.get("market_question", "")),
            "token_id":                token_id,
            # ── Trade fundamentals ────────────────────────
            "wallet":                  wallet,
            "side":                    side,
            "implied_probability":     round(price, 6),   # price == prob (0–1)
            "copy_amount_usdc":        round(copy_amount, 4),
            "shares_received":         shares,
            "their_bet_usdc":          round(t["their_bet_usdc"], 2) if t.get("their_bet_usdc") else "",
            # ── Closed-position outcome ───────────────────
            "entry_price":             entry_price,
            "exit_price":              exit_price,
            "opened_at_datetime":      _dt(opened_at) if opened_at else "",
            "closed_at_datetime":      _dt(closed_at) if closed_at else "",
            "opened_at_unix":          opened_at if opened_at else "",
            "closed_at_unix":          closed_at if closed_at else "",
            "hold_duration_hours":     hold_hours,
            "price_movement_pct":      price_move,
            "pnl_usdc":                pnl_usdc,
            "pnl_pct":                 pnl_pct,
            "roi_pct":                 roi_pct,
            "exit_reason":             exit_reason,
            # ── Trader skill at time of copy ──────────────
            "wallet_win_rate_pct":     round(w_wr * 100, 2),
            "wallet_wins":             ws.get("wins", ""),
            "wallet_total_resolved":   ws.get("total_resolved", ""),
            "wallet_pnl_usdc":         round(ws.get("pnl_usdc") or 0, 2),
            "wallet_avg_ev_pct":       round((ws.get("avg_ev") or 0) * 100, 2),
            "wallet_score":            round(w_score, 4),
            "wallet_volume_usdc":      round(ws.get("total_volume_usdc") or 0, 2),
            "wallet_correlation_pct":  round((ws.get("correlation") or 0) * 100, 1),
            "wallet_is_top20pct":      int(bool(_boost_cutoff and w_score > 0 and w_score >= _boost_cutoff)),
            # ── Engineered signal features ────────────────
            "edge_pct":                edge,          # win_rate − price (alpha signal)
            "was_profitable":          int(cp["pnl_usdc"] > 0) if cp else "",
            # ── Status ────────────────────────────────────
            "status":                  t.get("status", ""),
            "error":                   _safe(t.get("error", "")),
        }

    fields = [
        # Identity
        "id", "datetime", "timestamp_unix", "logged_at", "logged_at_unix",
        # Market
        "market_question", "token_id",
        # Trade fundamentals
        "wallet", "side", "implied_probability", "copy_amount_usdc",
        "shares_received", "their_bet_usdc",
        # Closed-position outcome
        "entry_price", "exit_price",
        "opened_at_datetime", "closed_at_datetime", "opened_at_unix", "closed_at_unix",
        "hold_duration_hours", "price_movement_pct",
        "pnl_usdc", "pnl_pct", "roi_pct", "exit_reason",
        # Trader skill
        "wallet_win_rate_pct", "wallet_wins", "wallet_total_resolved",
        "wallet_pnl_usdc", "wallet_avg_ev_pct", "wallet_score",
        "wallet_volume_usdc", "wallet_correlation_pct", "wallet_is_top20pct",
        # Engineered features
        "edge_pct", "was_profitable",
        # Status
        "status", "error",
    ]

    rows = [enrich(t) for t in raw]
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=polymarket_trades.csv"},
    )



@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    origin = ws.headers.get("origin", "")
    if origin and origin not in frozenset(_allowed_origins):
        await ws.close(code=1008)
        return
    if config.ADMIN_USER and config.ADMIN_PASS:
        token = ws.cookies.get("session", "")
        if not _valid_session(token):
            await ws.close(code=1008)
            return
    await ws.accept()
    loop = asyncio.get_running_loop()
    queue: asyncio.Queue = asyncio.Queue()
    _ws_uid = _session_uid(ws.cookies.get("session", "")) or _admin_uid
    _ws_state = registry.get_or_create(_ws_uid)
    if not _ws_state._hydrated:
        _hydrate_user_state(_ws_state)
    _ws_state.register_listener(loop, queue)
    try:
        while True:
            try:
                msg = await asyncio.wait_for(queue.get(), timeout=20)
                await ws.send_text(msg)
            except asyncio.TimeoutError:
                await ws.send_text('{"type":"ping"}')
    except WebSocketDisconnect:
        pass
    finally:
        _ws_state.unregister_listener(queue)



def _run_daily_report() -> None:
    from datetime import datetime, timezone, timedelta
    while True:
        now = datetime.now(timezone.utc)
        next_midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        time.sleep((next_midnight - now).total_seconds())

        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
        for ustate in registry.all_users():
            t = ustate.settings.telegram_token
            c = ustate.settings.telegram_chat_id
            if not t or not c:
                continue
            try:
                trades = db.load_trades_for_date(ustate.user_id, yesterday)
            except Exception as exc:
                logger.error("Daily report: failed to load trades for %s: %s", ustate.user_id[:8], exc)
                continue

            copied = [x for x in trades if x["status"] == "copied"]
            simmed = [x for x in trades if x["status"] == "simulated"]
            failed = [x for x in trades if x["status"] == "failed"]
            buys = [x for x in trades if x.get("side", "BUY") == "BUY"]
            active = copied if copied else simmed
            spent = sum(x["copy_amount"] for x in active if x.get("side", "BUY") == "BUY")
            avg_price = (sum(x["price"] for x in buys) / len(buys)) if buys else 0.0

            from collections import Counter
            wallet_counts = Counter(x["wallet"] for x in trades)
            top_wallet = wallet_counts.most_common(1)
            top_line = f"🦾 Top wallet: <code>{top_wallet[0][0][:10]}…</code> ({top_wallet[0][1]} trades)\n" if top_wallet else ""

            sim_label = " <i>(sim mode)</i>" if ustate.settings.simulation_mode else ""
            msg = (
                f"🖥️ <b>Daily Summary — {yesterday}</b>{sim_label}\n\n"
                f"✅ Copied: <b>{len(copied)}</b>  🟡 Simulated: <b>{len(simmed)}</b>  ❌ Failed: <b>{len(failed)}</b>\n"
                f"⚙️ Spent: <b>${spent:.2f}</b>\n"
                f"📡 Avg buy price: <b>{avg_price*100:.1f}¢</b>\n"
                f"{top_line}"
            ) if trades else f"🖥️ <b>Daily Summary — {yesterday}</b>\n\nNo trades recorded today."

            telegram_notify.send(t, c, msg)


def _recompute_correlations() -> None:
    all_conditions: dict[str, set] = {}
    for ustate in registry.all_users():
        with ustate._lock:
            for addr, info in ustate.tracked_wallets.items():
                all_conditions.setdefault(addr, set()).update(info.get("traded_conditions", []))
    correlations = compute_wallet_correlations(all_conditions)
    for ustate in registry.all_users():
        for addr, corr in correlations.items():
            ustate.update_wallet_stats(addr, {"correlation": corr})
    logger.info("Correlations recomputed for %d wallets", len(correlations))


def _run_stats_refresh() -> None:
    INTERVAL = 6 * 3600
    while True:
        time.sleep(INTERVAL)
        all_addrs: set[str] = set()
        for ustate in registry.all_users():
            with ustate._lock:
                all_addrs.update(ustate.tracked_wallets.keys())
        if not all_addrs:
            continue
        addrs = list(all_addrs)
        logger.info("Periodic stats refresh: checking %d wallets", len(addrs))
        for addr in addrs:
            _fetch_and_store_stats(addr)
            time.sleep(1)

        _recompute_correlations()
        logger.info("Periodic stats refresh complete")


def _run_inactive_cleanup() -> None:
    while True:
        time.sleep(86400)
        for ustate in registry.all_users():
            try:
                days = ustate.settings.max_inactivity_days
                removed = db.remove_inactive_wallets(ustate.user_id, days=days)
                for addr in removed:
                    ustate.remove_wallet(addr)
                    logger.info("Auto-removed inactive wallet %s (no trades in %dd)", addr, days)
                if removed:
                    ustate._broadcast({"type": "wallets_removed", "addresses": removed, "reason": f"inactive_{days}d"})
            except Exception as exc:
                logger.error("Inactive wallet cleanup failed for %s: %s", ustate.user_id[:8], exc)


def _run_balance_flush() -> None:
    while True:
        time.sleep(30)
        for ustate in registry.all_users():
            try:
                db.save_sim_balance(ustate.user_id, ustate.settings.sim_balance)
            except Exception as exc:
                logger.error("Balance flush failed for %s: %s", ustate.user_id[:8], exc)


_CONFIRMATIONS_REQUIRED = 3
_CONFIRMATIONS_STOP_LOSS = 2
_MAX_EXIT_SLIPPAGE = 0.05


def _evaluate_trigger(mid: float, entry_price: float, pos_sl: float, tp: float) -> str | None:
    if mid >= 0.97:
        return "near_win"
    if pos_sl > 0 and mid < entry_price * (1 - pos_sl):
        return "stop_loss"
    if tp > 0 and mid > entry_price * (1 + tp):
        return "take_profit"
    return None


def _snapshot_user_equity(uid: str, ustate: "UserState") -> None:
    try:
        cash = ustate.settings.sim_balance
        pos_value = round(sum(p.get("amount_usdc", 0) for p in ustate.get_open_positions()), 4)
        equity = round(cash + pos_value, 4)
        db.save_balance_snapshot(uid, int(time.time()), round(cash, 4), pos_value, equity)
    except Exception:
        pass


def _backfill_realized_equity(uid: str, starting_balance: float) -> None:
    try:
        if db.load_balance_history(uid, 0):
            return
        rows = db.load_closed_positions(uid)
        if not rows:
            return
        rows.sort(key=lambda r: r["closed_at"] or 0)
        equity = starting_balance
        for r in rows:
            equity += r.get("pnl_usdc") or 0
            db.save_balance_snapshot(uid, r["closed_at"], round(equity, 4), 0.0, round(equity, 4))
    except Exception as exc:
        logger.warning("Equity backfill %s: %s", uid[:8], exc)


def _run_equity_snapshotter() -> None:
    while True:
        time.sleep(300)
        for ustate in registry.all_users():
            _snapshot_user_equity(ustate.user_id, ustate)


def _close_user_position(ustate: "UserState", pos: dict, mid: float, reason: str, sim: bool, trader_inst) -> None:
    uid = ustate.user_id
    token_id = pos["token_id"]
    entry_price = pos["entry_price"]
    amount = pos["amount_usdc"]
    condition_id = pos.get("condition_id", "")

    status = "simulated"
    error = ""
    if not sim and trader_inst and reason != "resolved":
        from tracker import RecentTrade as _RT
        exit_trade = _RT(
            wallet=pos["wallet"], token_id=token_id, condition_id="",
            side="SELL", price=mid, size=amount / max(mid, 1e-9), timestamp=int(time.time()),
        )
        resp = trader_inst.copy_trade(exit_trade, amount=amount / max(entry_price, 1e-9))
        status = "copied" if (resp and resp.get("success")) else "failed"
        error = "" if status == "copied" else (resp.get("errorMsg", "unknown") if resp else "no response")

    _cls_cat = get_market_category(condition_id) if condition_id else ""
    _cls_entry_fee = pos.get("entry_fee_usdc", 0.0)
    _cls_exit_fee = _compute_fee(_cls_cat, mid, amount) if ustate.settings.fees_enabled else 0.0
    pnl_usdc, pnl_pct = _calc_pnl(mid, entry_price, amount,
                                   entry_fee=_cls_entry_fee, exit_fee=_cls_exit_fee)

    new_bal = None
    if sim and entry_price > 0:
        proceeds = round((mid / entry_price) * amount - _cls_exit_fee, 4)
        new_bal = ustate.adjust_sim_balance(proceeds)

    import uuid as _uuid2
    db.close_position_atomic(uid, {
        "id": str(_uuid2.uuid4()),
        "wallet": pos["wallet"],
        "token_id": token_id,
        "market_question": pos.get("market_question", ""),
        "entry_price": entry_price,
        "exit_price": mid,
        "amount_usdc": amount,
        "pnl_usdc": round(pnl_usdc, 4),
        "pnl_pct": round(pnl_pct, 2),
        "exit_reason": reason,
        "opened_at": pos.get("opened_at", 0),
        "closed_at": int(time.time()),
        "entry_fee_usdc": _cls_entry_fee,
        "exit_fee_usdc": _cls_exit_fee,
    }, token_id, new_bal, mode="sim" if sim else "live")

    ustate.close_position(token_id)
    ustate.reduce_market_exposure(token_id, amount)
    if new_bal is not None:
        ustate._broadcast({"type": "sim_balance", "balance": new_bal, "starting": ustate.settings.sim_starting_balance})
    _snapshot_user_equity(uid, ustate)

    import uuid as _uuid
    event = TradeEvent(
        id=str(_uuid.uuid4()),
        wallet=pos["wallet"],
        token_id=token_id,
        side="SELL",
        price=mid,
        size=amount / max(mid, 1e-9),
        copy_amount=amount,
        status=status,
        error=error,
        market_question=pos.get("market_question", ""),
        mode="sim" if sim else "live",
        timestamp=int(time.time()),
    )
    ustate.log_trade(event)
    db.save_trade(uid, event, mode="sim" if sim else "live")

    tg_token = ustate.settings.telegram_token
    tg_chat = ustate.settings.telegram_chat_id
    if tg_token and tg_chat:
        import html as _html
        q = _html.escape(pos.get("market_question") or token_id[:20] + "…")
        _fee_total = _cls_entry_fee + _cls_exit_fee
        _fee_line = f"\n⚙️ Fees: <b>${_fee_total:.4f}</b>" if _fee_total > 0 else ""
        msg = (
            f"{'🟡' if sim else '🔴'} <b>[EXIT – {'✅ RESOLVED' if reason == 'resolved' else '⚡ NEAR WIN' if reason == 'near_win' else '💀 PRICE FLOOR' if reason == 'price_floor' else '📋 COPY SELL' if reason == 'copy_sell' else reason.upper()}]</b>\n"
            f"🎴 {q}\n"
            f"📡 Entry: {entry_price*100:.1f}¢ → Exit: {mid*100:.1f}¢\n"
            f"💎 Net PnL: <b>${pnl_usdc:+.2f}</b>"
            + _fee_line
        )
        telegram_notify.send(tg_token, tg_chat, msg)


def _monitor_user_positions(ustate: "UserState", _mon_traders: dict, _mon_pks: dict, _confirmations: dict) -> None:
    sl = ustate.settings.stop_loss
    tp = ustate.settings.take_profit

    positions = ustate.get_open_positions()
    if not positions:
        return

    sim = ustate.settings.simulation_mode
    uid = ustate.user_id
    trader_inst = None
    if not sim and ustate.settings.private_key:
        pk = ustate.settings.private_key
        if _mon_traders.get(uid) is None or pk != _mon_pks.get(uid):
            try:
                from trader import Trader
                _mon_traders[uid] = Trader(private_key=pk)
                _mon_pks[uid] = pk
            except Exception as exc:
                logger.error("Position monitor: trader init failed for %s: %s", uid[:8], exc)
                return
        trader_inst = _mon_traders[uid]
    else:
        _mon_traders.pop(uid, None)
        _mon_pks.pop(uid, None)

    for pos in positions:
        token_id = pos["token_id"]
        entry_price = pos["entry_price"]
        if entry_price <= 0:
            logger.warning("Skipping position %s: entry_price=%s is invalid", token_id[:12], entry_price)
            continue
        amount = pos["amount_usdc"]
        condition_id = pos.get("condition_id", "")

        mid = None
        reason = None

        if condition_id:
            resolved_price = get_market_resolution(condition_id, token_id)
            if resolved_price is not None:
                mid = resolved_price
                reason = "resolved"

        if reason is None:
            mid = get_token_midprice(token_id)

        if reason is None and mid is None:
            best_bid = get_token_best_bid(token_id)
            if best_bid is not None:
                if best_bid >= 0.90:
                    mid = best_bid
                    reason = "near_win"
                else:
                    pos_sl = pos.get("stop_loss_pct") or sl
                    if pos_sl > 0 and best_bid < entry_price * (1 - pos_sl):
                        mid = best_bid
                        reason = "stop_loss"

        if reason is None:
            if mid is None:
                if is_market_dead(token_id):
                    cid_to_check = condition_id or get_condition_id_from_token(token_id)
                    settled = get_market_resolution(cid_to_check, token_id) if cid_to_check else None
                    if settled is not None:
                        mid = settled
                        reason = "resolved"
                    else:
                        logger.warning("Market dead but resolution unknown for %s — deferring close", token_id[:12])
                        continue
                else:
                    _confirmations.pop((uid, token_id), None)
                    continue
            else:
                pos_sl = pos.get("stop_loss_pct") or sl
                current_reason = _evaluate_trigger(mid, entry_price, pos_sl, tp)
                if current_reason is None:
                    _confirmations.pop((uid, token_id), None)
                    continue
                pending_reason, count = _confirmations.get((uid, token_id), (None, 0))
                if current_reason == pending_reason:
                    count += 1
                else:
                    count = 1
                _confirmations[(uid, token_id)] = (current_reason, count)
                required = _CONFIRMATIONS_STOP_LOSS if current_reason == "stop_loss" else _CONFIRMATIONS_REQUIRED
                logger.debug(
                    "Exit confirmation %d/%d (%s) token=%s mid=%.4f entry=%.4f",
                    count, required, current_reason, token_id[:12], mid, entry_price,
                )
                if count < required:
                    continue
                reason = current_reason
                _confirmations.pop((uid, token_id), None)

        if reason != "resolved" and not sim:
            executable = estimate_sell_fill_price(token_id, amount)
            if executable is None or executable < mid * (1 - _MAX_EXIT_SLIPPAGE):
                logger.warning(
                    "Exit deferred (thin book) token=%s mid=%.4f executable=%s",
                    token_id[:12], mid, f"{executable:.4f}" if executable is not None else "None",
                )
                continue

        logger.info(
            "EXIT triggered (%s) token=%s entry=%.3f current=%.3f",
            reason, token_id[:12], entry_price, mid,
        )

        _close_user_position(ustate, pos, mid, reason, sim, trader_inst)


def _run_position_monitor() -> None:
    CHECK_INTERVAL = 10
    _mon_traders: dict[str, Any] = {}
    _mon_pks: dict[str, str] = {}
    _confirmations: dict[tuple, tuple] = {}
    while True:
        time.sleep(CHECK_INTERVAL)
        try:
            users = registry.all_users()
        except Exception:
            logger.exception("Position monitor: failed to list users")
            continue
        for ustate in users:
            try:
                _monitor_user_positions(ustate, _mon_traders, _mon_pks, _confirmations)
            except Exception:
                logger.exception("Position monitor error for user %s", ustate.user_id[:8])


def _fetch_and_store_stats(address: str) -> None:
    with _stats_sem:
        _do_fetch_and_store_stats(address)


def _do_fetch_and_store_stats(address: str) -> None:
    try:
        stats = get_wallet_stats(address)
        d = {
            "win_rate": round(stats.win_rate, 4),
            "wins": stats.wins,
            "total_resolved": stats.total_resolved,
            "pnl_usdc": round(stats.pnl_usdc, 2),
            "total_volume_usdc": round(stats.total_volume_usdc, 2),
            "avg_ev": round(stats.avg_ev, 4),
            "score": 0.0,
            "traded_conditions": list(stats.traded_condition_ids),
            "loading": False,
        }
        days_inactive = (time.time() - stats.last_trade_ts) / 86400 if stats.last_trade_ts > 0 else 0

        for ustate in registry.all_users():
            with ustate._lock:
                if address not in ustate.tracked_wallets:
                    continue
            uid = ustate.user_id
            last_ts = db.get_last_trade_ts(uid, address)
            d["score"] = compute_score(stats.win_rate, stats.total_volume_usdc, last_ts, stats.avg_ev)
            ustate.update_wallet_stats(address, d)
            db.update_wallet_stats(uid, address, d)

            removal_min = max(3, ustate.settings.min_trades // 2)
            zero_wins = d["total_resolved"] > 0 and stats.wins == 0
            below_threshold = d["total_resolved"] >= removal_min and stats.win_rate < ustate.settings.min_win_rate
            negative_ev = d["total_resolved"] >= removal_min and stats.avg_ev < 0
            too_inactive = stats.last_trade_ts > 0 and days_inactive > ustate.settings.max_inactivity_days
            with ustate._lock:
                w_meta = ustate.tracked_wallets.get(address, {})
                is_auto = w_meta.get("auto_discovered", False)
                is_monthly = w_meta.get("source") == "month"
            if is_monthly:
                below_threshold = d["total_resolved"] >= removal_min and stats.win_rate < 0.80
            if (zero_wins or below_threshold or negative_ev or too_inactive) and is_auto:
                if too_inactive:
                    reason = f"inactive {int(days_inactive)}d > {ustate.settings.max_inactivity_days}d limit"
                elif zero_wins:
                    reason = "0 wins"
                elif negative_ev:
                    reason = f"avg_ev={stats.avg_ev*100:.1f}% < 0"
                else:
                    reason = f"win_rate={stats.win_rate*100:.1f}% < {ustate.settings.min_win_rate*100:.1f}% min"
                logger.info("Auto-removed %s for user %s (%s)", address, uid[:8], reason)
                ustate.remove_wallet(address)
                db.remove_wallet(uid, address)
                ustate._broadcast({"type": "wallet_removed", "address": address})
            else:
                ustate._broadcast({"type": "wallet_update", "address": address})
    except Exception as exc:
        logger.error("Stats fetch failed for %s: %s", address, exc)
        for ustate in registry.all_users():
            with ustate._lock:
                if address in ustate.tracked_wallets:
                    ustate.tracked_wallets[address]["error"] = str(exc)
                    ustate.tracked_wallets[address]["loading"] = False


_fail_alert_times: dict[str, float] = {}
_fail_alert_lock = threading.Lock()


def _process_signal_for_user(
    ustate: "UserState",
    trade: "RecentTrade",
    tid: str,
    wallet_info: dict,
    seen_times: dict,
    seen_lock: "threading.Lock",
    traders_cache: dict,
) -> None:
    uid = ustate.user_id
    sim = ustate.settings.simulation_mode
    wallet = trade.wallet
    _DEDUP_WINDOW = 1800

    # Per-user dedup
    _now = time.time()
    with seen_lock:
        _already_seen = _now - seen_times.get(tid, 0) < _DEDUP_WINDOW
        if not _already_seen and len(seen_times) > 10000:
            _cutoff = _now - _DEDUP_WINDOW
            for _k in [k for k, v in seen_times.items() if v <= _cutoff]:
                del seen_times[_k]
    if _already_seen:
        return

    age_minutes = (int(time.time()) - trade.timestamp) / 60
    if age_minutes > ustate.settings.max_signal_age:
        logger.info("Skip [%s] %s age=%.1fm > max=%.1fm", uid[:8], wallet[:10], age_minutes, ustate.settings.max_signal_age)
        return

    if trade.side == "SELL":
        if not ustate.settings.copy_sells:
            logger.info("Skip [%s] %s SELL — copy_sells disabled", uid[:8], wallet[:10])
            return
        pos = next((p for p in ustate.get_open_positions() if p["token_id"] == trade.token_id), None)
        if pos is None:
            with seen_lock:
                seen_times[tid] = time.time()
            return
        if not sim and traders_cache.get(uid) is None:
            logger.warning("Skip [%s] %s SELL — no trader available for live exit", uid[:8], wallet[:10])
            return
        mid = get_token_midprice(trade.token_id)
        if mid is None:
            mid = trade.price
        logger.info(
            "EXIT triggered (copy_sell) [%s] token=%.12s… entry=%.3f exit=%.3f",
            uid[:8], trade.token_id, pos["entry_price"], mid,
        )
        _close_user_position(ustate, pos, mid, "copy_sell", sim, None if sim else traders_cache.get(uid))
        with seen_lock:
            seen_times[tid] = time.time()
        return

    _cat = get_market_category(trade.condition_id) if trade.condition_id else ""
    if not _cat and trade.market_question:
        _cat = _infer_category_from_question(trade.market_question)
    if ustate.settings.blocked_categories:
        if _cat and any(_cat.lower() == b.lower() for b in ustate.settings.blocked_categories):
            logger.info("Skip [%s] %s blocked category=%s", uid[:8], wallet[:10], _cat)
            return

    their_bet = round(trade.price * trade.size, 2)
    if ustate.settings.min_wallet_bet > 0 and their_bet < ustate.settings.min_wallet_bet:
        logger.info("Skip [%s] %s bet=$%.2f < min=$%.2f", uid[:8], wallet[:10], their_bet, ustate.settings.min_wallet_bet)
        return

    win_rate = wallet_info.get("win_rate", 0.0)

    w_volume = wallet_info.get("total_volume_usdc") or 0.0
    w_pnl = wallet_info.get("pnl_usdc") or 0.0
    if ustate.settings.min_wallet_volume > 0 and w_volume < ustate.settings.min_wallet_volume:
        logger.info("Skip [%s] %s volume=$%.0f < min=$%.0f", uid[:8], wallet[:10], w_volume, ustate.settings.min_wallet_volume)
        return
    if ustate.settings.min_wallet_pnl > 0 and w_pnl < ustate.settings.min_wallet_pnl:
        logger.info("Skip [%s] %s pnl=$%.0f < min=$%.0f", uid[:8], wallet[:10], w_pnl, ustate.settings.min_wallet_pnl)
        return

    edge = 0.0

    if trade.side == "BUY":
        if trade.price > ustate.settings.max_price or trade.price < ustate.settings.min_price:
            logger.info("Skip [%s] %s price=%.3f outside [%.2f, %.2f]", uid[:8], wallet[:10], trade.price, ustate.settings.min_price, ustate.settings.max_price)
            return
        edge = win_rate - trade.price
        if edge < ustate.settings.min_edge:
            logger.info("Skip [%s] %s edge=%.3f < min=%.3f (win_rate=%.3f price=%.3f)", uid[:8], wallet[:10], edge, ustate.settings.min_edge, win_rate, trade.price)
            return
        open_pos_list = ustate.get_open_positions()
        open_pos = {p["token_id"] for p in open_pos_list}
        if trade.token_id in open_pos:
            logger.info("Skip [%s] %s already in position token=%.12s…", uid[:8], wallet[:10], trade.token_id)
            return
        if trade.condition_id:
            open_cids = {p["condition_id"] for p in open_pos_list if p.get("condition_id")}
            if trade.condition_id in open_cids:
                logger.info("Skip [%s] %s already in market cid=%.12s…", uid[:8], wallet[:10], trade.condition_id)
                return

    with ustate._lock:
        if wallet not in ustate.tracked_wallets:
            logger.info("Skip [%s] %s wallet not tracked", uid[:8], wallet[:10])
            return

    logger.info("Signal [%s] %s %s token=%.12s…", uid[:8], wallet[:10], trade.side, trade.token_id)

    amount = round(min(
            ustate.settings.copy_factor * math.sqrt(their_bet),
            ustate.settings.max_copy_size,
        ), 2)

    correlation = wallet_info.get("correlation", 0.0)
    if correlation > 0.7:
        scale = 1.0 - (correlation - 0.7) / 0.3 * 0.5
        amount = round(amount * scale, 4)

    if ustate.settings.min_entry > 0 and amount < ustate.settings.min_entry:
        logger.info("Skip [%s] %s amount=$%.2f < min_entry=$%.2f", uid[:8], wallet[:10], amount, ustate.settings.min_entry)
        return

    _limit = ustate.settings.daily_spend_limit
    if trade.side == "BUY" and _limit > 0:
        _spent = ustate.get_daily_spend()
        if _spent + amount > _limit:
            logger.info(
                "Skip [%s] %s daily limit: spent=$%.2f + $%.2f > $%.2f",
                uid[:8], wallet[:10], _spent, amount, _limit,
            )
            return

    if sim and trade.side == "BUY" and ustate.settings.sim_balance < amount:
        logger.info("Skip [%s] %s insufficient sim balance $%.2f < $%.2f", uid[:8], wallet[:10], ustate.settings.sim_balance, amount)
        return

    fill_price = trade.price
    trader = traders_cache.get(uid)
    if trade.side == "BUY" and not sim:
        estimated = estimate_fill_price(trade.token_id, "BUY", amount)
        if estimated is None:
            return
        slippage_edge = win_rate - estimated
        if slippage_edge < ustate.settings.min_edge:
            return
        fill_price = estimated
        if fill_price > ustate.settings.max_price or fill_price < ustate.settings.min_price:
            return

    approved = 0.0
    if trade.side == "BUY":
        approved = ustate.try_reserve_exposure(
            trade.token_id, amount,
            global_cap=ustate.settings.global_cap,
            per_market_cap=ustate.settings.max_market_exposure,
        )
        if approved == 0.0:
            return
        if approved != amount:
            amount = approved

    with seen_lock:
        seen_times[tid] = time.time()

    _sim_miss = False
    _sim_degraded = False
    if sim and trade.side == "BUY":
        if _random.random() < 0.04:
            _sim_miss = True
        else:
            noise = _random.uniform(0, 0.008) * fill_price
            fill_price = round(min(fill_price + noise, 0.999), 6)
            if fill_price > ustate.settings.max_price:
                _sim_miss = True
            elif win_rate - fill_price < ustate.settings.min_edge:
                _sim_degraded = True

    if sim:
        if _sim_miss:
            status, error = "failed", "sim: missed (latency/competition)"
        elif _sim_degraded:
            status, error = "failed", f"sim: fill degraded to {fill_price:.3f} (latency slippage)"
        else:
            status, error = "simulated", ""
    else:
        if trader is None:
            status, error = "failed", "no trader available"
        else:
            resp = trader.copy_trade(trade, amount=amount)
            status = "copied" if (resp and resp.get("success")) else "failed"
            error = "" if status == "copied" else (resp.get("errorMsg", "unknown") if resp else "no response")

    market_question = trade.market_question or get_market_question(trade.condition_id)
    exec_price = fill_price
    exec_size = round(amount / exec_price, 4) if exec_price > 0 else trade.size
    event = TradeEvent(
        id=tid,
        wallet=wallet,
        token_id=trade.token_id,
        side=trade.side,
        price=exec_price,
        size=exec_size,
        copy_amount=amount,
        their_bet_usdc=their_bet,
        status=status,
        error=error,
        market_question=market_question,
        mode="sim" if sim else "live",
        timestamp=trade.timestamp,
    )
    ustate.log_trade(event)
    db.save_trade(uid, event, mode="sim" if sim else "live")

    if not sim and status == "failed":
        ustate._broadcast({"type": "error", "message": f"Live order failed: {error}"})
        _fnow = time.time()
        with _fail_alert_lock:
            _alert_due = _fnow - _fail_alert_times.get(uid, 0) > 1800
            if _alert_due:
                _fail_alert_times[uid] = _fnow
        if _alert_due and ustate.settings.telegram_token and ustate.settings.telegram_chat_id:
            import html as _fhtml
            telegram_notify.send(
                ustate.settings.telegram_token,
                ustate.settings.telegram_chat_id,
                f"🔴 <b>[LIVE ORDER FAILED]</b> {trade.side}\n"
                f"🎴 {_fhtml.escape(market_question or trade.token_id[:20] + '…')}\n"
                f"⚠️ {_fhtml.escape(error)}",
            )

    if status in ("copied", "simulated"):
        if trade.side == "BUY":
            entry_fee = _compute_fee(_cat, exec_price, amount) if ustate.settings.fees_enabled else 0.0
            _trade_mode = "sim" if sim else "live"
            _pos_data = {
                "token_id": trade.token_id, "wallet": wallet, "entry_price": exec_price,
                "amount_usdc": amount, "their_size": trade.size, "market_question": market_question,
                "condition_id": trade.condition_id, "opened_at": int(time.time()),
                "stop_loss_pct": 0.50, "entry_fee_usdc": entry_fee,
            }
            ustate.open_position(**_pos_data, mode=_trade_mode)
            db.save_position(uid, _pos_data, mode=_trade_mode)
            _snapshot_user_equity(uid, ustate)
            ustate.record_spend(amount)
            if sim:
                new_bal = ustate.adjust_sim_balance(-(amount + entry_fee))
                db.save_sim_balance(uid, new_bal)
                ustate._broadcast({"type": "sim_balance", "balance": new_bal, "starting": ustate.settings.sim_starting_balance})
    elif trade.side == "BUY" and approved > 0:
        ustate.reduce_market_exposure(trade.token_id, approved)

    tg_token = ustate.settings.telegram_token
    tg_chat  = ustate.settings.telegram_chat_id
    if tg_token and tg_chat and status in ("copied", "simulated"):
        import html as _html
        question = _html.escape(market_question or trade.token_id[:20] + "…")
        orig_spend = trade.price * trade.size
        label = "SIM" if sim else status.upper()
        edge_line = f"📡 Price: {trade.price*100:.1f}¢  |  Edge: <b>{edge*100:+.1f}%</b>\n"
        _tg_fee = _compute_fee(_cat, exec_price, amount) if ustate.settings.fees_enabled else 0.0
        _fee_line = f"⚙️ Fee: <b>${_tg_fee:.4f}</b>\n" if _tg_fee > 0 else ""
        msg = (
            f"{'🟡' if sim else '🟢'} <b>[{label}]</b> {trade.side}\n"
            f"🎴 {question}\n"
            f"💎 You: <b>${amount:.2f}</b>  |  Them: <b>${orig_spend:.2f}</b>\n"
            + edge_line
            + _fee_line +
            f"🔮 Win rate: {win_rate*100:.1f}%\n"
            f"🦾 {wallet[:10]}…\n"
            f"⏳ Daily spend: ${ustate.get_daily_spend():.2f}"
            + (f" / ${ustate.settings.daily_spend_limit:.2f}" if ustate.settings.daily_spend_limit > 0 else "")
        )
        threading.Thread(target=telegram_notify.send, args=(tg_token, tg_chat, msg), daemon=True).start()


def _run_bot_global() -> None:
    from concurrent.futures import ThreadPoolExecutor, as_completed

    logger.info("Global bot loop started.")

    _DEDUP_WINDOW = 1800
    cursors: dict[str, int] = {}
    last_polled: dict[str, float] = {}
    poll_failures: dict[str, int] = {}
    HOT_INTERVAL  = 30
    COLD_INTERVAL = 60
    HOT_WINDOW    = 86400
    BACKOFF_AFTER = 3       # consecutive failures before backing off
    BACKOFF_SECS  = 300     # 5 min cooldown

    per_user_seen: dict[str, dict] = {}
    _seen_lock = threading.Lock()

    traders_cache: dict[str, Any] = {}
    _traders_lock = threading.Lock()

    _bot_pool = ThreadPoolExecutor(max_workers=20)

    import os as _os
    _bc_queue: _queue.Queue = _queue.Queue()
    _bc_monitor = BlockchainMonitor(
        on_trade=lambda t: _bc_queue.put(t),
        wss_url=_os.getenv("POLYGON_WSS", "wss://polygon-bor-rpc.publicnode.com"),
    )
    _bc_monitor.set_wallets([])
    _bc_monitor.start()

    def _fetch_wallet(wallet: str, cursor: int):
        try:
            return wallet, get_recent_trades(wallet, since=cursor), None
        except Exception as exc:
            return wallet, [], exc

    def _tick() -> None:
        active_users = registry.all_active()
        global_wallet_map = registry.get_global_wallet_set()

        if not active_users:
            time.sleep(2)
            return

        # Sync traders cache: init or remove per-user Trader instances
        with _traders_lock:
            active_uids = {u.user_id for u in active_users}
            for uid in list(traders_cache.keys()):
                if uid not in active_uids:
                    del traders_cache[uid]
            for ustate in active_users:
                if not ustate.settings.simulation_mode and ustate.settings.private_key:
                    pk = ustate.settings.private_key
                    existing = traders_cache.get(ustate.user_id)
                    if existing is None or getattr(existing, "_pk", None) != pk:
                        try:
                            from trader import Trader
                            t = Trader(private_key=pk)
                            t._pk = pk
                            traders_cache[ustate.user_id] = t
                        except Exception as exc:
                            logger.error("Trader init failed for %s: %s", ustate.user_id[:8], exc)
                            ustate._broadcast({"type": "error", "message": "Trader init failed — check your private key in Settings."})
                else:
                    traders_cache.pop(ustate.user_id, None)

        now = time.time()
        wallet_infos: dict[str, dict] = {}
        for addr, user_ids in global_wallet_map.items():
            for ustate in active_users:
                if ustate.user_id in user_ids:
                    with ustate._lock:
                        info = dict(ustate.tracked_wallets.get(addr, {}))
                    wallet_infos[addr] = info
                    break

        for dead in set(cursors) - set(wallet_infos):
            del cursors[dead]
        for dead in set(last_polled) - set(wallet_infos):
            del last_polled[dead]
        for dead in set(poll_failures) - set(wallet_infos):
            del poll_failures[dead]
        with _seen_lock:
            for dead_uid in set(per_user_seen) - {u.user_id for u in active_users}:
                del per_user_seen[dead_uid]

        _bc_monitor.set_wallets(list(wallet_infos.keys()))

        _bc_results: list[tuple[str, list, None]] = []
        while True:
            try:
                _bc_trade = _bc_queue.get_nowait()
                _bc_results.append((_bc_trade.wallet, [_bc_trade], None))
            except _queue.Empty:
                break
        if _bc_results:
            logger.info("🔗 %d blockchain trade(s) injected from queue", len(_bc_results))
            for _bcw, _bct, _ in _bc_results:
                if _bct:
                    cursors[_bcw] = max(cursors.get(_bcw, 0), int(time.time()))

        due_wallets = []
        for w, info in wallet_infos.items():
            if w not in cursors:
                cursors[w] = int(now)
            last_trade_ts = info.get("last_trade_ts", 0) or 0
            is_hot = (now - last_trade_ts) < HOT_WINDOW
            interval = HOT_INTERVAL if is_hot else COLD_INTERVAL
            failures = poll_failures.get(w, 0)
            if failures >= BACKOFF_AFTER:
                interval = max(interval, BACKOFF_SECS)
            if now - last_polled.get(w, 0) >= interval:
                due_wallets.append(w)

        results: list[tuple[str, list, Exception | None]] = []
        if due_wallets:
            futures = {_bot_pool.submit(_fetch_wallet, w, cursors[w]): w for w in due_wallets}
            for future in as_completed(futures):
                r = future.result()
                results.append(r)
                last_polled[r[0]] = now

        for wallet, new_trades, exc in (_bc_results + results):
            if exc:
                poll_failures[wallet] = poll_failures.get(wallet, 0) + 1
                if poll_failures[wallet] <= BACKOFF_AFTER:
                    logger.warning("Poll error for %s (%d): %s", wallet[:10], poll_failures[wallet], exc)
                continue
            poll_failures.pop(wallet, None)

            if new_trades:
                latest = max(t.timestamp for t in new_trades)
                latest = min(latest, int(time.time()) + 60)
                cursors[wallet] = max(cursors.get(wallet, 0), latest)

            for trade in new_trades:
                # Resolve condition_id and market_question for blockchain-sourced trades
                if not trade.condition_id and trade.token_id:
                    trade.condition_id = get_condition_id_from_token(trade.token_id)
                if not trade.market_question and trade.condition_id:
                    trade.market_question = get_market_question(trade.condition_id)

                tid = f"{wallet}:{trade.token_id}:{trade.side}:{trade.timestamp}"
                wallet_info = wallet_infos.get(wallet, {})

                for uid in global_wallet_map.get(wallet, []):
                    ustate = registry.get_or_create(uid)
                    if not ustate.running:
                        continue
                    u_seen = per_user_seen.setdefault(uid, {})
                    try:
                        _process_signal_for_user(
                            ustate, trade, tid, wallet_info,
                            u_seen, _seen_lock, traders_cache,
                        )
                    except Exception as exc:
                        logger.error("Signal processing error for user %s: %s", uid[:8], exc)

        if due_wallets or _bc_results:
            sleep_s = 0.1
        else:
            if wallet_infos:
                next_due = min(
                    last_polled.get(w, 0) + (HOT_INTERVAL if (time.time() - (wi.get("last_trade_ts", 0) or 0)) < HOT_WINDOW else COLD_INTERVAL)
                    for w, wi in wallet_infos.items()
                )
                sleep_s = max(0.1, min(next_due - time.time(), 2.0))
            else:
                sleep_s = 2.0
        time.sleep(sleep_s)

    while True:
        try:
            _tick()
        except Exception:
            logger.exception("Global bot loop tick failed")
            time.sleep(5)


def _run_bot() -> None:
    _run_bot_global()
