from __future__ import annotations

import json
import os
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

import psycopg2
from psycopg2 import pool as _pg_pool
from psycopg2.extras import RealDictCursor

DATABASE_URL = os.getenv("DATABASE_URL", "")

_pool: _pg_pool.ThreadedConnectionPool | None = None
_pool_lock = threading.Lock()


def _get_pool() -> _pg_pool.ThreadedConnectionPool:
    global _pool
    if _pool is None:
        with _pool_lock:
            if _pool is None:
                _pool = _pg_pool.ThreadedConnectionPool(1, 10, DATABASE_URL)
    return _pool


class _Cur:
    """Wraps psycopg2 cursor so execute() returns self, matching sqlite3 behaviour."""

    def __init__(self, cur):
        self._c = cur

    def execute(self, sql, params=()):
        self._c.execute(sql, params)
        return self

    def fetchall(self):
        return self._c.fetchall()

    def fetchone(self):
        return self._c.fetchone()


@contextmanager
def _db():
    p = _get_pool()
    conn = p.getconn()
    try:
        cur = _Cur(conn.cursor(cursor_factory=RealDictCursor))
        yield cur
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            p.putconn(conn, close=bool(conn.closed))
        except Exception:
            pass


def init_db() -> None:
    with _db() as conn:
        _wcols = {
            r["column_name"]
            for r in conn.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name='wallets' AND table_schema='public'"
            ).fetchall()
        }
        _migrate = bool(_wcols) and "user_id" not in _wcols
        if _migrate:
            for _t in ("wallets", "blocked_wallets", "positions", "trades", "closed_positions", "kv"):
                try:
                    conn.execute(f"ALTER TABLE {_t} RENAME TO _v1_{_t}")
                except Exception:
                    pass

        conn.execute("""
            CREATE TABLE IF NOT EXISTS kv (
                user_id TEXT NOT NULL DEFAULT '__admin__',
                key     TEXT NOT NULL,
                value   TEXT,
                PRIMARY KEY (user_id, key)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS wallets (
                user_id  TEXT    NOT NULL DEFAULT '__admin__',
                address  TEXT    NOT NULL,
                stats    TEXT    DEFAULT '{}',
                enabled  INTEGER DEFAULT 1,
                added_at INTEGER,
                PRIMARY KEY (user_id, address)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS blocked_wallets (
                user_id    TEXT    NOT NULL DEFAULT '__admin__',
                address    TEXT    NOT NULL,
                blocked_at INTEGER,
                PRIMARY KEY (user_id, address)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS positions (
                user_id         TEXT NOT NULL DEFAULT '__admin__',
                token_id        TEXT NOT NULL,
                wallet          TEXT,
                entry_price     DOUBLE PRECISION,
                amount_usdc     DOUBLE PRECISION,
                their_size      DOUBLE PRECISION,
                market_question TEXT DEFAULT '',
                condition_id    TEXT DEFAULT '',
                opened_at       INTEGER,
                stop_loss_pct   DOUBLE PRECISION DEFAULT 0,
                PRIMARY KEY (user_id, token_id)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS trades (
                id              TEXT PRIMARY KEY,
                user_id         TEXT NOT NULL DEFAULT '__admin__',
                wallet          TEXT,
                token_id        TEXT,
                side            TEXT,
                price           DOUBLE PRECISION,
                size            DOUBLE PRECISION,
                copy_amount     DOUBLE PRECISION,
                their_bet_usdc  DOUBLE PRECISION DEFAULT 0,
                status          TEXT,
                error           TEXT,
                market_question TEXT DEFAULT '',
                timestamp       INTEGER,
                logged_at       INTEGER
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS closed_positions (
                id              TEXT PRIMARY KEY,
                user_id         TEXT NOT NULL DEFAULT '__admin__',
                wallet          TEXT,
                token_id        TEXT,
                market_question TEXT DEFAULT '',
                entry_price     DOUBLE PRECISION,
                exit_price      DOUBLE PRECISION,
                amount_usdc     DOUBLE PRECISION,
                pnl_usdc        DOUBLE PRECISION,
                pnl_pct         DOUBLE PRECISION,
                exit_reason     TEXT,
                opened_at       INTEGER,
                closed_at       INTEGER
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trades_uid_ts ON trades(user_id, timestamp)"
        )
        conn.execute("ALTER TABLE trades ADD COLUMN IF NOT EXISTS their_bet_usdc DOUBLE PRECISION DEFAULT 0")
        conn.execute("ALTER TABLE positions ADD COLUMN IF NOT EXISTS entry_fee_usdc DOUBLE PRECISION DEFAULT 0")
        conn.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS entry_fee_usdc DOUBLE PRECISION DEFAULT 0")
        conn.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS exit_fee_usdc DOUBLE PRECISION DEFAULT 0")
        conn.execute("ALTER TABLE trades ADD COLUMN IF NOT EXISTS mode TEXT DEFAULT 'sim'")
        conn.execute("ALTER TABLE positions ADD COLUMN IF NOT EXISTS mode TEXT DEFAULT 'sim'")
        conn.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS mode TEXT DEFAULT 'sim'")
        conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS private_key_enc TEXT DEFAULT ''")
        _real_cols = conn.execute(
            "SELECT table_name, column_name FROM information_schema.columns "
            "WHERE table_schema='public' AND data_type='real' "
            "AND table_name IN ('positions','trades','closed_positions','balance_snapshots')"
        ).fetchall()
        for _rc in _real_cols:
            conn.execute(
                f"ALTER TABLE {_rc['table_name']} ALTER COLUMN {_rc['column_name']} TYPE DOUBLE PRECISION"
            )
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id               TEXT PRIMARY KEY,
                username         TEXT UNIQUE NOT NULL,
                password_hash    TEXT NOT NULL DEFAULT '',
                is_admin         INTEGER DEFAULT 0,
                created_at       INTEGER,
                private_key_enc  TEXT DEFAULT '',
                telegram_token   TEXT DEFAULT '',
                telegram_chat_id TEXT DEFAULT '',
                settings_json    TEXT DEFAULT '{}'
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS oauth_accounts (
                provider    TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                user_id     TEXT NOT NULL,
                email       TEXT DEFAULT '',
                PRIMARY KEY (provider, provider_id)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS balance_snapshots (
                id             SERIAL PRIMARY KEY,
                user_id        TEXT    NOT NULL,
                ts             INTEGER NOT NULL,
                cash           DOUBLE PRECISION    NOT NULL,
                position_value DOUBLE PRECISION    NOT NULL,
                equity         DOUBLE PRECISION    NOT NULL
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_balance_snapshots_user_ts "
            "ON balance_snapshots(user_id, ts)"
        )

        if _migrate:
            _copy_ops = [
                ("wallets",
                 "user_id, address, stats, enabled, added_at",
                 "'__admin__', address, stats, enabled, added_at"),
                ("blocked_wallets",
                 "user_id, address, blocked_at",
                 "'__admin__', address, blocked_at"),
                ("positions",
                 "user_id, token_id, wallet, entry_price, amount_usdc, their_size, "
                 "market_question, condition_id, opened_at, stop_loss_pct",
                 "'__admin__', token_id, wallet, entry_price, amount_usdc, their_size, "
                 "COALESCE(market_question,''), COALESCE(condition_id,''), opened_at, "
                 "COALESCE(stop_loss_pct, 0)"),
                ("trades",
                 "id, user_id, wallet, token_id, side, price, size, copy_amount, "
                 "status, error, market_question, timestamp, logged_at",
                 "id, '__admin__', wallet, token_id, side, price, size, copy_amount, "
                 "status, error, COALESCE(market_question,''), timestamp, logged_at"),
                ("closed_positions",
                 "id, user_id, wallet, token_id, market_question, entry_price, "
                 "exit_price, amount_usdc, pnl_usdc, pnl_pct, exit_reason, opened_at, closed_at",
                 "id, '__admin__', wallet, token_id, COALESCE(market_question,''), entry_price, "
                 "exit_price, amount_usdc, pnl_usdc, pnl_pct, exit_reason, opened_at, closed_at"),
                ("kv",
                 "user_id, key, value",
                 "'__admin__', key, value"),
            ]
            for _t, _cols, _src in _copy_ops:
                try:
                    conn.execute(
                        f"INSERT INTO {_t} ({_cols}) SELECT {_src} FROM _v1_{_t} ON CONFLICT DO NOTHING"
                    )
                except Exception:
                    pass
            for _t in ("wallets", "blocked_wallets", "positions", "trades", "closed_positions", "kv"):
                conn.execute(f"DROP TABLE IF EXISTS _v1_{_t}")


def migrate_legacy_to_user(real_user_id: str) -> None:
    with _db() as conn:
        for _t in ("wallets", "blocked_wallets", "positions", "trades", "closed_positions", "kv"):
            try:
                conn.execute(f"UPDATE {_t} SET user_id=%s WHERE user_id='__admin__'", (real_user_id,))
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Wallets
# ---------------------------------------------------------------------------

def add_wallet(user_id: str, address: str) -> None:
    with _db() as conn:
        conn.execute(
            "INSERT INTO wallets (user_id, address, stats, enabled, added_at) VALUES (%s, %s, '{}', 1, %s) "
            "ON CONFLICT DO NOTHING",
            (user_id, address.lower(), int(time.time())),
        )


def remove_wallet(user_id: str, address: str) -> None:
    with _db() as conn:
        conn.execute("DELETE FROM wallets WHERE user_id=%s AND address=%s", (user_id, address.lower()))


def update_wallet_stats(user_id: str, address: str, stats: dict) -> None:
    addr = address.lower()
    with _db() as conn:
        conn.execute(
            "INSERT INTO wallets (user_id, address, stats, enabled, added_at) VALUES (%s, %s, %s, 1, %s) "
            "ON CONFLICT (user_id, address) DO UPDATE SET "
            "stats=(COALESCE(NULLIF(wallets.stats, ''), '{}')::jsonb || EXCLUDED.stats::jsonb)::text",
            (user_id, addr, json.dumps(stats), int(time.time())),
        )


def set_wallet_enabled(user_id: str, address: str, enabled: bool) -> None:
    with _db() as conn:
        conn.execute("UPDATE wallets SET enabled=%s WHERE user_id=%s AND address=%s",
                     (int(enabled), user_id, address.lower()))


def load_wallets(user_id: str) -> list[dict]:
    with _db() as conn:
        rows = conn.execute(
            "SELECT address, stats, enabled FROM wallets WHERE user_id=%s ORDER BY added_at ASC",
            (user_id,),
        ).fetchall()
    result = []
    for row in rows:
        stats = json.loads(row["stats"]) if row["stats"] else {}
        result.append({"address": row["address"], "enabled": bool(row["enabled"]), **stats})
    return result


def remove_inactive_wallets(user_id: str, days: int = 30) -> list[str]:
    cutoff = int(time.time()) - days * 86400
    with _db() as conn:
        rows = conn.execute("""
            SELECT w.address FROM wallets w
            WHERE w.user_id = %s
              AND w.added_at IS NOT NULL
              AND w.added_at < %s
              AND (w.stats::jsonb)->>'auto_discovered' IN ('1', 'true')
              AND COALESCE(
                (SELECT MAX(t.timestamp) FROM trades t
                 WHERE t.wallet = w.address AND t.user_id = w.user_id), 0
              ) < %s
        """, (user_id, cutoff, cutoff)).fetchall()
        removed = [row["address"] for row in rows]
        if removed:
            placeholders = ",".join(["%s"] * len(removed))
            conn.execute(
                f"DELETE FROM wallets WHERE user_id=%s AND address IN ({placeholders})",
                [user_id] + removed,
            )
    return removed


# ---------------------------------------------------------------------------
# Blocked wallets
# ---------------------------------------------------------------------------

def block_wallet(user_id: str, address: str) -> None:
    with _db() as conn:
        conn.execute(
            "INSERT INTO blocked_wallets (user_id, address, blocked_at) VALUES (%s, %s, %s) "
            "ON CONFLICT (user_id, address) DO UPDATE SET blocked_at=EXCLUDED.blocked_at",
            (user_id, address.lower(), int(time.time())),
        )
        conn.execute("DELETE FROM wallets WHERE user_id=%s AND address=%s", (user_id, address.lower()))


def unblock_wallet(user_id: str, address: str) -> None:
    with _db() as conn:
        conn.execute("DELETE FROM blocked_wallets WHERE user_id=%s AND address=%s",
                     (user_id, address.lower()))


def load_blocked_wallets(user_id: str) -> set[str]:
    with _db() as conn:
        rows = conn.execute("SELECT address FROM blocked_wallets WHERE user_id=%s", (user_id,)).fetchall()
    return {row["address"] for row in rows}


# ---------------------------------------------------------------------------
# Trades
# ---------------------------------------------------------------------------

def save_trade(user_id: str, event, mode: str = "sim") -> None:
    with _db() as conn:
        conn.execute(
            """INSERT INTO trades
               (id, user_id, wallet, token_id, side, price, size, copy_amount,
                their_bet_usdc, status, error, market_question, timestamp, logged_at, mode)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT DO NOTHING""",
            (
                event.id, user_id, event.wallet, event.token_id, event.side,
                event.price, event.size, event.copy_amount,
                getattr(event, "their_bet_usdc", 0),
                event.status, event.error,
                getattr(event, "market_question", ""),
                event.timestamp, int(time.time()), mode,
            ),
        )


def get_last_trade_ts(user_id: str, address: str) -> int:
    with _db() as conn:
        row = conn.execute(
            "SELECT MAX(timestamp) as ts FROM trades WHERE user_id=%s AND wallet=%s",
            (user_id, address.lower()),
        ).fetchone()
    return int(row["ts"]) if row and row["ts"] else 0


def load_trades_for_date(user_id: str, date_str: str) -> list[dict]:
    day = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start = int(day.timestamp())
    end = start + 86400
    with _db() as conn:
        rows = conn.execute(
            "SELECT * FROM trades WHERE user_id=%s AND timestamp >= %s AND timestamp < %s",
            (user_id, start, end),
        ).fetchall()
    return [dict(row) for row in rows]


def load_trades(user_id: str, limit: int = 200, mode: str | None = None) -> list[dict]:
    with _db() as conn:
        if mode:
            rows = conn.execute(
                "SELECT * FROM trades WHERE user_id=%s AND mode=%s ORDER BY timestamp DESC LIMIT %s",
                (user_id, mode, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM trades WHERE user_id=%s ORDER BY timestamp DESC LIMIT %s",
                (user_id, limit),
            ).fetchall()
    return [dict(row) for row in rows]


def load_daily_spend(user_id: str, date_str: str) -> float:
    day = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start = int(day.timestamp())
    end = start + 86400
    with _db() as conn:
        row = conn.execute(
            "SELECT COALESCE(SUM(copy_amount), 0) as total FROM trades "
            "WHERE user_id=%s AND timestamp >= %s AND timestamp < %s "
            "AND side='BUY' AND status IN ('copied', 'simulated')",
            (user_id, start, end),
        ).fetchone()
    return float(row["total"]) if row else 0.0


# ---------------------------------------------------------------------------
# Positions
# ---------------------------------------------------------------------------

def save_position(user_id: str, pos: dict, mode: str = "sim") -> None:
    with _db() as conn:
        conn.execute(
            """INSERT INTO positions
               (user_id, token_id, wallet, entry_price, amount_usdc, their_size,
                market_question, condition_id, opened_at, stop_loss_pct, entry_fee_usdc, mode)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (user_id, token_id) DO UPDATE SET
                 wallet=EXCLUDED.wallet,
                 entry_price=EXCLUDED.entry_price,
                 amount_usdc=EXCLUDED.amount_usdc,
                 their_size=EXCLUDED.their_size,
                 market_question=EXCLUDED.market_question,
                 condition_id=EXCLUDED.condition_id,
                 opened_at=EXCLUDED.opened_at,
                 stop_loss_pct=EXCLUDED.stop_loss_pct,
                 entry_fee_usdc=EXCLUDED.entry_fee_usdc,
                 mode=EXCLUDED.mode""",
            (
                user_id,
                pos["token_id"], pos.get("wallet", ""),
                pos.get("entry_price", 0.0), pos.get("amount_usdc", 0.0),
                pos.get("their_size", 0.0), pos.get("market_question", ""),
                pos.get("condition_id", ""), pos.get("opened_at", int(time.time())),
                pos.get("stop_loss_pct", 0.0), pos.get("entry_fee_usdc", 0.0), mode,
            ),
        )


def delete_position(user_id: str, token_id: str) -> None:
    with _db() as conn:
        conn.execute("DELETE FROM positions WHERE user_id=%s AND token_id=%s", (user_id, token_id))


def update_position_amount(user_id: str, token_id: str, amount_usdc: float) -> None:
    with _db() as conn:
        conn.execute("UPDATE positions SET amount_usdc=%s WHERE user_id=%s AND token_id=%s",
                     (amount_usdc, user_id, token_id))


def load_positions(user_id: str, mode: str | None = None) -> list[dict]:
    with _db() as conn:
        if mode:
            rows = conn.execute(
                "SELECT * FROM positions WHERE user_id=%s AND mode=%s", (user_id, mode)
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM positions WHERE user_id=%s", (user_id,)).fetchall()
    return [dict(row) for row in rows]


def clear_all_positions(user_id: str, new_sim_balance: float) -> None:
    with _db() as conn:
        conn.execute("DELETE FROM positions WHERE user_id=%s", (user_id,))
        conn.execute(
            "INSERT INTO kv (user_id, key, value) VALUES (%s, 'sim_balance', %s) "
            "ON CONFLICT (user_id, key) DO UPDATE SET value=EXCLUDED.value",
            (user_id, str(new_sim_balance)),
        )


def full_wipe(user_id: str, new_sim_balance: float) -> None:
    with _db() as conn:
        conn.execute("DELETE FROM positions WHERE user_id=%s", (user_id,))
        conn.execute("DELETE FROM closed_positions WHERE user_id=%s", (user_id,))
        conn.execute("DELETE FROM trades WHERE user_id=%s", (user_id,))
        conn.execute(
            "INSERT INTO kv (user_id, key, value) VALUES (%s, 'sim_balance', %s) "
            "ON CONFLICT (user_id, key) DO UPDATE SET value=EXCLUDED.value",
            (user_id, str(new_sim_balance)),
        )


def close_position_atomic(user_id: str, record: dict, token_id: str,
                          new_sim_balance: float | None = None, mode: str = "sim") -> None:
    with _db() as conn:
        conn.execute(
            """INSERT INTO closed_positions
               (id, user_id, wallet, token_id, market_question, entry_price, exit_price,
                amount_usdc, pnl_usdc, pnl_pct, exit_reason, opened_at, closed_at,
                entry_fee_usdc, exit_fee_usdc, mode)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT DO NOTHING""",
            (
                record["id"], user_id, record.get("wallet", ""), record["token_id"],
                record.get("market_question", ""),
                record["entry_price"], record["exit_price"],
                record["amount_usdc"], record["pnl_usdc"], record["pnl_pct"],
                record["exit_reason"],
                record.get("opened_at", 0), record["closed_at"],
                record.get("entry_fee_usdc", 0.0), record.get("exit_fee_usdc", 0.0), mode,
            ),
        )
        conn.execute("DELETE FROM positions WHERE user_id=%s AND token_id=%s", (user_id, token_id))
        if new_sim_balance is not None:
            conn.execute(
                "INSERT INTO kv (user_id, key, value) VALUES (%s, 'sim_balance', %s) "
                "ON CONFLICT (user_id, key) DO UPDATE SET value=EXCLUDED.value",
                (user_id, str(new_sim_balance)),
            )


# ---------------------------------------------------------------------------
# Closed positions
# ---------------------------------------------------------------------------

def save_closed_position(user_id: str, record: dict, mode: str = "sim") -> None:
    with _db() as conn:
        conn.execute(
            """INSERT INTO closed_positions
               (id, user_id, wallet, token_id, market_question, entry_price, exit_price,
                amount_usdc, pnl_usdc, pnl_pct, exit_reason, opened_at, closed_at,
                entry_fee_usdc, exit_fee_usdc, mode)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT DO NOTHING""",
            (
                record["id"], user_id, record.get("wallet", ""), record["token_id"],
                record.get("market_question", ""),
                record["entry_price"], record["exit_price"],
                record["amount_usdc"], record["pnl_usdc"], record["pnl_pct"],
                record["exit_reason"],
                record.get("opened_at", 0), record["closed_at"],
                record.get("entry_fee_usdc", 0.0), record.get("exit_fee_usdc", 0.0),
                mode,
            ),
        )


def load_closed_positions(user_id: str, mode: str | None = None) -> list[dict]:
    with _db() as conn:
        if mode:
            rows = conn.execute(
                "SELECT * FROM closed_positions WHERE user_id=%s AND mode=%s ORDER BY closed_at DESC",
                (user_id, mode),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM closed_positions WHERE user_id=%s ORDER BY closed_at DESC",
                (user_id,),
            ).fetchall()
    return [dict(row) for row in rows]


def wallet_profile(user_id: str, address: str) -> dict:
    with _db() as conn:
        row = conn.execute("""
            SELECT
                COUNT(*) AS total_trades,
                COALESCE(SUM(pnl_usdc), 0) AS total_pnl_usdc,
                SUM(CASE WHEN pnl_usdc < 0 THEN 1 ELSE 0 END) AS losing_trades,
                SUM(CASE WHEN pnl_usdc > 0 THEN 1 ELSE 0 END) AS wins,
                MAX(CASE WHEN pnl_pct > 0 THEN pnl_pct END) AS biggest_win_pct,
                MIN(CASE WHEN pnl_pct < 0 THEN pnl_pct END) AS biggest_loss_pct
            FROM closed_positions
            WHERE user_id=%s AND wallet=%s
        """, (user_id, address)).fetchone()
        failed = conn.execute(
            "SELECT COUNT(*) FROM trades WHERE user_id=%s AND wallet=%s AND status='failed'",
            (user_id, address),
        ).fetchone()["count"]
    wins = row["wins"] or 0
    losing = row["losing_trades"] or 0
    denom = wins + losing
    return {
        "address": address,
        "total_pnl_usdc": round(row["total_pnl_usdc"] or 0, 4),
        "total_trades": row["total_trades"],
        "losing_trades": losing,
        "failed_trades": failed,
        "biggest_win_pct": round(row["biggest_win_pct"], 2) if row["biggest_win_pct"] is not None else None,
        "biggest_loss_pct": round(row["biggest_loss_pct"], 2) if row["biggest_loss_pct"] is not None else None,
        "win_rate": round(wins / denom * 100, 1) if denom > 0 else None,
    }


# ---------------------------------------------------------------------------
# Sim balance / KV
# ---------------------------------------------------------------------------

def save_sim_balance(user_id: str, balance: float) -> None:
    with _db() as conn:
        conn.execute(
            "INSERT INTO kv (user_id, key, value) VALUES (%s, 'sim_balance', %s) "
            "ON CONFLICT (user_id, key) DO UPDATE SET value=EXCLUDED.value",
            (user_id, str(balance)),
        )


def load_sim_balance(user_id: str) -> float | None:
    with _db() as conn:
        row = conn.execute(
            "SELECT value FROM kv WHERE user_id=%s AND key='sim_balance'", (user_id,)
        ).fetchone()
    return float(row["value"]) if row else None


# ---------------------------------------------------------------------------
# Users
# ---------------------------------------------------------------------------

def create_user(username: str, password_hash: str, is_admin: bool = False) -> str:
    user_id = str(uuid.uuid4())
    try:
        with _db() as conn:
            conn.execute(
                "INSERT INTO users (id, username, password_hash, is_admin, created_at) VALUES (%s, %s, %s, %s, %s)",
                (user_id, username, password_hash, int(is_admin), int(time.time())),
            )
    except psycopg2.IntegrityError:
        raise ValueError(f"username already exists: {username}")
    return user_id


def get_user_by_username(username: str) -> dict | None:
    with _db() as conn:
        row = conn.execute("SELECT * FROM users WHERE username=%s", (username,)).fetchone()
    return dict(row) if row else None


def get_user_by_id(user_id: str) -> dict | None:
    with _db() as conn:
        row = conn.execute("SELECT * FROM users WHERE id=%s", (user_id,)).fetchone()
    return dict(row) if row else None


def get_user_by_oauth(provider: str, provider_id: str) -> dict | None:
    with _db() as conn:
        row = conn.execute(
            "SELECT u.* FROM users u JOIN oauth_accounts o ON u.id=o.user_id "
            "WHERE o.provider=%s AND o.provider_id=%s",
            (provider, provider_id),
        ).fetchone()
    return dict(row) if row else None


def upsert_oauth_account(provider: str, provider_id: str, user_id: str, email: str) -> None:
    with _db() as conn:
        conn.execute(
            "INSERT INTO oauth_accounts (provider, provider_id, user_id, email) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (provider, provider_id) DO UPDATE SET user_id=EXCLUDED.user_id, email=EXCLUDED.email",
            (provider, provider_id, user_id, email),
        )


def update_user_settings(user_id: str, settings_json: str) -> None:
    with _db() as conn:
        conn.execute("UPDATE users SET settings_json=%s WHERE id=%s", (settings_json, user_id))


def save_user_private_key(user_id: str, enc_key: str) -> None:
    with _db() as conn:
        conn.execute("UPDATE users SET private_key_enc=%s WHERE id=%s", (enc_key, user_id))


def load_all_users() -> list[dict]:
    with _db() as conn:
        rows = conn.execute("SELECT * FROM users ORDER BY created_at ASC").fetchall()
    return [dict(row) for row in rows]


def save_balance_snapshot(user_id: str, ts: int, cash: float, position_value: float, equity: float) -> None:
    with _db() as conn:
        conn.execute(
            "INSERT INTO balance_snapshots (user_id, ts, cash, position_value, equity) VALUES (%s,%s,%s,%s,%s)",
            (user_id, ts, cash, position_value, equity),
        )


def load_balance_history(user_id: str, since_ts: int) -> list[dict]:
    with _db() as conn:
        rows = conn.execute(
            "SELECT ts, cash, position_value, equity FROM balance_snapshots "
            "WHERE user_id=%s AND ts>=%s ORDER BY ts ASC",
            (user_id, since_ts),
        ).fetchall()
    return [dict(row) for row in rows]
