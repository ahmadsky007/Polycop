# POLYCOP

![Python](https://img.shields.io/badge/Python-3.12-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115-green)
![Docker](https://img.shields.io/badge/Docker-Ready-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/github/license/ahmadsky007/Polycop)
![GitHub stars](https://img.shields.io/github/stars/ahmadsky007/Polycop)
![GitHub forks](https://img.shields.io/github/forks/ahmadsky007/Polycop)

**Prediction-market intelligence and copy-trading for [Polymarket](https://polymarket.com).**

POLYCOP watches proven Polymarket wallets, filters their activity through
configurable quality gates, and mirrors the trades worth copying onto your own
wallet — with risk limits, a live web dashboard, and Telegram alerts. It runs
in **simulation mode** (paper trading) or **live mode** (real USDC on Polygon).

> ⚠️ **Financial risk.** This software places real orders with real money when
> run in live mode. Prediction markets are volatile and you can lose your entire
> stake. Use a dedicated hot wallet, start in simulation mode, and never commit
> funds you cannot afford to lose. Nothing here is financial advice. You are
> solely responsible for how you use it and for compliance with the laws and
> Polymarket terms that apply to you.

---

## How it works

```
 Polymarket data ──► wallet scan ──► quality gates ──► signal filter ──► sizing ──► order
   (CLOB / Gamma)     (win rate,      (volume, PnL,     (price, edge,    (copy       (live or
                       resolved        min bet)          age, category)   factor)     simulated)
                       trades)
                                            │
                                     web dashboard + Telegram alerts + risk caps
```

1. **Discover** — scan candidate wallets and keep those above your win-rate,
   trade-count, volume, and PnL thresholds (or track a fixed list).
2. **Filter signals** — for each new trade, check entry price, edge
   (`win_rate − price`), signal age, market category, and minimum whale bet.
3. **Size** — compute your copy amount from a copy factor, top-wallet multiplier,
   and a hard per-trade cap.
4. **Execute** — place the order live via the Polymarket CLOB, or record it in
   simulation mode against a paper balance.
5. **Manage** — enforce daily spend, per-market exposure, global cap, stop-loss,
   and take-profit; surface everything on the dashboard and over Telegram.

## Features

- Copy-trading engine with per-wallet quality gates and per-signal filters
- Simulation (paper) and live trading modes
- Risk controls: daily spend limit, market exposure cap, global cap, stop-loss, take-profit
- Web dashboard (FastAPI) with username/password login and optional social login
  (Google, GitHub, Discord, Apple)
- Telegram trade alerts
- On-chain monitoring helpers for Polygon exchange events
- Single-file config via environment variables; most trading settings are also
  editable from the dashboard at runtime

## Tech stack

Python 3.12 · FastAPI · Uvicorn · `py-clob-client` (Polymarket CLOB) ·
SQLite/Postgres · bcrypt · Docker

## Getting started (local)

```bash
git clone https://github.com/<your-username>/polycop.git
cd polycop

python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env      # then edit .env — see the notes below
uvicorn api:app --reload  # dashboard at http://localhost:8000
```

The app **refuses to start unauthenticated**: you must set `SECRET_KEY`,
`ADMIN_USER`, and `ADMIN_PASS` in `.env` before it will boot. To try it without
risking money, leave live trading off and use simulation mode.

## Configuration

Every setting is an environment variable, documented inline in
[`.env.example`](.env.example). Key groups:

| Group | Examples |
|-------|----------|
| Trading | `PRIVATE_KEY`, `COPY_AMOUNT` |
| Wallet filtering | `MIN_WIN_RATE`, `MIN_TRADES`, `MIN_WALLET_VOLUME` |
| Signal filtering | `MAX_PRICE`, `MIN_EDGE`, `MAX_SIGNAL_AGE`, `BLOCKED_CATEGORIES` |
| Sizing | `COPY_FACTOR`, `TOP_WALLET_MULTIPLIER`, `MAX_COPY_SIZE` |
| Risk | `DAILY_SPEND_LIMIT`, `GLOBAL_CAP`, `STOP_LOSS`, `TAKE_PROFIT` |
| Dashboard auth | `SECRET_KEY`, `ADMIN_USER`, `ADMIN_PASS`, `ALLOWED_ORIGIN` |
| Social login | `GOOGLE_*`, `GITHUB_*`, `DISCORD_*`, `APPLE_*` |

### Social login (optional)

Each OAuth provider stays dormant unless you set its credentials. Register an
app with the provider and use the redirect URI:

```
{ALLOWED_ORIGIN}/auth/{provider}/callback
```

For example, `https://your-domain.com/auth/google/callback`. `ALLOWED_ORIGIN`
must be set to your real public URL for OAuth redirects to resolve. Apple Sign
In additionally requires a paid Apple Developer membership.

## Deployment

The repo ships a `Dockerfile` and `Procfile`. Build and run anywhere that hosts
a container:

```bash
docker build -t polycop .
docker run -p 8000:8000 --env-file .env polycop
```

> Run a **single worker only**. Sessions, bot loops, and in-memory registries
> live in-process, so `--workers > 1` will break them.

The included `deploy_final.sh` and `map_domain.sh` are example scripts for
Google Cloud Run + Secret Manager; adapt the project, region, and domain to your
own.

## License

[MIT](LICENSE)
