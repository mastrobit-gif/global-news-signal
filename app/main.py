
import asyncio
import hashlib
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import psycopg
from psycopg.types.json import Jsonb
from fastapi import FastAPI, HTTPException, Query, Header
from pydantic import BaseModel, Field

APP_NAME = os.getenv("APP_NAME", "Global News signal")
DATABASE_URL = os.getenv("DATABASE_URL", "")
FC_API_KEY = os.getenv("FC_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
CRYPTO_EVENTS_URL = os.getenv("CRYPTO_EVENTS_URL", "")
SIGNAL_API_KEY = os.getenv("SIGNAL_API_KEY", "")

POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "14400"))
CHECK_INTERVAL = int(os.getenv("ALERT_CHECK_INTERVAL_SECONDS", "15"))
OFFSETS = [
    int(x.strip())
    for x in os.getenv("ALERT_OFFSETS_MINUTES", "30,15,5,1").split(",")
    if x.strip()
]
SCHEDULER_ENABLED = os.getenv("SCHEDULER_ENABLED", "true").lower() == "true"


def db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not configured")
    return psycopg.connect(DATABASE_URL)


def init_db():
    with db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                country TEXT,
                currency TEXT,
                impact TEXT,
                category TEXT,
                starts_at TIMESTAMPTZ NOT NULL,
                source TEXT NOT NULL,
                raw JSONB NOT NULL DEFAULT '{}'::jsonb,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS sent_alerts (
                event_id TEXT NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
                minutes_before INTEGER NOT NULL,
                sent_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (event_id, minutes_before)
            )
        """)
        conn.commit()


def parse_utc(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def classify(title: str) -> str:
    t = title.lower()

    if any(k in t for k in ("cpi", "inflation", "pce", "ppi", "consumer price")):
        return "Inflation"
    if any(k in t for k in ("payroll", "employment", "unemployment", "jobless", "claims", "wage")):
        return "Employment"
    if any(k in t for k in ("fomc", "interest rate", "rate decision", "central bank", "monetary policy", "ecb", "boe", "boj")):
        return "Central bank"
    if any(k in t for k in ("gdp", "gross domestic")):
        return "GDP"
    if any(k in t for k in ("pmi", "ism", "manufacturing", "services")):
        return "Business activity"
    if any(k in t for k in ("gold", "bullion", "precious metal", "xau")):
        return "Gold-related"

    return "Economic release"


def stable_id(source: str, title: str, starts_at: datetime, country: str = "") -> str:
    value = f"{source}|{title}|{starts_at.isoformat()}|{country}".encode()
    return hashlib.sha256(value).hexdigest()[:32]


async def fetch_finance_calendar() -> list[dict[str, Any]]:
    if not FC_API_KEY:
        print("[Calendar] FC_API_KEY is not configured", flush=True)
        return []

    now = datetime.now(timezone.utc)

    params = {
        "from": now.date().isoformat(),
        "to": (now + timedelta(days=6)).date().isoformat(),
        "tz": "UTC",
        "limit": 20,
    }

    headers = {"X-API-Key": FC_API_KEY}
    url = "https://www.financecalendar.com/wp-json/fc/v1/calendar"

    async with httpx.AsyncClient(timeout=25) as client:
        response = await client.get(url, params=params, headers=headers)
        response.raise_for_status()
        payload = response.json()

    if isinstance(payload, dict):
        rows = payload.get("events", [])
    elif isinstance(payload, list):
        rows = payload
    else:
        raise RuntimeError("Unexpected Finance Calendar response format")

    events = []

    for row in rows:
        event_date = row.get("date")
        event_time = row.get("time_local")

        if not event_date or not event_time or row.get("all_day"):
            continue

        starts = parse_utc(f"{event_date}T{event_time}")
        title = str(row.get("name") or "Economic event")
        country = str(row.get("country") or "")

        events.append({
            "event_id": stable_id("finance-calendar", title, starts, country),
            "title": title,
            "country": country,
            "currency": "",
            "impact": str(row.get("impact") or "unknown"),
            "category": classify(title),
            "starts_at": starts,
            "source": "Finance Calendar",
            "raw": row,
        })

    print(f"[Calendar] Retrieved {len(events)} timed events", flush=True)
    return events


async def fetch_crypto() -> list[dict[str, Any]]:
    if not CRYPTO_EVENTS_URL:
        return []

    async with httpx.AsyncClient(timeout=25) as client:
        response = await client.get(CRYPTO_EVENTS_URL)
        response.raise_for_status()
        payload = response.json()

    rows = payload.get("events", []) if isinstance(payload, dict) else payload
    events = []

    for row in rows:
        if not row.get("title") or not row.get("start_utc"):
            continue

        starts = parse_utc(row["start_utc"])
        title = str(row["title"])
        country = str(row.get("country") or "Global")

        events.append({
            "event_id": stable_id("crypto", title, starts, country),
            "title": title,
            "country": country,
            "currency": str(row.get("currency") or "CRYPTO"),
            "impact": str(row.get("impact") or "unknown"),
            "category": str(row.get("category") or "Crypto announcement"),
            "starts_at": starts,
            "source": "Crypto feed",
            "raw": row,
        })

    return events


def save_events(events: list[dict[str, Any]]) -> int:
    count = 0

    with db() as conn:
        for event in events:
            conn.execute("""
                INSERT INTO events (
                    event_id, title, country, currency, impact,
                    category, starts_at, source, raw
                )
                VALUES (
                    %(event_id)s, %(title)s, %(country)s, %(currency)s,
                    %(impact)s, %(category)s, %(starts_at)s, %(source)s, %(raw)s
                )
                ON CONFLICT(event_id) DO UPDATE SET
                    title = EXCLUDED.title,
                    impact = EXCLUDED.impact,
                    category = EXCLUDED.category,
                    starts_at = EXCLUDED.starts_at,
                    raw = EXCLUDED.raw,
                    updated_at = now()
            """, {
                **event,
                "raw": Jsonb(event["raw"]),
            })
            count += 1

        conn.commit()

    return count


async def telegram_send(message: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise RuntimeError("Telegram credentials are not configured")

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(url, json={
            "chat_id": TELEGRAM_CHAT_ID,
            "text": message,
            "disable_web_page_preview": True,
        })
        response.raise_for_status()

        result = response.json()
        if not result.get("ok"):
            raise RuntimeError("Telegram sendMessage failed")


def pending_alerts():
    now = datetime.now(timezone.utc)

    with db() as conn:
        rows = conn.execute("""
            SELECT
                e.event_id, e.title, e.country, e.currency,
                e.impact, e.category, e.starts_at, e.source
            FROM events e
            WHERE e.starts_at > %s
              AND e.starts_at <= %s
            ORDER BY e.starts_at ASC
        """, (
            now,
            now + timedelta(minutes=max(OFFSETS) + 2),
        )).fetchall()

    return rows


async def check_alerts():
    now = datetime.now(timezone.utc)

    for row in pending_alerts():
        (
            event_id, title, country, currency,
            impact, category, starts_at, source
        ) = row

        for offset in OFFSETS:
            target = starts_at - timedelta(minutes=offset)

            if target <= now < target + timedelta(seconds=75):
                with db() as conn:
                    cursor = conn.execute("""
                        INSERT INTO sent_alerts(event_id, minutes_before)
                        VALUES (%s, %s)
                        ON CONFLICT DO NOTHING
                        RETURNING event_id
                    """, (event_id, offset))

                    claimed = cursor.fetchone() is not None
                    conn.commit()

                if not claimed:
                    continue

                release_time = starts_at.strftime("%Y-%m-%d %H:%M UTC")

                message = (
                    f"🌍 {APP_NAME}\n"
                    f"⏰ {offset}-minute reminder\n"
                    f"Event: {title}\n"
                    f"Country: {country or 'Global'} | "
                    f"Currency: {currency or '—'}\n"
                    f"Impact: {impact} | Category: {category}\n"
                    f"Release: {release_time}\n"
                    f"Source: {source}\n\n"
                    "📊 TRADE DIRECTION: WAIT / NO TRADE\n"
                    "Reason: an event's impact rating alone does not reveal price direction. "
                    "Wait for the actual result and confirmed market reaction.\n"
                    "This is a calendar reminder, not a trade recommendation."
                )

                try:
                    await telegram_send(message)
                except Exception:
                    with db() as conn:
                        conn.execute("""
                            DELETE FROM sent_alerts
                            WHERE event_id = %s AND minutes_before = %s
                        """, (event_id, offset))
                        conn.commit()
                    raise


async def poll_once():
    all_events = []
    all_events.extend(await fetch_finance_calendar())
    all_events.extend(await fetch_crypto())
    return save_events(all_events)


class MarketSignal(BaseModel):
    symbol: str = Field(min_length=2, max_length=30)
    market: str = Field(default="Unknown", max_length=30)
    price: float = Field(gt=0)
    fast_ema: float = Field(gt=0)
    slow_ema: float = Field(gt=0)
    rsi: float = Field(ge=0, le=100)
    timeframe: str = Field(default="Unknown", max_length=20)
    data_source: str = Field(default="External market feed", max_length=80)


def upcoming_high_impact_event():
    now = datetime.now(timezone.utc)
    with db() as conn:
        row = conn.execute("""
            SELECT title, country, starts_at
            FROM events
            WHERE lower(impact) = 'high'
              AND starts_at >= %s
              AND starts_at <= %s
            ORDER BY starts_at ASC
            LIMIT 1
        """, (now, now + timedelta(minutes=30))).fetchone()
    return row


@app.post("/admin/market-signal")
async def send_market_signal(
    data: MarketSignal,
    x_signal_key: str | None = Header(default=None),
):
    if not SIGNAL_API_KEY:
        raise HTTPException(
            status_code=503,
            detail="SIGNAL_API_KEY is not configured in Railway",
        )

    if not x_signal_key or not secrets.compare_digest(x_signal_key, SIGNAL_API_KEY):
        raise HTTPException(status_code=401, detail="Invalid signal API key")

    event = upcoming_high_impact_event()

    if event:
        event_title, event_country, event_time = event
        direction = "WAIT / NO TRADE"
        reason = (
            f"High-impact event approaching: {event_title} "
            f"({event_country or 'Global'}) at "
            f"{event_time.strftime('%Y-%m-%d %H:%M UTC')}. "
            "Wait for the release and market reaction."
        )
        emoji = "🟡"

    elif data.fast_ema > data.slow_ema and data.rsi >= 55:
        direction = "BUY SETUP"
        reason = (
            "Fast EMA is above slow EMA and RSI confirms bullish momentum. "
            "Wait for your own entry confirmation and risk check."
        )
        emoji = "🟢"

    elif data.fast_ema < data.slow_ema and data.rsi <= 45:
        direction = "SELL SETUP"
        reason = (
            "Fast EMA is below slow EMA and RSI confirms bearish momentum. "
            "Wait for your own entry confirmation and risk check."
        )
        emoji = "🔴"

    else:
        direction = "WAIT / NO TRADE"
        reason = (
            "Trend and momentum do not agree strongly enough "
            "to produce a directional setup."
        )
        emoji = "🟡"

    message = (
        f"🌍 {APP_NAME}\n"
        f"{emoji} {direction}\n\n"
        f"Market: {data.market}\n"
        f"Symbol: {data.symbol.upper()}\n"
        f"Price: {data.price}\n"
        f"Timeframe: {data.timeframe}\n"
        f"RSI: {data.rsi}\n"
        f"Fast EMA: {data.fast_ema}\n"
        f"Slow EMA: {data.slow_ema}\n\n"
        f"Reason: {reason}\n"
        f"Data source: {data.data_source}\n\n"
        "⚠️ Rule-based market setup, not a guaranteed prediction. "
        "Use stop-loss and manage risk."
    )

    try:
        await telegram_send(message)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))

    return {
        "sent": True,
        "symbol": data.symbol.upper(),
        "signal": direction,
        "reason": reason,
    }


async def worker():
    last_poll = 0.0
    loop = asyncio.get_running_loop()

    while True:
        try:
            current = loop.time()

            if current - last_poll >= POLL_INTERVAL:
                count = await poll_once()
                print(f"[Calendar] Saved or updated {count} events", flush=True)
                last_poll = loop.time()

            await check_alerts()

        except Exception as exc:
            print(f"[Global News signal] worker error: {exc}", flush=True)

        await asyncio.sleep(CHECK_INTERVAL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()

    task = None
    if SCHEDULER_ENABLED:
        task = asyncio.create_task(worker())

    yield

    if task:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(
    title=APP_NAME,
    version="0.3.0",
    lifespan=lifespan,
)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "name": APP_NAME,
        "scheduler_enabled": SCHEDULER_ENABLED,
    }


@app.get("/events")
def events(hours: int = Query(default=168, ge=1, le=720)):
    try:
        with db() as conn:
            rows = conn.execute("""
                SELECT
                    event_id, title, country, currency,
                    impact, category, starts_at, source
                FROM events
                WHERE starts_at >= now()
                  AND starts_at <= now() + (%s * interval '1 hour')
                ORDER BY starts_at ASC
            """, (hours,)).fetchall()

        return [
            {
                "event_id": row[0],
                "title": row[1],
                "country": row[2],
                "currency": row[3],
                "impact": row[4],
                "category": row[5],
                "starts_at": row[6].isoformat(),
                "source": row[7],
            }
            for row in rows
        ]

    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.post("/admin/poll")
async def admin_poll():
    try:
        count = await poll_once()
        return {"saved_or_updated": count}
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
