import asyncio
import hashlib
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import psycopg
from fastapi import FastAPI, HTTPException, Query

APP_NAME = os.getenv("APP_NAME", "Global News signal")
DATABASE_URL = os.getenv("DATABASE_URL", "")
FCS_API_KEY = os.getenv("FCS_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
CRYPTO_EVENTS_URL = os.getenv("CRYPTO_EVENTS_URL", "")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))
CHECK_INTERVAL = int(os.getenv("ALERT_CHECK_INTERVAL_SECONDS", "15"))
OFFSETS = [int(x.strip()) for x in os.getenv("ALERT_OFFSETS_MINUTES", "30,15,5,1").split(",") if x.strip()]
SCHEDULER_ENABLED = os.getenv("SCHEDULER_ENABLED", "true").lower() == "true"

FCS_URL = "https://api-v4.fcsapi.com/forex/economy_cal"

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
    raw = f"{source}|{title}|{starts_at.isoformat()}|{country}".encode()
    return hashlib.sha256(raw).hexdigest()[:32]

async def fetch_fcs() -> list[dict[str, Any]]:
    if not FCS_API_KEY:
        return []
    now = datetime.now(timezone.utc)
    params = {
        "access_key": FCS_API_KEY,
        "from": now.date().isoformat(),
        "to": (now + timedelta(days=14)).date().isoformat(),
        # No importance filter: request all impact levels.
    }
    async with httpx.AsyncClient(timeout=25) as client:
        response = await client.get(FCS_URL, params=params)
        response.raise_for_status()
        payload = response.json()
    if not payload.get("status"):
        raise RuntimeError(f"FCS API returned an unsuccessful response: {payload}")
    rows = payload.get("response") or []
    events = []
    for row in rows:
        date_value = row.get("date") or row.get("datetime")
        title = row.get("title") or row.get("indicator") or "Economic event"
        if not date_value:
            continue
        # FCS documentation describes its calendar timestamps as UTC.
        starts = parse_utc(str(date_value).replace(" ", "T") + ("Z" if "+" not in str(date_value) else ""))
        country = str(row.get("country") or "")
        event_id = stable_id("fcs", title, starts, country)
        events.append({
            "event_id": event_id, "title": title, "country": country,
            "currency": str(row.get("currency") or ""),
            "impact": str(row.get("importance") or "unknown"),
            "category": classify(title), "starts_at": starts,
            "source": "FCS", "raw": row,
        })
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
            "title": title, "country": country,
            "currency": str(row.get("currency") or "CRYPTO"),
            "impact": str(row.get("impact") or "unknown"),
            "category": str(row.get("category") or "Crypto announcement"),
            "starts_at": starts, "source": "Crypto feed", "raw": row,
        })
    return events

def save_events(events: list[dict[str, Any]]) -> int:
    count = 0
    with db() as conn:
        for e in events:
            conn.execute("""
                INSERT INTO events(event_id,title,country,currency,impact,category,starts_at,source,raw)
                VALUES (%(event_id)s,%(title)s,%(country)s,%(currency)s,%(impact)s,%(category)s,%(starts_at)s,%(source)s,%(raw)s)
                ON CONFLICT(event_id) DO UPDATE SET
                  title=EXCLUDED.title, impact=EXCLUDED.impact, raw=EXCLUDED.raw,
                  updated_at=now()
            """, {**e, "raw": json.dumps(e["raw"])})
            count += 1
        conn.commit()
    return count

async def telegram_send(text: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(url, json={
            "chat_id": TELEGRAM_CHAT_ID,
            "text": text,
            "disable_web_page_preview": True,
        })
        response.raise_for_status()
        result = response.json()
        if not result.get("ok"):
            raise RuntimeError(f"Telegram sendMessage failed: {result}")

def pending_alerts():
    now = datetime.now(timezone.utc)
    with db() as conn:
        rows = conn.execute("""
            SELECT e.event_id,e.title,e.country,e.currency,e.impact,e.category,e.starts_at,e.source
            FROM events e
            WHERE e.starts_at > %s AND e.starts_at <= %s
            ORDER BY e.starts_at ASC
        """, (now, now + timedelta(minutes=max(OFFSETS) + 2))).fetchall()
    return rows

async def check_alerts():
    now = datetime.now(timezone.utc)
    for row in pending_alerts():
        event_id, title, country, currency, impact, category, starts_at, source = row
        for offset in OFFSETS:
            target = starts_at - timedelta(minutes=offset)
            if target <= now < target + timedelta(seconds=75):
                # Claim this event/offset first so repeated worker ticks don't resend it.
                claimed = False
                with db() as conn:
                    cur = conn.execute("""
                        INSERT INTO sent_alerts(event_id, minutes_before)
                        VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING event_id
                    """, (event_id, offset))
                    claimed = cur.fetchone() is not None
                    conn.commit()
                if claimed:
                    when = starts_at.strftime("%Y-%m-%d %H:%M UTC")
                    msg = (
                        f"🌍 {APP_NAME}\n"
                        f"⏰ {offset}-minute reminder\n"
                        f"Event: {title}\n"
                        f"Country: {country or 'Global'} | Currency: {currency or '—'}\n"
                        f"Impact: {impact} | Category: {category}\n"
                        f"Release: {when}\n"
                        f"Source: {source}\n\n"
                        "Calendar notification only — not a buy/sell recommendation."
                    )
                    try:
                        await telegram_send(msg)
                    except Exception:
                        # Permit retry if Telegram failed.
                        with db() as conn:
                            conn.execute("DELETE FROM sent_alerts WHERE event_id=%s AND minutes_before=%s", (event_id, offset))
                            conn.commit()
                        raise

async def poll_once():
    all_events = []
    all_events.extend(await fetch_fcs())
    all_events.extend(await fetch_crypto())
    return save_events(all_events)

async def worker():
    last_poll = 0.0
    loop = asyncio.get_running_loop()
    while True:
        try:
            now_mono = loop.time()
            if now_mono - last_poll >= POLL_INTERVAL:
                await poll_once()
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

app = FastAPI(title=APP_NAME, version="0.1.0", lifespan=lifespan)

@app.get("/health")
def health():
    return {"status": "ok", "name": APP_NAME, "scheduler_enabled": SCHEDULER_ENABLED}

@app.get("/events")
def events(hours: int = Query(default=168, ge=1, le=720)):
    try:
        with db() as conn:
            rows = conn.execute("""
                SELECT event_id,title,country,currency,impact,category,starts_at,source
                FROM events
                WHERE starts_at >= now() AND starts_at <= now() + (%s * interval '1 hour')
                ORDER BY starts_at ASC
            """, (hours,)).fetchall()
        return [
            {"event_id": r[0], "title": r[1], "country": r[2], "currency": r[3],
             "impact": r[4], "category": r[5], "starts_at": r[6].isoformat(), "source": r[7]}
            for r in rows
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
