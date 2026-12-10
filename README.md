# Global News signal — starter implementation

A notification-only global event calendar starter. It polls an economic calendar,
stores upcoming releases, and sends Telegram reminders at 30, 15, 5 and 1 minute.
It does not issue buy/sell recommendations or place trades.

## What is included
- FastAPI health endpoint
- FCS API economic-calendar adapter (all impact levels; requires a suitable FCS plan/key)
- Telegram Bot API notifications
- PostgreSQL persistence and alert deduplication
- Optional external crypto-events JSON feed adapter
- Docker Compose for local development and the same container can be deployed to a cloud host

## Important coverage notes
- FCS documents calendar coverage of roughly 150 countries and 120 currencies. Confirm
  country/event coverage and plan limits with the provider before relying on it.
- Crypto announcements are not the same as macroeconomic releases. To enable them,
  configure `CRYPTO_EVENTS_URL` to a provider/feed you have permission to use. The feed
  must return JSON with an `events` array; each item needs `title` and `start_utc`
  (ISO-8601 UTC), with optional `country`, `impact`, and `category`.
- Gold-related macro events can be tagged by the keyword classifier, but this is not a
  complete calendar of exchange-specific gold notices.
- TradingView Pine Script cannot independently fetch this external future-event calendar.
  This backend can deliver Telegram alerts and expose events via an API; a separate
  TradingView integration must respect TradingView's supported alert/webhook model.

## Setup
1. Create a Telegram bot with Telegram's official BotFather and obtain its token.
2. Send the bot a message, then obtain your chat ID using the Telegram Bot API `getUpdates`.
3. Obtain an FCS API key and confirm the plan includes the Economic Calendar API.
4. Copy `.env.example` to `.env` and fill in the secrets.
5. Start locally:
   ```bash
   docker compose up --build
   ```
6. Open `http://localhost:8000/health` and `http://localhost:8000/events`.

## Local + cloud
Use the same image locally and in the cloud. For a safe first deployment, run the
scheduler in only one place (`SCHEDULER_ENABLED=true` in cloud, `false` locally) to
avoid duplicate polling. Use a persistent PostgreSQL database and keep API keys in
environment secrets, never in source control. Once a shared database and deployment
are configured, scheduler failover can be added.

## Reminder behavior
The worker checks every 15 seconds. Each event/offset pair is recorded with a unique
database constraint before sending, preventing repeat sends from a single scheduler.
The app sends a reminder only if it detects the event within the 75-second target
window. Keep the cloud worker running continuously and verify provider timestamps/time
zones before relying on reminders.

## API
- `GET /health`
- `GET /events?hours=168`

No trading signals, price predictions, or execution are included.
