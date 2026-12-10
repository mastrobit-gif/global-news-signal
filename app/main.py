
from pydantic import BaseModel, Field
from fastapi import Header
import math

SIGNAL_API_TOKEN = os.getenv("SIGNAL_API_TOKEN", "")


class SignalRequest(BaseModel):
    symbol: str = Field(min_length=1, max_length=30)
    timeframe: str = "15m"
    closes: list[float] = Field(min_length=52, max_length=500)
    event_title: str = "No linked news event"


def calculate_ema(values: list[float], period: int) -> list[float]:
    multiplier = 2 / (period + 1)
    result = [values[0]]

    for value in values[1:]:
        result.append(
            (value * multiplier) +
            (result[-1] * (1 - multiplier))
        )

    return result


def calculate_rsi(values: list[float], period: int = 14) -> float:
    gains = []
    losses = []

    for i in range(len(values) - period, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

    average_gain = sum(gains) / period
    average_loss = sum(losses) / period

    if average_loss == 0:
        return 100.0

    relative_strength = average_gain / average_loss
    return 100 - (100 / (1 + relative_strength))


@app.post("/signals/evaluate")
async def evaluate_signal(
    request: SignalRequest,
    x_signal_token: str = Header(default="")
):
    if not SIGNAL_API_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="SIGNAL_API_TOKEN is not configured"
        )

    if x_signal_token != SIGNAL_API_TOKEN:
        raise HTTPException(status_code=401, detail="Unauthorized")

    closes = request.closes

    if any(
        not math.isfinite(value) or value <= 0
        for value in closes
    ):
        raise HTTPException(
            status_code=400,
            detail="Prices must be positive finite numbers"
        )

    fast = calculate_ema(closes, 20)
    slow = calculate_ema(closes, 50)
    rsi = calculate_rsi(closes)

    previous_bullish = fast[-2] > slow[-2]
    current_bullish = fast[-1] > slow[-1]

    previous_bearish = fast[-2] < slow[-2]
    current_bearish = fast[-1] < slow[-1]

    signal = "WAIT"
    reason = "No confirmed EMA crossover."

    if not previous_bullish and current_bullish and rsi > 50:
        signal = "BUY"
        reason = "EMA 20 crossed above EMA 50 and RSI is above 50."

    elif not previous_bearish and current_bearish and rsi < 50:
        signal = "SELL"
        reason = "EMA 20 crossed below EMA 50 and RSI is below 50."

    message = (
        f"🌍 {APP_NAME}\n"
        f"📊 Market: {request.symbol.upper()}\n"
        f"⏱ Timeframe: {request.timeframe}\n"
        f"📢 Signal: {signal}\n"
        f"💰 Latest price: {closes[-1]}\n"
        f"📈 RSI: {rsi:.2f}\n"
        f"📰 News: {request.event_title}\n"
        f"🧠 Reason: {reason}\n\n"
        "⚠️ Technical setup only. Not a guaranteed prediction. "
        "Confirm market conditions and manage risk before trading."
    )

    try:
        await telegram_send(message)
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Telegram delivery failed: {str(exc)}"
        )

    return {
        "symbol": request.symbol.upper(),
        "signal": signal,
        "rsi": round(rsi, 2),
        "price": closes[-1],
        "reason": reason,
        "telegram_sent": True
    }
