"""
Mock Market Data API Server
Simulates a real-time financial data feed with built-in chaos engineering.
"""

import random
import logging
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, Response
from pydantic import BaseModel

# ── Structured logging ────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='{"time": "%(asctime)s", "level": "%(levelname)s", "logger": "api", "message": "%(message)s"}',
)
logger = logging.getLogger("api")

app = FastAPI(title="Mock Market Data API", version="1.0.0")

# ── Instruments & base prices ─────────────────────────────────────────────────
INSTRUMENTS: dict[str, float] = {
    "AAPL":    182.50,
    "GOOGL":  2750.00,
    "MSFT":    415.00,
    "BTC-USD": 67500.00,
    "ETH-USD":  3800.00,
    "TSLA":    248.00,
    "AMZN":    185.00,
    "NVDA":    875.00,
}

# ── Chaos config ──────────────────────────────────────────────────────────────
FAULT_RATE = 0.05          # 5 % of all requests trigger chaos
FAULT_500_RATIO = 0.5      # Half of faults → 500 error; half → malformed data


class MarketRecord(BaseModel):
    instrument_id: str
    price: float
    volume: float
    timestamp: str


def _generate_record(instrument_id: str, base_price: float) -> dict[str, Any]:
    """Generate a realistic market record with small random walk."""
    price  = round(base_price * random.uniform(0.97, 1.03), 4)
    volume = round(random.uniform(100.0, 50_000.0), 2)
    ts     = datetime.now(timezone.utc).isoformat()
    return {
        "instrument_id": instrument_id,
        "price": price,
        "volume": volume,
        "timestamp": ts,
    }


def _inject_fault(record: dict[str, Any]) -> dict[str, Any]:
    """Corrupt a record in a plausible way."""
    fault = random.choice(["bad_price", "bad_volume", "bad_timestamp", "missing_field"])
    corrupted = record.copy()
    if fault == "bad_price":
        corrupted["price"] = "NOT_A_NUMBER"
    elif fault == "bad_volume":
        corrupted["volume"] = None
    elif fault == "bad_timestamp":
        corrupted["timestamp"] = "INVALID-DATE"
    elif fault == "missing_field":
        del corrupted["instrument_id"]
    logger.warning('{"event": "fault_injected", "fault_type": "%s"}', fault)
    return corrupted


@app.get("/v1/market-data")
def get_market_data(response: Response) -> Any:
    """
    Returns a JSON list of market records.
    5% of requests intentionally return errors or malformed data.
    """
    # Chaos gate ───────────────────────────────────────────────────────────────
    if random.random() < FAULT_RATE:
        if random.random() < FAULT_500_RATIO:
            logger.error('{"event": "chaos_500", "message": "Simulated 500 error"}')
            response.status_code = 500
            return {"error": "Internal Server Error – simulated chaos fault"}
        # else: return malformed data (handled below)
        records = [_generate_record(iid, bp) for iid, bp in INSTRUMENTS.items()]
        # corrupt one random record
        idx = random.randrange(len(records))
        records[idx] = _inject_fault(records[idx])
        logger.info('{"event": "response_ok_with_fault", "records": %d}', len(records))
        return records

    # Happy path ───────────────────────────────────────────────────────────────
    records = [_generate_record(iid, bp) for iid, bp in INSTRUMENTS.items()]
    logger.info('{"event": "response_ok", "records": %d}', len(records))
    return records


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()}
