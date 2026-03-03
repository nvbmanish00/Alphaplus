"""
ETL Pipeline – Market Data Ingestion Service
============================================
Extraction  : Polls GET /v1/market-data with retry / timeout handling.
Transformation : VWAP per instrument; outlier detection (±15 % from batch mean).
Quality Control: Pydantic schema validation, duplicate guard, structured logging.
Loading     : Upserts clean records into PostgreSQL; writes a pipeline_run audit row.
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timezone
from statistics import mean
from typing import Any

import psycopg2
import psycopg2.extras
import requests
from pydantic import BaseModel, ValidationError, field_validator

# ── Structured logger ─────────────────────────────────────────────────────────

class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "time":    self.formatTime(record, self.datefmt),
            "level":   record.levelname,
            "logger":  record.name,
            "message": record.getMessage(),
        }
        if hasattr(record, "extra"):
            payload.update(record.extra)
        return json.dumps(payload)


def _build_logger(name: str) -> logging.Logger:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log = logging.getLogger(name)
    log.setLevel(logging.INFO)
    log.addHandler(handler)
    log.propagate = False
    return log


logger = _build_logger("etl")

# ── Config (from environment / .env via Docker) ───────────────────────────────
API_URL          = os.environ.get("API_URL",          "http://api:8000/v1/market-data")
POLL_INTERVAL    = int(os.environ.get("POLL_INTERVAL",    "10"))   # seconds between polls
MAX_RETRIES      = int(os.environ.get("MAX_RETRIES",       "3"))
REQUEST_TIMEOUT  = int(os.environ.get("REQUEST_TIMEOUT",  "10"))   # seconds
OUTLIER_THRESHOLD = float(os.environ.get("OUTLIER_THRESHOLD", "0.15"))  # 15 %

DB_HOST     = os.environ["DB_HOST"]
DB_PORT     = os.environ.get("DB_PORT", "5432")
DB_NAME     = os.environ["DB_NAME"]
DB_USER     = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]

# ── Pydantic schema ───────────────────────────────────────────────────────────

class MarketRecord(BaseModel):
    instrument_id: str
    price:         float
    volume:        float
    timestamp:     str

    @field_validator("price", "volume", mode="before")
    @classmethod
    def must_be_positive_number(cls, v: Any) -> float:
        try:
            val = float(v)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Expected numeric value, got {v!r}") from exc
        if val < 0:
            raise ValueError(f"Value must be non-negative, got {val}")
        return val

    @field_validator("timestamp", mode="before")
    @classmethod
    def must_be_iso8601(cls, v: Any) -> str:
        if not isinstance(v, str):
            raise ValueError(f"timestamp must be a string, got {type(v)}")
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"timestamp is not valid ISO 8601: {v!r}") from exc
        return v

# ── DB helpers ────────────────────────────────────────────────────────────────

def _get_conn() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
        user=DB_USER, password=DB_PASSWORD,
    )


def _wait_for_db(retries: int = 10, delay: int = 3) -> psycopg2.extensions.connection:
    for attempt in range(1, retries + 1):
        try:
            conn = _get_conn()
            logger.info("DB connection established", extra={"attempt": attempt})
            return conn
        except psycopg2.OperationalError as exc:
            logger.warning("DB not ready", extra={"attempt": attempt, "error": str(exc)})
            time.sleep(delay)
    raise RuntimeError("Could not connect to database after multiple retries.")

# ── Extraction ────────────────────────────────────────────────────────────────

def fetch_market_data() -> list[dict[str, Any]] | None:
    """
    Poll the API with retry logic.
    Returns a list of raw dicts on success, or None on unrecoverable failure.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(API_URL, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                logger.warning(
                    "Non-200 response",
                    extra={"status_code": resp.status_code, "attempt": attempt},
                )
                time.sleep(2 ** attempt)
                continue
            data = resp.json()
            if not isinstance(data, list):
                logger.error("API returned non-list payload", extra={"payload_type": type(data).__name__})
                return None
            return data
        except requests.exceptions.Timeout:
            logger.warning("Request timed out", extra={"attempt": attempt})
            time.sleep(2 ** attempt)
        except requests.exceptions.RequestException as exc:
            logger.error("Request error", extra={"error": str(exc), "attempt": attempt})
            time.sleep(2 ** attempt)
    logger.error("All retries exhausted – skipping batch")
    return None

# ── Validation (Pydantic QC) ──────────────────────────────────────────────────

def validate_records(
    raw: list[dict[str, Any]],
) -> tuple[list[MarketRecord], int]:
    """
    Returns (valid_records, drop_count).
    """
    valid: list[MarketRecord] = []
    drops = 0
    for item in raw:
        try:
            valid.append(MarketRecord.model_validate(item))
        except ValidationError as exc:
            drops += 1
            logger.warning(
                "Validation failure – record dropped",
                extra={"errors": exc.errors(), "raw": str(item)[:200]},
            )
    return valid, drops

# ── Transformation ────────────────────────────────────────────────────────────

def compute_vwap(records: list[MarketRecord]) -> dict[str, float]:
    """Volume Weighted Average Price per instrument in the current batch."""
    numerator:   dict[str, float] = {}
    denominator: dict[str, float] = {}
    for r in records:
        numerator[r.instrument_id]   = numerator.get(r.instrument_id,   0.0) + r.price * r.volume
        denominator[r.instrument_id] = denominator.get(r.instrument_id, 0.0) + r.volume
    return {
        iid: numerator[iid] / denominator[iid]
        for iid in numerator
        if denominator[iid] > 0
    }


def flag_outliers(records: list[MarketRecord]) -> dict[int, bool]:
    """
    Flag records whose price deviates > OUTLIER_THRESHOLD from the
    batch mean price for that instrument.
    Returns {record_index: is_outlier}.
    """
    # Group prices by instrument
    prices_by_inst: dict[str, list[float]] = {}
    for r in records:
        prices_by_inst.setdefault(r.instrument_id, []).append(r.price)

    avg_by_inst = {iid: mean(prices) for iid, prices in prices_by_inst.items()}

    outlier_flags: dict[int, bool] = {}
    for idx, r in enumerate(records):
        avg   = avg_by_inst[r.instrument_id]
        delta = abs(r.price - avg) / avg if avg else 0.0
        outlier_flags[idx] = delta > OUTLIER_THRESHOLD
    return outlier_flags

# ── Loading ───────────────────────────────────────────────────────────────────

# Bulk upsert via psycopg2 execute_values
UPSERT_SQL = """
INSERT INTO market_data (instrument_id, price, volume, ts, vwap, is_outlier)
VALUES %s
ON CONFLICT (instrument_id, ts) DO NOTHING
RETURNING id;
"""

RUN_LOG_SQL = """
INSERT INTO pipeline_runs
    (records_extracted, records_validated, records_dropped,
     records_inserted, records_skipped_dup, outliers_flagged,
     execution_ms, status, error_message)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
"""


def load_records(
    conn: psycopg2.extensions.connection,
    records: list[MarketRecord],
    vwap_map: dict[str, float],
    outlier_flags: dict[int, bool],
) -> tuple[int, int]:
    """
    Bulk-insert records.  Returns (inserted_count, skipped_dup_count).
    """
    rows = [
        (
            r.instrument_id,
            r.price,
            r.volume,
            datetime.fromisoformat(r.timestamp.replace("Z", "+00:00")),
            vwap_map.get(r.instrument_id),
            outlier_flags.get(idx, False),
        )
        for idx, r in enumerate(records)
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, UPSERT_SQL, rows)
        inserted = cur.rowcount if cur.rowcount >= 0 else 0
        conn.commit()

    skipped = len(rows) - inserted
    return inserted, skipped


def log_pipeline_run(
    conn: psycopg2.extensions.connection,
    *,
    extracted:    int,
    validated:    int,
    dropped:      int,
    inserted:     int,
    skipped_dup:  int,
    outliers:     int,
    exec_ms:      float,
    status:       str = "success",
    error_msg:    str | None = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute(RUN_LOG_SQL, (
            extracted, validated, dropped,
            inserted, skipped_dup, outliers,
            round(exec_ms, 2), status, error_msg,
        ))
        conn.commit()

# ── Main loop ─────────────────────────────────────────────────────────────────

def run_pipeline(conn: psycopg2.extensions.connection) -> None:
    t0 = time.monotonic()
    status    = "success"
    error_msg = None

    extracted = validated = dropped = inserted = skipped_dup = outliers_flagged = 0

    try:
        # 1. Extract
        raw = fetch_market_data()
        if raw is None:
            status    = "failed"
            error_msg = "Extraction failed – all retries exhausted"
            logger.error(error_msg)
            log_pipeline_run(
                conn,
                extracted=0, validated=0, dropped=0,
                inserted=0, skipped_dup=0, outliers=0,
                exec_ms=(time.monotonic() - t0) * 1000,
                status=status, error_msg=error_msg,
            )
            return

        extracted = len(raw)

        # 2. Validate
        records, dropped = validate_records(raw)
        validated = len(records)

        if not records:
            logger.warning("No valid records after QC – skipping load")
            log_pipeline_run(
                conn,
                extracted=extracted, validated=0, dropped=dropped,
                inserted=0, skipped_dup=0, outliers=0,
                exec_ms=(time.monotonic() - t0) * 1000,
                status="partial", error_msg="All records failed validation",
            )
            return

        # 3. Transform
        vwap_map       = compute_vwap(records)
        outlier_flags  = flag_outliers(records)
        outliers_flagged = sum(1 for v in outlier_flags.values() if v)

        # 4. Load
        inserted, skipped_dup = load_records(conn, records, vwap_map, outlier_flags)

    except Exception as exc:
        status    = "failed"
        error_msg = str(exc)
        logger.exception("Unhandled pipeline error", extra={"error": error_msg})

    finally:
        exec_ms = (time.monotonic() - t0) * 1000

        # Structured QC report
        logger.info(
            "Pipeline run complete",
            extra={
                "records_extracted":    extracted,
                "records_validated":    validated,
                "records_dropped":      dropped,
                "records_inserted":     inserted,
                "records_skipped_dup":  skipped_dup,
                "outliers_flagged":     outliers_flagged,
                "execution_ms":         round(exec_ms, 2),
                "status":               status,
            },
        )

        log_pipeline_run(
            conn,
            extracted=extracted, validated=validated, dropped=dropped,
            inserted=inserted, skipped_dup=skipped_dup, outliers=outliers_flagged,
            exec_ms=exec_ms, status=status, error_msg=error_msg,
        )


def main() -> None:
    logger.info("ETL service starting", extra={"poll_interval_s": POLL_INTERVAL})
    conn = _wait_for_db()

    try:
        while True:
            run_pipeline(conn)
            time.sleep(POLL_INTERVAL)
    except KeyboardInterrupt:
        logger.info("ETL service stopped by user")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
