# Market Data Ecosystem

A production-ready, containerised financial data pipeline consisting of a Mock API, ETL service, and PostgreSQL database — orchestrated with Docker Compose.

```
┌─────────────────────────────────────────────────────────┐
│                    Docker Network (market_net)          │
│                                                         │
│  ┌──────────────┐    HTTP     ┌──────────────────────┐  │
│  │  FastAPI     │◄───────────│  ETL Pipeline        │  │
│  │  Mock API    │  (poll)    │  · Pydantic validate  │  │
│  │  :8000       │            │  · VWAP calc          │  │
│  │              │            │  · Outlier detection  │  │
│  └──────────────┘            │  · Duplicate guard    │  │
│                              └──────────┬───────────┘  │
│                                         │ SQL           │
│                              ┌──────────▼───────────┐  │
│                              │  PostgreSQL 16        │  │
│                              │  · market_data        │  │
│                              │  · pipeline_runs      │  │
│                              └──────────────────────┘  │
└─────────────────────────────────────────────────────────┘
```

---

## Quick Start

```bash
# 1. Clone the repo
git clone <your-repo-url>
cd market-data-ecosystem

# 2. Review / edit credentials (optional)
cat .env

# 3. Bring the entire stack up
docker-compose up --build

# 4. Inspect live API (from host)
curl http://localhost:8000/v1/market-data | python -m json.tool

# 5. Query the database (from host, after psql client installed)
psql -h localhost -U etl_user -d marketdata -c "SELECT * FROM market_data LIMIT 10;"
# password: StrongP@ssw0rd!
```

> The stack is self-healing:  
> - `etl` waits for both `postgres` and `api` health-checks before starting.  
> - All services have `restart: unless-stopped`.

---

## Project Structure

```
market-data-ecosystem/
├── api/
│   ├── main.py              # FastAPI server + chaos engineering
│   ├── requirements.txt
│   └── Dockerfile
├── etl/
│   ├── pipeline.py          # Extract → Validate → Transform → Load
│   ├── requirements.txt
│   └── Dockerfile
├── postgres/
│   └── init/
│       └── 01_schema.sql    # Tables: market_data, pipeline_runs
├── docker-compose.yml       # Service orchestration
├── .env                     # DB credentials (git-ignored)
├── .gitignore
└── README.md
```

---

## Component Details

### Task 1 – Mock API Server (`/api`)

| Property | Detail |
|---|---|
| Framework | FastAPI 0.111 |
| Endpoint | `GET /v1/market-data` |
| Instruments | AAPL, GOOGL, MSFT, BTC-USD, ETH-USD, TSLA, AMZN, NVDA |
| Chaos rate | 5 % of requests |
| Chaos modes | 50 % → HTTP 500 ; 50 % → malformed field (bad price / volume / timestamp / missing key) |
| Health check | `GET /health` → `{"status":"ok"}` |

**Payload example (happy path):**
```json
[
  {
    "instrument_id": "AAPL",
    "price": 184.21,
    "volume": 12345.67,
    "timestamp": "2025-06-15T10:00:00.123456+00:00"
  }
]
```

---

### Task 2 – ETL Pipeline (`/etl`)

#### Extraction
- Polls `API_URL` every `POLL_INTERVAL` seconds (default: 10 s).
- Exponential back-off retry up to `MAX_RETRIES` (default: 3) on non-200 or network errors.
- Detects non-list payloads and skips the batch gracefully.

#### Validation (Pydantic QC)
`MarketRecord` validators enforce:
- `price` and `volume` must be castable to `float` and non-negative.
- `timestamp` must parse as valid ISO 8601.
- Any record failing validation is **dropped and counted** — never written to the DB.

#### Transformation
| Step | Logic |
|---|---|
| **VWAP** | `Σ(price × volume) / Σ(volume)` per `instrument_id` in the batch |
| **Outlier** | `abs(price − batch_mean) / batch_mean > 0.15` → `is_outlier = TRUE` |

#### Loading
- Bulk insert via `execute_values` (single round-trip).
- `ON CONFLICT (instrument_id, ts) DO NOTHING` prevents duplicate rows.
- Skipped duplicates are counted separately.

#### Structured QC Log (every run)
```json
{
  "time": "...",
  "level": "INFO",
  "logger": "etl",
  "message": "Pipeline run complete",
  "records_extracted": 8,
  "records_validated": 7,
  "records_dropped": 1,
  "records_inserted": 7,
  "records_skipped_dup": 0,
  "outliers_flagged": 0,
  "execution_ms": 45.12,
  "status": "success"
}
```

Every run also writes a row to the `pipeline_runs` audit table in PostgreSQL.

---

### Task 3 – Infrastructure as Code

| Concern | Solution |
|---|---|
| Secrets | `.env` file → `env_file:` directive in Compose; never hardcoded |
| Networking | All services on `market_net` bridge network; only API port exposed to host |
| Startup order | `depends_on` + `healthcheck` (`pg_isready`, `/health`) |
| Persistence | Named Docker volume `postgres_data` survives container restarts |
| Restart policy | `unless-stopped` on all services |

---

## Database Schema

### `market_data`
| Column | Type | Notes |
|---|---|---|
| `id` | BIGSERIAL PK | Auto-increment |
| `instrument_id` | VARCHAR(20) | e.g. "AAPL" |
| `price` | NUMERIC(18,6) | |
| `volume` | NUMERIC(18,6) | |
| `ts` | TIMESTAMPTZ | Source timestamp |
| `vwap` | NUMERIC(18,6) | Batch VWAP for this instrument |
| `is_outlier` | BOOLEAN | Outlier flag |
| `ingested_at` | TIMESTAMPTZ | DB write time (default NOW()) |
| **UNIQUE** | `(instrument_id, ts)` | Duplicate guard |

### `pipeline_runs`
Stores one audit row per ETL execution with all QC counters, execution time, and status.

---

## Environment Variables Reference

| Variable | Default | Description |
|---|---|---|
| `DB_NAME` | `marketdata` | PostgreSQL database name |
| `DB_USER` | `etl_user` | PostgreSQL user |
| `DB_PASSWORD` | *(set in .env)* | PostgreSQL password |
| `DB_HOST` | `postgres` | Hostname (set in Compose) |
| `DB_PORT` | `5432` | Port (set in Compose) |
| `API_URL` | `http://api:8000/v1/market-data` | Source API endpoint |
| `POLL_INTERVAL` | `10` | Seconds between polls |
| `MAX_RETRIES` | `3` | HTTP retry attempts |
| `REQUEST_TIMEOUT` | `10` | Per-request timeout (s) |
| `OUTLIER_THRESHOLD` | `0.15` | Fraction deviation to flag outlier |

---

## System Design Q&A

### 1. Scaling to 1 Billion Events Per Day

At ~11,500 events/second sustained, the current polling architecture reaches its limits. The evolution path:

**Ingestion layer – replace polling with streaming**

Deploy **Apache Kafka** (or a managed equivalent such as AWS MSK / Confluent Cloud) between the source and the processing layer. The source API publishes events to a Kafka topic; this decouples producers from consumers, provides durable buffering, and allows horizontal fan-out to multiple consumer groups.

**Processing layer – distributed compute**

Replace the single-threaded Python ETL with **Apache Spark Structured Streaming** (or **Apache Flink** for lower latency). Both frameworks can consume Kafka topics natively, perform window-based VWAP calculations, and scale horizontally by adding executor nodes.

**Storage layer – tiered**

- **Hot tier:** Time-series optimised DB (TimescaleDB or ClickHouse) for real-time queries and dashboards.  
- **Cold tier:** Object storage (S3 / GCS) in columnar format (Parquet/ORC) for long-term analytics via Spark or Athena.

**Orchestration**

Use **Apache Airflow** or **Prefect** to schedule backfill jobs and manage data quality DAGs.

```
Source → Kafka → Spark Streaming → TimescaleDB (hot)
                               └→ S3 / Parquet  (cold) → Athena / Spark SQL
```

---

### 2. Production Health Checks & Monitoring

A layered observability strategy:

**Infrastructure level**
- Docker/Kubernetes liveness and readiness probes on all services (already implemented via `healthcheck` in Compose).
- Database connection pool saturation alerts.

**Application level – metrics**
Instrument the ETL with **Prometheus** counters and histograms:
- `etl_records_extracted_total`
- `etl_records_dropped_total`
- `etl_run_duration_seconds`
- `etl_consecutive_failures`

Expose a `/metrics` endpoint; scrape with Prometheus; visualise in **Grafana** dashboards.

**Pipeline-level SLAs**
Query the `pipeline_runs` table to alert on:
- `status = 'failed'` two or more consecutive runs.
- `records_dropped / records_extracted > 10 %` (data quality degradation).
- No run recorded in the last `2 × POLL_INTERVAL` seconds (pipeline hung).

**End-to-end (data freshness) check**
A separate lightweight "canary" process checks that `MAX(ingested_at)` in `market_data` is never older than an expected threshold, firing a PagerDuty/Opsgenie alert if it is.

**Structured logging → centralized log aggregation**
All services emit JSON logs → **Fluentd/Logstash** → **Elasticsearch/OpenSearch** → Kibana alerting rules.

---

### 3. Idempotency & Recovery for Large Batches

**Current guarantee**

The `ON CONFLICT (instrument_id, ts) DO NOTHING` constraint in PostgreSQL makes every individual insert idempotent — re-running the ETL with the same source data produces exactly the same database state with no duplicates.

**For a 10 GB batch (checkpoint-based recovery)**

1. **Chunked processing with checkpointing**  
   Split the batch into fixed-size pages (e.g., 10,000 records). After each page is successfully committed to the DB, write the `last_processed_offset` to a durable store (a `checkpoints` table in PostgreSQL, or an S3 object).

2. **On restart**  
   The pipeline reads the last committed checkpoint and resumes from that offset — skipping already-processed pages. The duplicate-guard constraint makes re-processing earlier pages safe even if the checkpoint itself is slightly stale.

3. **Two-phase write pattern (for critical workloads)**  
   Write to a staging table first, run all validations and deduplication logic, then atomically move rows to the final table inside a single transaction. A failure before the final `COMMIT` leaves the staging table as the only artifact — the production table is never partially updated.

4. **Dead-letter queue**  
   Records that fail validation are written to a `dead_letter` table (or Kafka DLT topic) with full context. This allows replaying rejected records after schema fixes without re-fetching the entire batch.

5. **Transactional outbox (for event-driven architectures)**  
   If the pipeline publishes downstream events after loading, use the outbox pattern to guarantee exactly-once delivery even across process restarts.

**Recovery SOP in production**

```
Failure detected → alert fired
→ Ops reads last checkpoint from DB
→ Re-trigger pipeline with --start-from=<checkpoint>
→ Pipeline resumes; duplicate guard prevents double-writes
→ pipeline_runs audit log shows gap then recovery run
```

---

## Running Tests Locally (without Docker)

```bash
# API
cd api
pip install -r requirements.txt
uvicorn main:app --reload

# ETL (requires a running Postgres)
cd etl
pip install -r requirements.txt
DB_HOST=localhost DB_NAME=marketdata DB_USER=etl_user DB_PASSWORD=... python pipeline.py
```

---

## Useful Commands

```bash
# View ETL logs
docker logs -f market_etl

# View API logs
docker logs -f market_api

# Connect to PostgreSQL
docker exec -it market_postgres psql -U etl_user -d marketdata

# Query recent pipeline runs
docker exec market_postgres psql -U etl_user -d marketdata \
  -c "SELECT run_at, records_extracted, records_dropped, records_inserted, status, execution_ms FROM pipeline_runs ORDER BY run_at DESC LIMIT 10;"

# Query market data with outliers
docker exec market_postgres psql -U etl_user -d marketdata \
  -c "SELECT instrument_id, price, vwap, is_outlier, ts FROM market_data WHERE is_outlier ORDER BY ts DESC LIMIT 20;"

# Tear down (preserves data volume)
docker-compose down

# Tear down + delete all data
docker-compose down -v
```
