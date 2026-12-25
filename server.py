import asyncio
import json
import logging
import os
import platform
import time
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg
import psutil
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
LOGGER = logging.getLogger(__name__)
SERVER_STARTED_AT = time.monotonic()

DIAGNOSTICS: dict[str, Any] = {
    "collector_errors": 0,
    "last_collection": None,
    "last_error": None,
    "api_latency_ms": 0.0,
}

PAGE = (Path(__file__).parent / "index.html").read_text(encoding="utf-8")
DISK_PATH = os.getenv("DISK_PATH", "C:\\" if os.name == "nt" else "/")
METRICS_INTERVAL_SECONDS = float(os.getenv("METRICS_INTERVAL_SECONDS", "2"))

if METRICS_INTERVAL_SECONDS <= 0:
    raise ValueError("METRICS_INTERVAL_SECONDS must be greater than zero")

METRIC_COLUMNS = """
    id, recorded_at, host, cpu_percent, cpu_cores, ram_used_bytes,
    ram_total_bytes, disk_used_bytes, disk_total_bytes, uptime_seconds,
    top_processes
"""

CREATE_METRICS_TABLE = """
CREATE TABLE IF NOT EXISTS metrics (
    id BIGSERIAL PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    host TEXT NOT NULL,
    cpu_percent DOUBLE PRECISION NOT NULL,
    cpu_cores INTEGER NOT NULL,
    ram_used_bytes BIGINT NOT NULL,
    ram_total_bytes BIGINT NOT NULL,
    disk_used_bytes BIGINT NOT NULL,
    disk_total_bytes BIGINT NOT NULL,
    uptime_seconds BIGINT NOT NULL,
    top_processes JSONB NOT NULL DEFAULT '[]'::jsonb
)
"""

CREATE_METRICS_INDEX = """
CREATE INDEX IF NOT EXISTS metrics_recorded_at_idx
ON metrics (recorded_at DESC)
"""

INSERT_METRIC = """
INSERT INTO metrics (
    host, cpu_percent, cpu_cores, ram_used_bytes, ram_total_bytes,
    disk_used_bytes, disk_total_bytes, uptime_seconds, top_processes
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb)
"""


def collect_system_metrics() -> dict[str, Any]:
    memory = psutil.virtual_memory()
    disk = psutil.disk_usage(DISK_PATH)
    processes = []

    for process in psutil.process_iter(["name", "memory_info"]):
        try:
            info = process.info
            memory_info = info["memory_info"]
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            continue

        if memory_info is not None:
            processes.append((info.get("name") or "?", memory_info.rss))

    top = sorted(processes, key=lambda item: item[1], reverse=True)[:5]
    return {
        "host": platform.node(),
        "cpu_percent": psutil.cpu_percent(interval=0.1),
        "cpu_cores": psutil.cpu_count() or 1,
        "ram_used_bytes": memory.used,
        "ram_total_bytes": memory.total,
        "disk_used_bytes": disk.used,
        "disk_total_bytes": disk.total,
        "uptime_seconds": int(time.time() - psutil.boot_time()),
        "top_processes": [
            {"name": name, "mb": round(rss / 1048576)} for name, rss in top
        ],
    }


async def collect_and_store(
    pool: asyncpg.Pool, sampler: ThreadPoolExecutor
) -> None:
    loop = asyncio.get_running_loop()
    metrics = await loop.run_in_executor(sampler, collect_system_metrics)

    await pool.execute(
        INSERT_METRIC,
        metrics["host"],
        metrics["cpu_percent"],
        metrics["cpu_cores"],
        metrics["ram_used_bytes"],
        metrics["ram_total_bytes"],
        metrics["disk_used_bytes"],
        metrics["disk_total_bytes"],
        metrics["uptime_seconds"],
        json.dumps(metrics["top_processes"]),
    )

    DIAGNOSTICS["last_collection"] = datetime.now(timezone.utc).isoformat()
    DIAGNOSTICS["last_error"] = None


async def collect_metrics_forever(
    pool: asyncpg.Pool, sampler: ThreadPoolExecutor
) -> None:
    while True:
        await asyncio.sleep(METRICS_INTERVAL_SECONDS)
        try:
            await collect_and_store(pool, sampler)
        except (
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            OSError,
            TimeoutError,
            ValueError,
            psutil.Error,
        ) as error:
            DIAGNOSTICS["collector_errors"] += 1
            DIAGNOSTICS["last_error"] = str(error)
            LOGGER.exception("Failed to collect or store system metrics")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    pool = await asyncpg.create_pool(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        database=os.getenv("DB_NAME", "greendash"),
        user=os.getenv("DB_USER", "greendash"),
        password=os.getenv("DB_PASSWORD", "greendash"),
        min_size=1,
        max_size=5,
    )
    sampler = ThreadPoolExecutor(max_workers=1, thread_name_prefix="metrics")
    collector: asyncio.Task[None] | None = None

    try:
        async with pool.acquire() as connection:
            await connection.execute(CREATE_METRICS_TABLE)
            await connection.execute(CREATE_METRICS_INDEX)

        app.state.pool = pool
        await collect_and_store(pool, sampler)

        collector = asyncio.create_task(
            collect_metrics_forever(pool, sampler),
            name="metrics-collector",
        )
        app.state.collector = collector
        yield
    finally:
        if collector is not None:
            collector.cancel()
            try:
                await collector
            except asyncio.CancelledError:
                pass
        await pool.close()
        sampler.shutdown(wait=True, cancel_futures=True)


app = FastAPI(title="GreenDash API", lifespan=lifespan)


@app.middleware("http")
async def measure_api_latency(request: Request, call_next):
    started_at = time.perf_counter()
    try:
        return await call_next(request)
    finally:
        DIAGNOSTICS["api_latency_ms"] = round(
            (time.perf_counter() - started_at) * 1000,
            2,
        )


@app.get("/", response_class=HTMLResponse)
async def dashboard() -> str:
    return PAGE


def metric_payload(record: asyncpg.Record) -> dict[str, Any]:
    top_processes = record["top_processes"]
    if isinstance(top_processes, str):
        top_processes = json.loads(top_processes)

    return {
        "id": record["id"],
        "recorded_at": record["recorded_at"],
        "host": record["host"],
        "cpu": record["cpu_percent"],
        "cores": record["cpu_cores"],
        "ram_used": record["ram_used_bytes"],
        "ram_total": record["ram_total_bytes"],
        "disk_used": record["disk_used_bytes"],
        "disk_total": record["disk_total_bytes"],
        "uptime": record["uptime_seconds"],
        "top": top_processes,
    }


@app.get("/api/stats")
async def latest_stats(request: Request) -> dict[str, Any]:
    record = await request.app.state.pool.fetchrow(
        f"SELECT {METRIC_COLUMNS} FROM metrics "
        "ORDER BY recorded_at DESC, id DESC LIMIT 1"
    )
    if record is None:
        raise HTTPException(status_code=503, detail="Metrics are not available yet")
    return metric_payload(record)


def normalize_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def build_history_query(
    start: datetime | None,
    end: datetime | None,
    limit: int,
) -> tuple[str, list[Any]]:
    filters = []
    values: list[Any] = []

    if start is not None:
        values.append(normalize_datetime(start))
        filters.append(f"recorded_at >= ${len(values)}")
    if end is not None:
        values.append(normalize_datetime(end))
        filters.append(f"recorded_at <= ${len(values)}")

    values.append(limit)
    where_clause = f"WHERE {' AND '.join(filters)}" if filters else ""
    query = (
        f"SELECT {METRIC_COLUMNS} FROM metrics {where_clause} "
        f"ORDER BY recorded_at DESC, id DESC LIMIT ${len(values)}"
    )
    return query, values


@app.get("/api/metrics")
async def metric_history(
    request: Request,
    start: datetime | None = None,
    end: datetime | None = None,
    limit: int = Query(default=100, ge=1, le=1000),
) -> list[dict[str, Any]]:
    normalized_start = normalize_datetime(start) if start is not None else None
    normalized_end = normalize_datetime(end) if end is not None else None
    if (
        normalized_start is not None
        and normalized_end is not None
        and normalized_start > normalized_end
    ):
        raise HTTPException(
            status_code=422,
            detail="start must be earlier than or equal to end",
        )

    query, values = build_history_query(normalized_start, normalized_end, limit)
    records = await request.app.state.pool.fetch(query, *values)
    return [metric_payload(record) for record in records]


@app.get("/health")
async def health(request: Request) -> dict[str, str]:
    await request.app.state.pool.fetchval("SELECT 1")
    return {"status": "ok"}


@app.get("/api/server")
async def server_status(request: Request) -> dict[str, Any]:
    pool = request.app.state.pool

    database: dict[str, Any] = {
        "status": "offline",
        "version": None,
        "records": None,
        "latency_ms": None,
    }

    try:
        db_started_at = time.perf_counter()
        async with pool.acquire() as connection:
            await connection.fetchval("SELECT 1")
            version = await connection.fetchval("SHOW server_version")
            records = await connection.fetchval("SELECT COUNT(*) FROM metrics")

        database = {
            "status": "online",
            "version": version,
            "records": records,
            "latency_ms": round(
                (time.perf_counter() - db_started_at) * 1000,
                2,
            ),
        }
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
        LOGGER.exception("Database status check failed")

    collector = getattr(request.app.state, "collector", None)
    collector_running = collector is not None and not collector.done()

    return {
        "api": {
            "status": "online",
            "uptime_seconds": int(time.monotonic() - SERVER_STARTED_AT),
            "python_version": platform.python_version(),
            "host": platform.node(),
            "latency_ms": DIAGNOSTICS["api_latency_ms"],
        },
        "database": database,
        "collector": {
            "status": "running" if collector_running else "stopped",
            "interval_seconds": METRICS_INTERVAL_SECONDS,
            "last_collection": DIAGNOSTICS["last_collection"],
        },
        "errors": {
            "collector_total": DIAGNOSTICS["collector_errors"],
            "last_error": DIAGNOSTICS["last_error"],
        },
    }
