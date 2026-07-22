"""
Datadog Poller — parallel metric fetching via asyncio.gather()

All four metric types (p99 latency, 5xx errors, 4xx errors, throughput) fire concurrently.
Total wait time = slowest single call (~200ms), NOT 4 × 200ms = 800ms.
The event loop is free throughout — other coroutines can run.

Each metric fetcher returns a MetricSeries which the AnomalyDetector consumes.
"""
from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any

import httpx

from parp.config import get_settings

logger = logging.getLogger(__name__)

DATADOG_METRICS_API = "https://api.datadoghq.com/api/v1/query"
LOOKBACK_HOURS = 168  # 7 days — 25-168h used as baseline, 0-24h as current window


@dataclass
class MetricSeries:
    """Holds a time-series of metric values keyed by service+endpoint."""
    metric_type: str        # "p99_latency" | "5xx_rate" | "4xx_rate" | "throughput"
    service: str
    endpoint: str
    hourly_values: list[float] = field(default_factory=list)  # index 0 = most recent hour
    unit: str = ""
    raw_response: dict[str, Any] = field(default_factory=dict)


@dataclass
class PolledMetrics:
    """All four metric series for one service, ready for anomaly detection."""
    service: str
    endpoint: str
    p99: MetricSeries
    errors_5xx: MetricSeries
    errors_4xx: MetricSeries
    throughput: MetricSeries
    polled_at: str = ""

    def __post_init__(self):
        self.polled_at = datetime.now(timezone.utc).isoformat()


@dataclass
class DBHealthMetrics:
    """
    DB-specific health metrics for one service — separate from HTTP metrics.

    Kept in its own dataclass so DB concerns never mix with HTTP/latency concerns.
    Consumed by AnomalyDetector.detect_db() — not detect().
    """
    service: str
    db_lock_wait: MetricSeries
    connection_pool_wait: MetricSeries
    polled_at: str = ""

    def __post_init__(self):
        self.polled_at = datetime.now(timezone.utc).isoformat()


class DatadogPoller:
    """
    Polls Datadog for four metric types in parallel.

    Usage:
        poller = DatadogPoller()
        metrics = await poller.poll("order-service", "POST /v1/orders")
    """

    def __init__(self) -> None:
        cfg = get_settings()
        self._api_key = cfg.datadog_api_key
        self._app_key = cfg.datadog_app_key
        self._default_services = cfg.monitored_services
        self._headers = {
            "DD-API-KEY": self._api_key,
            "DD-APPLICATION-KEY": self._app_key,
        }

    async def poll(self, service: str, endpoint: str) -> PolledMetrics:
        """
        Fetch all four metric types concurrently — total wait = max(individual calls).
        asyncio.gather() fires all four coroutines simultaneously.
        """
        now = int(datetime.now(timezone.utc).timestamp())
        start = now - (LOOKBACK_HOURS * 3600)

        logger.info("datadog_poller.poll service=%s endpoint=%s", service, endpoint)

        # All four fire simultaneously — event loop handles all concurrently
        p99, errors_5xx, errors_4xx, throughput = await asyncio.gather(
            self._fetch_p99(service, endpoint, start, now),
            self._fetch_5xx(service, endpoint, start, now),
            self._fetch_4xx(service, endpoint, start, now),
            self._fetch_throughput(service, endpoint, start, now),
        )

        return PolledMetrics(
            service=service,
            endpoint=endpoint,
            p99=p99,
            errors_5xx=errors_5xx,
            errors_4xx=errors_4xx,
            throughput=throughput,
        )

    async def poll_all_services(self) -> list[PolledMetrics]:
        """
        Poll all monitored services in parallel.
        Uses asyncio.gather() across services too — all services polled simultaneously.
        """
        tasks = [
            self.poll(svc["name"], svc["primary_endpoint"])
            for svc in self._default_services
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        metrics: list[PolledMetrics] = []
        for svc_cfg, result in zip(self._default_services, results):
            if isinstance(result, Exception):
                logger.error(
                    "datadog_poller.service_failed service=%s err=%s",
                    svc_cfg["name"], result,
                )
            else:
                metrics.append(result)
        return metrics

    def _is_local(self) -> bool:
        """True when running without a real Datadog account (local dev / CI)."""
        return not self._api_key or self._api_key in ("dd-api-key-placeholder", "test", "")

    # ── DB health polling ─────────────────────────────────────────────────────

    async def poll_db_health(self, service: str) -> DBHealthMetrics:
        """
        Fetch DB-specific health metrics in parallel for one service.

        Kept separate from poll() — DB signals need their own thresholds,
        their own anomaly path, and trigger a DBM query fetch that HTTP
        metrics never need.

        asyncio.gather(): lock wait and pool wait are independent Datadog
        queries — both fire simultaneously.
        Java equivalent: CompletableFuture.allOf()
        """
        now = int(datetime.now(timezone.utc).timestamp())
        start = now - (LOOKBACK_HOURS * 3600)

        logger.info("datadog_poller.poll_db_health service=%s", service)

        db_lock_wait, connection_pool_wait = await asyncio.gather(
            self._fetch_db_lock_wait(service, start, now),
            self._fetch_connection_pool_wait(service, start, now),
        )
        # asyncio.gather: both are independent Datadog queries — fire simultaneously
        # Java equivalent: CompletableFuture.allOf()

        return DBHealthMetrics(
            service=service,
            db_lock_wait=db_lock_wait,
            connection_pool_wait=connection_pool_wait,
        )

    async def _fetch_db_lock_wait(self, service: str, start: int, end: int) -> MetricSeries:
        """
        MySQL InnoDB row lock wait count per second.
        Metric: mysql.innodb.row_lock_waits

        What it means: another query is holding a lock your query wants.
        Trending up = contention brewing before it becomes a visible outage.
        Requires Datadog MySQL integration to be enabled on the DB host.
        """
        if self._is_local():
            return MetricSeries(
                metric_type="db_lock_wait",
                service=service,
                endpoint="database",
                hourly_values=_synthetic_db_lock_wait_metrics(LOOKBACK_HOURS),
                unit="waits/sec",
            )

        query = (
            f"avg:mysql.innodb.row_lock_waits{{service:{service}}}"
            f".rollup(avg, 3600)"
        )
        values = await self._query(query, start, end)
        return MetricSeries(
            metric_type="db_lock_wait",
            service=service,
            endpoint="database",
            hourly_values=values,
            unit="waits/sec",
        )

    async def _fetch_connection_pool_wait(self, service: str, start: int, end: int) -> MetricSeries:
        """
        HikariCP connection pool acquire time in milliseconds.
        Metric: hikaricp.connections.acquire

        What it means: application threads are waiting for a DB connection.
        Trending up = pool exhaustion indicator — queries are piling up faster
        than they resolve. Spring Boot + Micrometer expose this automatically.
        """
        if self._is_local():
            return MetricSeries(
                metric_type="connection_pool_wait",
                service=service,
                endpoint="database",
                hourly_values=_synthetic_connection_pool_metrics(LOOKBACK_HOURS),
                unit="ms",
            )

        query = (
            f"avg:hikaricp.connections.acquire{{service:{service}}}"
            f".rollup(avg, 3600)"
        )
        values = await self._query(query, start, end)
        return MetricSeries(
            metric_type="connection_pool_wait",
            service=service,
            endpoint="database",
            hourly_values=values,
            unit="ms",
        )

    # ── Private metric fetchers ───────────────────────────────────────────────

    async def _fetch_p99(
        self, service: str, endpoint: str, start: int, end: int,
    ) -> MetricSeries:
        """p99 latency in milliseconds over last 168 hours."""
        query = (
            f"p99:trace.servlet.request{{service:{service},resource_name:{_dd_endpoint(endpoint)}}}"
            f".rollup(p99, 3600)"
        )
        values = await self._query(query, start, end)
        return MetricSeries(
            metric_type="p99_latency",
            service=service,
            endpoint=endpoint,
            hourly_values=values,
            unit="ms",
        )

    async def _fetch_5xx(
        self, service: str, endpoint: str, start: int, end: int,
    ) -> MetricSeries:
        """5xx error rate (errors per minute) over last 168 hours."""
        query = (
            f"sum:trace.servlet.request.errors{{service:{service},"
            f"resource_name:{_dd_endpoint(endpoint)},http.status_code:5*}}"
            f".rollup(sum, 3600)"
        )
        values = await self._query(query, start, end)
        return MetricSeries(
            metric_type="5xx_rate",
            service=service,
            endpoint=endpoint,
            hourly_values=values,
            unit="errors/hour",
        )

    async def _fetch_4xx(
        self, service: str, endpoint: str, start: int, end: int,
    ) -> MetricSeries:
        """4xx rate over last 168 hours — useful for detecting bad deploys."""
        query = (
            f"sum:trace.servlet.request.errors{{service:{service},"
            f"resource_name:{_dd_endpoint(endpoint)},http.status_code:4*}}"
            f".rollup(sum, 3600)"
        )
        values = await self._query(query, start, end)
        return MetricSeries(
            metric_type="4xx_rate",
            service=service,
            endpoint=endpoint,
            hourly_values=values,
            unit="errors/hour",
        )

    async def _fetch_throughput(
        self, service: str, endpoint: str, start: int, end: int,
    ) -> MetricSeries:
        """Requests per hour — drop in throughput can indicate a silent failure."""
        query = (
            f"sum:trace.servlet.request.hits{{service:{service},"
            f"resource_name:{_dd_endpoint(endpoint)}}}.rollup(sum, 3600)"
        )
        values = await self._query(query, start, end)
        return MetricSeries(
            metric_type="throughput",
            service=service,
            endpoint=endpoint,
            hourly_values=values,
            unit="req/hour",
        )

    async def _query(self, query: str, start: int, end: int) -> list[float]:
        """
        Single Datadog metrics query — returns a list of hourly values, index 0 = oldest.
        The await yields to the event loop during the HTTP call (~200ms).
        All four callers of this method run concurrently via asyncio.gather().
        """
        if not self._api_key or self._api_key == "dd-api-key-placeholder":
            # Return synthetic sinusoidal data for local dev / LocalStack testing
            return _synthetic_metrics(LOOKBACK_HOURS)

        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(
                    DATADOG_METRICS_API,
                    headers=self._headers,
                    params={"query": query, "from": start, "to": end},
                )
                resp.raise_for_status()
                data = resp.json()

            series = data.get("series", [])
            if not series:
                return [0.0] * LOOKBACK_HOURS

            # Flatten pointlists: [[timestamp, value], ...] → [value, ...]
            points = series[0].get("pointlist", [])
            return [float(p[1]) if p[1] is not None else 0.0 for p in points]

        except httpx.HTTPError as e:
            logger.warning("datadog_poller.query_failed query=%s err=%s", query[:60], e)
            return [0.0] * LOOKBACK_HOURS


def _dd_endpoint(endpoint: str) -> str:
    """Convert 'POST /v1/orders' → 'post_/v1/orders' for Datadog tag format."""
    return endpoint.lower().replace(" ", "_").replace("/", "\\/")


def _synthetic_metrics(n: int) -> list[float]:
    """
    Returns synthetic hourly values for local dev without a real Datadog account.
    Baseline (hours 25-168): stable ~100ms.
    Current (hours 0-24): spiked ~138ms (38% increase — triggers anomaly detection).
    """
    baseline = [100.0 + 5 * math.sin(i * 0.3) for i in range(n - 24)]
    current = [138.0 + 8 * math.sin(i * 0.5) for i in range(24)]  # 38% spike
    return baseline + current  # oldest → newest


def _synthetic_db_lock_wait_metrics(n: int) -> list[float]:
    """
    Synthetic MySQL lock wait counts for local dev.
    Baseline (hours 25-168): stable ~2 waits/sec — normal background contention.
    Current (hours 0-24): spiked ~6 waits/sec — 200% increase, triggers HIGH anomaly.

    Models the lock contention that builds up when a full table scan holds
    shared locks across 2M rows during a slow SELECT on orders.
    """
    baseline = [2.0 + 0.2 * math.sin(i * 0.3) for i in range(n - 24)]
    current = [6.0 + 0.5 * math.sin(i * 0.5) for i in range(24)]  # 200% spike
    return baseline + current  # oldest → newest


def _synthetic_connection_pool_metrics(n: int) -> list[float]:
    """
    Synthetic HikariCP acquire time for local dev.
    Baseline (hours 25-168): stable ~1ms — healthy pool, connections available instantly.
    Current (hours 0-24): spiked ~2.5ms — 150% increase, triggers MEDIUM anomaly.

    Models the pool pressure that builds when slow queries hold connections
    longer than the pool expects, starving concurrent request threads.
    """
    baseline = [1.0 + 0.05 * math.sin(i * 0.3) for i in range(n - 24)]
    current = [2.5 + 0.2 * math.sin(i * 0.5) for i in range(24)]  # 150% spike
    return baseline + current  # oldest → newest
