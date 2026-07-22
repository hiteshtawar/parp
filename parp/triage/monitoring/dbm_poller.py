"""
Datadog Database Monitoring (DBM) client.

Fetches slow query digests for a service — triggered only when a DB anomaly
is detected by AnomalyDetector.detect_db(). Not polled on every POLL_METRICS tick.

Datadog DBM API: /api/v2/database_monitoring/queries
Requires: DD API key + App key with database_monitoring_read scope.

What it returns:
  - Top slow queries sorted by total execution time (avg_duration × call count)
  - Normalized query digest — parameterized, safe to log and compare
  - EXPLAIN output if Datadog DBM Pro captured it
  - Table name, query type, full scan indicator

Local dev: returns synthetic evidence matching the orders full table scan scenario
so the full pipeline can run without a real Datadog DBM subscription.

Java equivalent: a @Repository that calls an external diagnostic API — the results
are passed to DBAnalyzer (@Service) the same way a DAO result is passed to a service.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta

import httpx

from parp.config import get_settings

logger = logging.getLogger(__name__)

DBM_QUERIES_URL = "https://api.{site}/api/v2/database_monitoring/queries"
MAX_SLOW_QUERIES = 5   # top 5 by total execution time is enough for diagnosis


@dataclass
class SlowQuery:
    """
    One slow query digest from Datadog DBM.

    query_digest is the normalized, parameterized version of the SQL —
    literal values replaced with ? so identical queries from different
    callers hash to the same digest regardless of parameter values.
    """
    query_digest: str           # e.g. "SELECT * FROM orders WHERE shop_id = ? AND created_at > ?"
    query_signature: str        # Datadog's internal hash for this query shape
    avg_duration_ms: float
    execution_count: int        # number of calls in the lookback window
    total_time_ms: float        # avg_duration_ms × execution_count — sort key
    query_type: str             # "SELECT" | "INSERT" | "UPDATE" | "DELETE"
    table_name: str             # primary table being accessed
    explain_plan: str           # EXPLAIN output if DBM Pro captured it, else ""
    has_full_scan: bool         # True when EXPLAIN shows type:ALL or Using filesort


@dataclass
class DBMEvidence:
    """
    Complete slow query picture for one service.
    Passed directly to DBAnalyzer to identify the root cause of the DB anomaly.

    Java equivalent: a DTO that carries DBM diagnostic data from the integration
    layer to the analysis service — like a QueryMetricsDto passed to a DiagnosticService.
    """
    service: str
    polled_at: str = ""
    slow_queries: list[SlowQuery] = field(default_factory=list)

    def __post_init__(self):
        if not self.polled_at:
            self.polled_at = datetime.now(timezone.utc).isoformat()

    @property
    def worst_query(self) -> SlowQuery | None:
        """The query with the highest total execution time — most likely root cause."""
        if not self.slow_queries:
            return None
        return max(self.slow_queries, key=lambda slow_query: slow_query.total_time_ms)

    def to_context_text(self) -> str:
        """
        Formats slow query evidence as plain text for the LLM prompt in DBAnalyzer.
        Each query is a clearly separated block — easy for Haiku to parse.
        """
        if not self.slow_queries:
            return "(No slow queries found in Datadog DBM for this service)"

        lines = [
            f"=== DATADOG DBM — SLOW QUERY EVIDENCE ({self.service}) ===",
            f"Polled at: {self.polled_at}",
            f"Queries shown: {len(self.slow_queries)} (sorted by total execution time)",
            "",
        ]

        for index, slow_query in enumerate(self.slow_queries, start=1):
            lines.extend([
                f"--- Query {index} ---",
                f"SQL:        {slow_query.query_digest}",
                f"Table:      {slow_query.table_name}",
                f"Avg time:   {slow_query.avg_duration_ms:.0f}ms",
                f"Executions: {slow_query.execution_count:,} (last 24h)",
                f"Total time: {slow_query.total_time_ms:,.0f}ms",
                f"Full scan:  {slow_query.has_full_scan}",
            ])
            if slow_query.explain_plan:
                lines.append(f"EXPLAIN:    {slow_query.explain_plan}")
            lines.append("")

        return "\n".join(lines)


class DBMPoller:
    """
    Polls Datadog DBM for slow query digests.

    Only called after AnomalyDetector.detect_db() flags a DB anomaly.
    Not part of the baseline POLL_METRICS flow — only runs when there
    is already a signal worth investigating.

    Java equivalent: a @Repository that wraps an external HTTP API — one
    public method, one responsibility, injected into the service that needs it.
    """

    def __init__(self) -> None:
        cfg = get_settings()
        self._api_key = cfg.datadog_api_key
        self._app_key = cfg.datadog_app_key
        self._dd_site = getattr(cfg, "datadog_site", "datadoghq.com")
        self._headers = {
            "DD-API-KEY": self._api_key,
            "DD-APPLICATION-KEY": self._app_key,
            "Content-Type": "application/json",
        }

    async def fetch_slow_queries(
        self,
        service: str,
        lookback_hours: int = 24,
    ) -> DBMEvidence:
        """
        Fetches the top slow queries for a service from Datadog DBM.
        Results are sorted by total execution time (worst offender first).

        Args:
            service: the Datadog service tag, e.g. "order-service"
            lookback_hours: how far back to search. Default 24h matches
                            the anomaly detection window.

        Returns:
            DBMEvidence with up to 5 slow queries, ready to pass to DBAnalyzer.
        """
        if self._is_local():
            logger.info("dbm_poller.local_synthetic service=%s", service)
            return _synthetic_dbm_evidence(service)

        now = datetime.now(timezone.utc)
        start = now - timedelta(hours=lookback_hours)

        params = {
            "filter[service]": service,
            "filter[from]": start.isoformat(),
            "filter[to]": now.isoformat(),
            "sort": "-avg_duration",
            "page[limit]": MAX_SLOW_QUERIES,
        }

        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                resp = await client.get(
                    DBM_QUERIES_URL.format(site=self._dd_site),
                    headers=self._headers,
                    params=params,
                )
                # await: Datadog API is a network call — yields to event loop
                # Java equivalent: CompletableFuture.get() but async
                resp.raise_for_status()
                data = resp.json()

            logger.info(
                "dbm_poller.fetched service=%s queries=%d",
                service, len(data.get("data", [])),
            )
            return _parse_dbm_response(service, data)

        except httpx.HTTPError as error:
            logger.warning(
                "dbm_poller.fetch_failed service=%s err=%s — continuing without DBM evidence",
                service, error,
            )
            return DBMEvidence(service=service)

    def _is_local(self) -> bool:
        return not self._api_key or self._api_key in ("dd-api-key-placeholder", "test", "")


# ── Response parsing ──────────────────────────────────────────────────────────

def _parse_dbm_response(service: str, data: dict) -> DBMEvidence:
    queries_data = data.get("data", [])
    if not queries_data:
        logger.info("dbm_poller.empty_response service=%s", service)
        return DBMEvidence(service=service)

    slow_queries: list[SlowQuery] = []

    for item in queries_data:
        attributes = item.get("attributes", {})
        query_signature_obj = attributes.get("query_signature", {})
        query_digest = query_signature_obj.get("normalized_query", "")

        avg_duration_ns = attributes.get("avg_duration", 0)
        avg_duration_ms = avg_duration_ns / 1_000_000
        execution_count = attributes.get("count", 0)
        total_time_ms = avg_duration_ms * execution_count

        explain_plan = attributes.get("explain_plan", {}).get("definition", "")
        table_name = _extract_table_name(query_digest)

        slow_queries.append(SlowQuery(
            query_digest=query_digest,
            query_signature=item.get("id", ""),
            avg_duration_ms=avg_duration_ms,
            execution_count=execution_count,
            total_time_ms=total_time_ms,
            query_type=_extract_query_type(query_digest),
            table_name=table_name,
            explain_plan=explain_plan,
            has_full_scan=_detect_full_scan(explain_plan),
        ))

    slow_queries.sort(key=lambda slow_query: slow_query.total_time_ms, reverse=True)

    return DBMEvidence(service=service, slow_queries=slow_queries)


def _extract_table_name(query_digest: str) -> str:
    """
    Best-effort extraction of the primary table name from a normalized SQL query.
    Looks for the table name after FROM, INTO, UPDATE, or JOIN keywords.
    """
    upper_query = query_digest.upper().strip()
    for keyword in ("FROM ", "INTO ", "UPDATE ", "JOIN "):
        keyword_index = upper_query.find(keyword)
        if keyword_index == -1:
            continue
        after_keyword = query_digest[keyword_index + len(keyword):].strip()
        table_name = after_keyword.split()[0].strip("`\"' ,")
        if table_name:
            return table_name
    return "unknown"


def _extract_query_type(query_digest: str) -> str:
    """Extracts SELECT / INSERT / UPDATE / DELETE from the first word of the query."""
    stripped = query_digest.strip().upper()
    if not stripped:
        return "UNKNOWN"
    first_word = stripped.split()[0]
    if first_word in ("SELECT", "INSERT", "UPDATE", "DELETE"):
        return first_word
    return "UNKNOWN"


def _detect_full_scan(explain_plan: str) -> bool:
    """
    True when the EXPLAIN output contains signs of a full table scan.
    'type: ALL' is the primary signal — it means no index was used.
    'Using filesort' means MySQL had to sort all rows in memory.
    """
    if not explain_plan:
        return False
    lower_plan = explain_plan.lower()
    return (
        "type: all" in lower_plan
        or "using filesort" in lower_plan
        or "using temporary" in lower_plan
    )


# ── Synthetic data for local dev ──────────────────────────────────────────────

def _synthetic_dbm_evidence(service: str) -> DBMEvidence:
    """
    Synthetic DBM evidence for local dev without a Datadog DBM subscription.

    Models a full table scan on orders(shop_id, created_at) — the textbook
    missing index scenario that causes connection pool pressure during peak traffic.
    Two queries returned: the worst offender and a secondary to give Haiku context.
    """
    explain_output = (
        "id: 1 | select_type: SIMPLE | table: orders | type: ALL "
        "| possible_keys: NULL | key: NULL | rows: 2100000 | Extra: Using filesort"
    )

    worst_query = SlowQuery(
        query_digest="SELECT * FROM orders WHERE shop_id = ? AND created_at > ?",
        query_signature="synthetic-sig-001",
        avg_duration_ms=847.0,
        execution_count=4200,
        total_time_ms=847.0 * 4200,
        query_type="SELECT",
        table_name="orders",
        explain_plan=explain_output,
        has_full_scan=True,
    )

    secondary_query = SlowQuery(
        query_digest="SELECT COUNT(*) FROM orders WHERE shop_id = ?",
        query_signature="synthetic-sig-002",
        avg_duration_ms=312.0,
        execution_count=1800,
        total_time_ms=312.0 * 1800,
        query_type="SELECT",
        table_name="orders",
        explain_plan="",
        has_full_scan=False,
    )

    return DBMEvidence(
        service=service,
        slow_queries=[worst_query, secondary_query],
    )


# ── Module-level singleton ────────────────────────────────────────────────────

_dbm_poller: DBMPoller | None = None


def get_dbm_poller() -> DBMPoller:
    global _dbm_poller
    if _dbm_poller is None:
        _dbm_poller = DBMPoller()
    return _dbm_poller
