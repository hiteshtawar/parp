"""
Datadog APM trace client.

Fetches the slowest spans for a service+endpoint over the last 24 hours.
Runs in parallel with the metrics fetch — total wait = max(metrics, traces) not both.

Used by:
  - observability-triage: parallel with DatadogPoller.poll()
    → APM evidence enriches the Jira ticket body and Slack notification
  - story-execution Stage 1: Attempt 0 of the 4-attempt AST strategy
    → exact class/method names for tree-sitter, no guessing

Local dev (no DD key): returns synthetic evidence matching the intentional
N+1 bug in OrderService.createOrder() so the full pipeline runs without a
real Datadog account.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any

import httpx

from parp.config import get_settings

logger = logging.getLogger(__name__)

DD_SPANS_SEARCH_URL = "https://api.datadoghq.com/api/v2/spans/events/search"
SLOW_SPAN_THRESHOLD_MS = 100  # spans slower than this are "interesting"
MAX_SPANS = 50                 # cap per query


@dataclass
class SlowSpan:
    """One slow span from a trace — maps to an exact class.method in the codebase."""
    span_name: str              # e.g. "InventoryRepository.findById"
    resource: str               # e.g. "SELECT * FROM inventory WHERE product_id = ?"
    avg_duration_ms: float
    call_count: int             # how many times it was called in this trace
    trace_id: str               # link into Datadog trace viewer
    is_n_plus_one: bool = False # True when call_count > 3 for the same span name
    example_sql: str = ""       # for DB spans: the slow query


@dataclass
class APMEvidence:
    """
    Complete APM picture for one service+endpoint.
    Injected into: Stage 1 context (for tree-sitter), Stage 3 Slack DM, Stage 5 PR body.
    """
    service: str
    endpoint: str
    polled_at: str = ""

    # Slow spans, sorted by total_time desc (avg_duration * call_count)
    slow_spans: list[SlowSpan] = field(default_factory=list)

    # Time breakdown from the representative trace
    total_duration_ms: float = 0.0
    db_time_ms: float = 0.0
    external_time_ms: float = 0.0
    app_time_ms: float = 0.0

    # Representative trace for deep-link in Slack / PR
    representative_trace_id: str = ""
    trace_viewer_url: str = ""

    # Extracted method names — used directly by ast_retriever Attempt 0
    method_names: list[str] = field(default_factory=list)
    class_names: list[str] = field(default_factory=list)

    def __post_init__(self):
        if not self.polled_at:
            self.polled_at = datetime.now(timezone.utc).isoformat()

    @property
    def has_n_plus_one(self) -> bool:
        return any(s.is_n_plus_one for s in self.slow_spans)

    @property
    def db_pct(self) -> float:
        if self.total_duration_ms == 0:
            return 0.0
        return self.db_time_ms / self.total_duration_ms * 100

    def to_context_text(self) -> str:
        """
        Formats APM evidence as LLM-readable text for Stage 1 context assembly.
        Injected as part of the assembled_context given to Sonnet.
        """
        if not self.slow_spans:
            return "(No slow spans found in APM for this endpoint)"

        lines = [
            f"=== APM TRACE EVIDENCE ({self.service} — {self.endpoint}) ===",
            f"Representative trace: {self.trace_viewer_url or self.representative_trace_id}",
            f"Total request duration: {self.total_duration_ms:.0f}ms",
            f"  DB time:       {self.db_time_ms:.0f}ms ({self.db_pct:.0f}% of total)",
            f"  External time: {self.external_time_ms:.0f}ms",
            f"  App time:      {self.app_time_ms:.0f}ms",
            "",
            "Slow spans (ordered by total impact):",
        ]

        for span in self.slow_spans:
            marker = " ← N+1 DETECTED" if span.is_n_plus_one else ""
            lines.append(
                f"  {span.span_name} × {span.call_count} calls "
                f"@ {span.avg_duration_ms:.0f}ms each "
                f"= {span.avg_duration_ms * span.call_count:.0f}ms total{marker}"
            )
            if span.example_sql:
                lines.append(f"    SQL: {span.example_sql}")

        if self.has_n_plus_one:
            n1_spans = [s.span_name for s in self.slow_spans if s.is_n_plus_one]
            lines.extend([
                "",
                f"⚠️  N+1 query pattern confirmed: {', '.join(n1_spans)}",
                "    Fix: collect IDs upfront, call findAllById() once.",
            ])

        return "\n".join(lines)

    def to_slack_section(self) -> dict:
        """Slack Block Kit section for Stage 3 engineer DM."""
        if not self.slow_spans:
            return {
                "type": "section",
                "text": {"type": "mrkdwn", "text": "*APM Evidence:* No slow spans found"},
            }

        span_lines = []
        for s in self.slow_spans[:5]:
            marker = " 🔴 N+1" if s.is_n_plus_one else ""
            span_lines.append(
                f"`{s.span_name}` × {s.call_count} @ {s.avg_duration_ms:.0f}ms{marker}"
            )

        trace_link = (
            f"<{self.trace_viewer_url}|View trace in Datadog>"
            if self.trace_viewer_url
            else f"Trace ID: `{self.representative_trace_id}`"
        )

        return {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"*APM Trace Evidence*\n"
                    f"Total: `{self.total_duration_ms:.0f}ms` "
                    f"(DB: `{self.db_time_ms:.0f}ms` = {self.db_pct:.0f}%)\n\n"
                    + "\n".join(span_lines)
                    + f"\n\n{trace_link}"
                ),
            },
        }


class APMClient:
    """
    Fetches slow APM spans from Datadog.
    All HTTP calls use httpx async — each await yields to the event loop.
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

    async def fetch_slow_traces(
        self,
        service: str,
        endpoint: str,
        lookback_hours: int = 24,
    ) -> APMEvidence:
        """
        Fetches slow spans for the given service+endpoint.
        Returns APMEvidence with exact method names for tree-sitter Attempt 0.
        """
        if self._is_local():
            logger.info("apm_client.local_synthetic service=%s endpoint=%s", service, endpoint)
            return _synthetic_apm_evidence(service, endpoint)

        now = datetime.now(timezone.utc)
        start = (now - timedelta(hours=lookback_hours)).isoformat()

        # Datadog Spans Search API — finds the slowest spans
        resource_filter = endpoint.replace("/", "\\/").replace("*", "")
        query = (
            f"service:{service} "
            f"resource_name:{resource_filter} "
            f"@duration:>{SLOW_SPAN_THRESHOLD_MS * 1_000_000}"  # DD uses nanoseconds
        )

        payload = {
            "data": {
                "attributes": {
                    "filter": {
                        "query": query,
                        "from": start,
                        "to": now.isoformat(),
                    },
                    "sort": "-duration",
                    "page": {"limit": MAX_SPANS},
                }
            }
        }

        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                resp = await client.post(
                    f"https://api.{self._dd_site}/api/v2/spans/events/search",
                    headers=self._headers,
                    json=payload,
                )
                resp.raise_for_status()
                data = resp.json()

            return _parse_spans_response(service, endpoint, data)

        except httpx.HTTPError as e:
            logger.warning("apm_client.fetch_failed service=%s endpoint=%s err=%s", service, endpoint, e)
            return APMEvidence(service=service, endpoint=endpoint)

    def _is_local(self) -> bool:
        return not self._api_key or self._api_key in ("dd-api-key-placeholder", "test", "")


def _parse_spans_response(service: str, endpoint: str, data: dict) -> APMEvidence:
    spans_data = data.get("data", [])
    if not spans_data:
        return APMEvidence(service=service, endpoint=endpoint)

    span_groups: dict[str, list[dict]] = {}
    for s in spans_data:
        attrs = s.get("attributes", {})
        name = attrs.get("span_name", attrs.get("operation_name", "unknown"))
        span_groups.setdefault(name, []).append(attrs)

    slow_spans: list[SlowSpan] = []
    total_db_ns = 0
    representative_trace_id = ""

    for span_name, occurrences in span_groups.items():
        durations_ns = [o.get("duration", 0) for o in occurrences]
        avg_ns = sum(durations_ns) / len(durations_ns)
        avg_ms = avg_ns / 1_000_000
        count = len(occurrences)
        is_db = any(
            kw in span_name.lower()
            for kw in ("repository", "findby", "select", "insert", "update", "hibernate", "jdbc")
        )
        example_sql = ""
        if is_db:
            total_db_ns += sum(durations_ns)
            resource = occurrences[0].get("resource_name", "")
            if resource.upper().startswith(("SELECT", "INSERT", "UPDATE", "DELETE")):
                example_sql = resource[:200]

        trace_id = occurrences[0].get("trace_id", "")
        if not representative_trace_id:
            representative_trace_id = trace_id

        slow_spans.append(SlowSpan(
            span_name=span_name,
            resource=occurrences[0].get("resource_name", span_name),
            avg_duration_ms=avg_ms,
            call_count=count,
            trace_id=trace_id,
            is_n_plus_one=count > 3 and is_db,
            example_sql=example_sql,
        ))

    slow_spans.sort(key=lambda s: s.avg_duration_ms * s.call_count, reverse=True)

    # Extract total duration from the first span's parent trace
    first_attrs = spans_data[0].get("attributes", {})
    total_ns = first_attrs.get("trace_metrics", {}).get("duration", 0)
    total_ms = total_ns / 1_000_000 if total_ns else sum(
        s.avg_duration_ms * s.call_count for s in slow_spans
    )
    db_ms = total_db_ns / 1_000_000

    cfg = get_settings()
    dd_site = getattr(cfg, "datadog_site", "datadoghq.com")

    evidence = APMEvidence(
        service=service,
        endpoint=endpoint,
        slow_spans=slow_spans,
        total_duration_ms=total_ms,
        db_time_ms=db_ms,
        external_time_ms=0.0,
        app_time_ms=max(0.0, total_ms - db_ms),
        representative_trace_id=representative_trace_id,
        trace_viewer_url=(
            f"https://app.{dd_site}/apm/trace/{representative_trace_id}"
            if representative_trace_id else ""
        ),
    )
    evidence.method_names = _extract_method_names(slow_spans)
    evidence.class_names = _extract_class_names(slow_spans)
    return evidence


def _extract_method_names(spans: list[SlowSpan]) -> list[str]:
    """
    Pull Java method names from span names.
    'InventoryRepository.findById' → 'findById'
    'OrderService.createOrder'     → 'createOrder'
    """
    methods: list[str] = []
    seen: set[str] = set()
    for span in spans:
        if "." in span.span_name:
            method = span.span_name.rsplit(".", 1)[-1]
            if method not in seen and len(method) > 2:
                seen.add(method)
                methods.append(method)
    return methods


def _extract_class_names(spans: list[SlowSpan]) -> list[str]:
    """
    Pull Java class names from span names.
    'InventoryRepository.findById' → 'InventoryRepository'
    """
    classes: list[str] = []
    seen: set[str] = set()
    for span in spans:
        if "." in span.span_name:
            cls = span.span_name.rsplit(".", 1)[0].split(".")[-1]
            if cls not in seen and len(cls) > 2:
                seen.add(cls)
                classes.append(cls)
    return classes


def _synthetic_apm_evidence(service: str, endpoint: str) -> APMEvidence:
    """
    Synthetic APM data for local dev without a real Datadog account.
    Models the N+1 inventory query bug in OrderService.createOrder().
    5 separate findById calls, each ~190ms → 950ms of DB time in a 1092ms request.
    """
    slow_spans = [
        SlowSpan(
            span_name="InventoryRepository.findById",
            resource="SELECT i.* FROM inventory i WHERE i.product_id = ?",
            avg_duration_ms=190.0,
            call_count=5,
            trace_id="abc123synthetic0001",
            is_n_plus_one=True,
            example_sql="SELECT i.id, i.product_id, i.quantity FROM inventory i WHERE i.product_id = ?",
        ),
        SlowSpan(
            span_name="OrderService.createOrder",
            resource="OrderService.createOrder",
            avg_duration_ms=1092.0,
            call_count=1,
            trace_id="abc123synthetic0001",
            is_n_plus_one=False,
        ),
        SlowSpan(
            span_name="OrderRepository.save",
            resource="INSERT INTO orders (...) VALUES (?)",
            avg_duration_ms=12.0,
            call_count=1,
            trace_id="abc123synthetic0001",
            is_n_plus_one=False,
            example_sql="INSERT INTO orders (id, customer_id, status, total_amount) VALUES (?, ?, ?, ?)",
        ),
    ]

    cfg = get_settings()
    dd_site = getattr(cfg, "datadog_site", "datadoghq.com")

    evidence = APMEvidence(
        service=service,
        endpoint=endpoint,
        slow_spans=slow_spans,
        total_duration_ms=1092.0,
        db_time_ms=950.0 + 12.0,      # 5 × findById + save
        external_time_ms=0.0,
        app_time_ms=1092.0 - 962.0,
        representative_trace_id="abc123synthetic0001",
        trace_viewer_url=f"https://app.{dd_site}/apm/trace/abc123synthetic0001",
        method_names=["findById", "createOrder", "save"],
        class_names=["InventoryRepository", "OrderService", "OrderRepository"],
    )
    return evidence


def merge_apm_evidence(historical: APMEvidence | None, fresh: APMEvidence) -> APMEvidence:
    """
    Combine 9am Part-1 snapshot (historical) with a fresh 24h fetch (fresh).

    Why merge instead of replace:
    - historical: 3 slow traces from 8:47am — the incident detection moment
    - fresh: 50 slow traces accumulated by 2pm — much stronger statistical signal
    - merged: fresh as primary, historical fills any gaps the fresh window missed

    Merge strategy for slow_spans:
    - For each span_name present in both: weighted average of duration, summed call counts
    - Spans only in historical: kept (they happened, even if no longer in 24h window)
    - Spans only in fresh: kept as primary evidence
    - N+1 flag: true if either snapshot saw it
    - Timing totals: always from fresh (more representative steady-state)
    - Trace URL: fresh preferred, historical as fallback
    """
    if historical is None:
        return fresh

    # Build lookup from historical spans
    hist_by_name: dict[str, SlowSpan] = {s.span_name: s for s in historical.slow_spans}
    fresh_by_name: dict[str, SlowSpan] = {s.span_name: s for s in fresh.slow_spans}

    merged_spans: list[SlowSpan] = []

    # Process all span names from both snapshots
    all_names = dict.fromkeys(
        [s.span_name for s in fresh.slow_spans] +
        [s.span_name for s in historical.slow_spans]
    )

    for span_name in all_names:
        h = hist_by_name.get(span_name)
        f = fresh_by_name.get(span_name)

        if f and h:
            # Both snapshots saw this span — weighted average duration, combined call count
            total_calls = f.call_count + h.call_count
            weighted_avg = (
                (f.avg_duration_ms * f.call_count + h.avg_duration_ms * h.call_count)
                / total_calls
            )
            merged_spans.append(SlowSpan(
                span_name=span_name,
                resource=f.resource or h.resource,
                avg_duration_ms=weighted_avg,
                call_count=total_calls,
                trace_id=f.trace_id or h.trace_id,
                is_n_plus_one=f.is_n_plus_one or h.is_n_plus_one,
                example_sql=f.example_sql or h.example_sql,
            ))
        elif f:
            merged_spans.append(f)
        elif h:
            # Only in historical — include with a note, lower weight
            merged_spans.append(SlowSpan(
                span_name=h.span_name,
                resource=h.resource,
                avg_duration_ms=h.avg_duration_ms,
                call_count=h.call_count,
                trace_id=h.trace_id,
                is_n_plus_one=h.is_n_plus_one,
                example_sql=h.example_sql,
            ))

    merged_spans.sort(key=lambda s: s.avg_duration_ms * s.call_count, reverse=True)

    result = APMEvidence(
        service=fresh.service,
        endpoint=fresh.endpoint,
        slow_spans=merged_spans,
        # Timing from fresh snapshot — more representative than the incident moment
        total_duration_ms=fresh.total_duration_ms or historical.total_duration_ms,
        db_time_ms=fresh.db_time_ms or historical.db_time_ms,
        external_time_ms=fresh.external_time_ms,
        app_time_ms=fresh.app_time_ms,
        # Trace URL: fresh preferred (more recent for engineer review), historical as fallback
        representative_trace_id=fresh.representative_trace_id or historical.representative_trace_id,
        trace_viewer_url=fresh.trace_viewer_url or historical.trace_viewer_url,
        # Class/method names: union of both — fresh primary, historical fills gaps
        method_names=list(dict.fromkeys(fresh.method_names + historical.method_names)),
        class_names=list(dict.fromkeys(fresh.class_names + historical.class_names)),
    )
    return result


_apm_client: APMClient | None = None


def get_apm_client() -> APMClient:
    global _apm_client
    if _apm_client is None:
        _apm_client = APMClient()
    return _apm_client
