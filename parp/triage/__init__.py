"""
TriageTool — Part 1 observability triage as a pipegate TriggerTool.

Implements pipegate.TriggerTool. Receives a single POLL_METRICS message
(sent daily by EventBridge) and fans out into N independent pipeline jobs —
one per newly detected anomaly.

Flow for each POLL_METRICS message:
  1. Poll Datadog metrics + APM in parallel across all monitored services
  2. Run anomaly detector (rolling-mean threshold comparison)
  3. Dedup: skip anomalies already active or in-execution
  4. For each new anomaly:
       a. Claude Haiku → structured Jira ticket
       b. Create Jira ticket
       c. Store signal record in DynamoDB
       d. Emit seed dict  ← pipegate creates a new job from this
  5. Return all seeds → pipegate spawns N jobs concurrently

The Slack notification (Execute Now / Backlog / Delete) is NOT posted here.
It is posted by LeadershipGate.send() when the pipeline reaches the leadership
gate stage — keeping the notification logic with the gate that owns the verdict.

This separation means TriageTool has zero knowledge of Slack. It only knows
about metrics, anomaly detection, Jira, and DynamoDB signals.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import uuid
from typing import Any

from parp.config import get_settings
from parp.triage.monitoring.datadog_poller import DatadogPoller
from parp.triage.monitoring.dbm_poller import get_dbm_poller
from parp.triage.detection.anomaly_detector import AnomalyDetector, Anomaly
from parp.triage.detection.db_analyzer import DBAnalyzer
from parp.triage.tickets.ticket_generator import TicketGenerator
from parp.integrations.dynamodb import get_signals_table
from parp.integrations.jira import get_jira_client
from parp.models.signal import SignalRecord, SignalStatus, SignalSeverity

logger = logging.getLogger(__name__)


class TriageTool:
    """
    pipegate.TriggerTool — daily observability triage.

    Returns one seed per new (non-duplicate) anomaly detected.
    Each seed becomes an independent pipeline job starting at the
    leadership_gate stage, where the engineer/leadership decides
    whether to execute, defer, or discard the fix.
    """
    name = "triage"

    async def run(self, message: dict[str, Any]) -> list[dict[str, Any]]:
        cfg = get_settings()
        poller = DatadogPoller()
        dbm_poller = get_dbm_poller()
        detector = AnomalyDetector()
        generator = TicketGenerator()

        logger.info("triage.start services=%d", len(cfg.monitored_services))

        seeds: list[dict[str, Any]] = []

        # ── Path A: HTTP metrics + APM ─────────────────────────────────────────
        http_tasks = [
            _poll_service_with_apm(poller, svc["name"], svc["primary_endpoint"])
            for svc in cfg.monitored_services
        ]
        http_results = await asyncio.gather(*http_tasks, return_exceptions=True)

        for svc_cfg, result in zip(cfg.monitored_services, http_results):
            if isinstance(result, Exception):
                logger.error("triage.http_failed service=%s err=%s", svc_cfg["name"], result)
                continue

            metrics, apm_evidence = result
            for anomaly in detector.detect(metrics):
                seed = await _process_anomaly(anomaly, generator, apm_evidence)
                if seed:
                    seeds.append(seed)

        # ── Path B: DB health metrics ───────────────────────────────────────────
        db_tasks = [
            _poll_service_db_health(poller, dbm_poller, detector, generator, svc["name"])
            for svc in cfg.monitored_services
        ]
        db_seed_lists = await asyncio.gather(*db_tasks, return_exceptions=True)

        for result in db_seed_lists:
            if isinstance(result, list):
                seeds.extend(result)

        logger.info("triage.done anomalies_spawning=%d", len(seeds))
        return seeds


# ── Internal helpers ───────────────────────────────────────────────────────────

async def _poll_service_with_apm(poller: DatadogPoller, service: str, endpoint: str):
    """Fetch metrics + APM traces in parallel for one service."""
    from parp.integrations.apm import APMEvidence, get_apm_client
    apm_client = get_apm_client()
    metrics, apm_evidence = await asyncio.gather(
        poller.poll(service, endpoint),
        _safe_apm_fetch(apm_client, service, endpoint),
    )
    logger.info(
        "triage.service_polled service=%s apm_spans=%d",
        service, len(apm_evidence.slow_spans) if apm_evidence else 0,
    )
    return metrics, apm_evidence


async def _safe_apm_fetch(apm_client, service: str, endpoint: str):
    from parp.integrations.apm import APMEvidence
    try:
        return await apm_client.fetch_slow_traces(service, endpoint)
    except Exception:
        logger.warning("triage.apm_fetch_failed service=%s", service)
        return None


async def _poll_service_db_health(
    poller: DatadogPoller,
    dbm_poller,
    detector: AnomalyDetector,
    generator: TicketGenerator,
    service: str,
) -> list[dict[str, Any]]:
    seeds: list[dict[str, Any]] = []
    try:
        db_health_metrics = await poller.poll_db_health(service)
        db_anomalies = detector.detect_db(db_health_metrics)
        if not db_anomalies:
            return seeds

        dbm_evidence = await dbm_poller.fetch_slow_queries(service)
        db_analyzer = DBAnalyzer()
        db_analysis = await db_analyzer.analyze(db_anomalies, dbm_evidence)

        for anomaly in db_anomalies:
            seed = await _process_db_anomaly(anomaly, generator, dbm_evidence, db_analysis)
            if seed:
                seeds.append(seed)
    except Exception:
        logger.exception("triage.db_health_failed service=%s", service)
    return seeds


async def _process_anomaly(
    anomaly: Anomaly,
    generator: TicketGenerator,
    apm_evidence: Any | None,
) -> dict[str, Any] | None:
    """
    Dedup check → generate Jira ticket → store signal → return seed.
    Returns None if the anomaly is already active (deduplicated).
    """
    fingerprint = _fingerprint(anomaly)
    signals = get_signals_table()

    existing = await signals.get(fingerprint)
    if existing and existing.status in (SignalStatus.ACTIVE, SignalStatus.IN_EXECUTION):
        logger.info("triage.dedup_skipped fingerprint=%s status=%s", fingerprint, existing.status)
        return None

    logger.info(
        "triage.new_anomaly fingerprint=%s service=%s metric=%s severity=%s",
        fingerprint, anomaly.service, anomaly.metric_type, anomaly.severity,
    )

    ticket = await generator.generate(anomaly, apm_evidence=apm_evidence)
    jira = get_jira_client()
    jira_ticket_id = await jira.create_ticket(
        summary=ticket.summary,
        description=_format_jira_description(anomaly, ticket, apm_evidence),
        issue_type="Bug",
        priority=ticket.priority,
        labels=ticket.labels,
    )
    logger.info("triage.jira_created id=%s", jira_ticket_id)

    job_id = str(uuid.uuid4())
    signal = SignalRecord(
        fingerprint_hash=fingerprint,
        service=anomaly.service,
        endpoint=anomaly.endpoint,
        metric_type=anomaly.metric_type,
        jira_ticket_id=jira_ticket_id,
        status=SignalStatus.ACTIVE,
        severity=SignalSeverity(anomaly.severity.value),
        current_mean=anomaly.current_mean,
        baseline_mean=anomaly.baseline_mean,
        delta_pct=anomaly.delta_pct,
    )
    await signals.put_if_not_exists(signal)

    # Serialize apm_evidence for job.state (it must be JSON-serialisable)
    apm_dict: dict[str, Any] = {}
    if apm_evidence:
        apm_dict = {
            "service": apm_evidence.service,
            "endpoint": apm_evidence.endpoint,
            "total_duration_ms": apm_evidence.total_duration_ms,
            "db_time_ms": apm_evidence.db_time_ms,
            "trace_viewer_url": apm_evidence.trace_viewer_url,
            "has_n_plus_one": apm_evidence.has_n_plus_one,
            "slow_spans": [
                {
                    "span_name": s.span_name,
                    "call_count": s.call_count,
                    "avg_duration_ms": s.avg_duration_ms,
                    "is_n_plus_one": s.is_n_plus_one,
                    "example_sql": s.example_sql,
                }
                for s in apm_evidence.slow_spans[:10]
            ],
        }

    return {
        "job_id": job_id,
        "jira_ticket_id": jira_ticket_id,
        # "source" tells ClassifierTool to skip the LLM eligibility check —
        # triage already confirmed this anomaly is real, new, and actionable.
        "source": "OBSERVABILITY",
        "service": anomaly.service,
        "endpoint": anomaly.endpoint,
        "metric_type": anomaly.metric_type,
        "severity": anomaly.severity.value,
        "delta_pct": anomaly.delta_pct,
        "fingerprint_hash": fingerprint,
        "apm_evidence": apm_dict,
        "anomaly_summary": ticket.summary,
    }


async def _process_db_anomaly(
    anomaly: Anomaly,
    generator: TicketGenerator,
    dbm_evidence: Any,
    db_analysis: Any,
) -> dict[str, Any] | None:
    """Same as _process_anomaly but for DB-health anomalies."""
    fingerprint = _fingerprint(anomaly)
    signals = get_signals_table()

    existing = await signals.get(fingerprint)
    if existing and existing.status in (SignalStatus.ACTIVE, SignalStatus.IN_EXECUTION):
        logger.info("triage.db_dedup_skipped fingerprint=%s", fingerprint)
        return None

    ticket = await generator.generate(anomaly, apm_evidence=None)

    jira_description = _format_jira_description(anomaly, ticket, apm_evidence=None)
    if db_analysis:
        jira_description += db_analysis.to_jira_section()

    jira = get_jira_client()
    jira_ticket_id = await jira.create_ticket(
        summary=ticket.summary,
        description=jira_description,
        issue_type="Bug",
        priority=ticket.priority,
        labels=ticket.labels + ["db-performance", "missing-index"],
    )
    logger.info("triage.db_jira_created id=%s", jira_ticket_id)

    job_id = str(uuid.uuid4())
    signal = SignalRecord(
        fingerprint_hash=fingerprint,
        service=anomaly.service,
        endpoint=anomaly.endpoint,
        metric_type=anomaly.metric_type,
        jira_ticket_id=jira_ticket_id,
        status=SignalStatus.ACTIVE,
        severity=SignalSeverity(anomaly.severity.value),
        current_mean=anomaly.current_mean,
        baseline_mean=anomaly.baseline_mean,
        delta_pct=anomaly.delta_pct,
    )
    await signals.put_if_not_exists(signal)

    return {
        "job_id": job_id,
        "jira_ticket_id": jira_ticket_id,
        "source": "OBSERVABILITY",
        "service": anomaly.service,
        "endpoint": anomaly.endpoint,
        "metric_type": anomaly.metric_type,
        "severity": anomaly.severity.value,
        "delta_pct": anomaly.delta_pct,
        "fingerprint_hash": fingerprint,
        "apm_evidence": {},
        "anomaly_summary": ticket.summary,
        "db_analysis": db_analysis.to_dict() if db_analysis else {},
    }


def _fingerprint(anomaly: Anomaly) -> str:
    raw = f"{anomaly.service}:{anomaly.metric_type}:{anomaly.endpoint}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def _format_jira_description(anomaly: Anomaly, ticket: Any, apm_evidence: Any) -> str:
    criteria = "\n".join(f"* {ac}" for ac in ticket.acceptance_criteria)
    return (
        f"{ticket.description}\n\n"
        f"*Anomaly Details*\n"
        f"| Service | {anomaly.service} |\n"
        f"| Endpoint | {anomaly.endpoint} |\n"
        f"| Metric | {anomaly.metric_type} |\n"
        f"| Change | {anomaly.delta_pct:+.1f}% ({anomaly.direction}) |\n"
        f"| Severity | {anomaly.severity.value} |\n\n"
        f"*Acceptance Criteria*\n{criteria}\n\n"
        f"_Auto-generated by PARP Observability Triage_"
    )
