"""
Database Analyzer — takes DBM slow query evidence + DB anomaly signals
and returns a concrete index recommendation via Claude Haiku.

Input:
    db_anomalies: list[Anomaly]  — lock_wait and/or connection_pool_wait signals
    dbm_evidence: DBMEvidence    — slow query digests from Datadog DBM

Output:
    DBAnalysis — index name, migration SQL, rollback SQL, risk assessment

Why Haiku and not Sonnet:
    The diagnosis is deterministic given the inputs — EXPLAIN output showing
    type:ALL on a WHERE clause is a clear missing index signal. Haiku handles
    this well and costs ~$0.001 per call. Sonnet is reserved for the planning
    stage where creative reasoning across 50k tokens of context is needed.

Java equivalent: a @Service that calls an external AI API with structured
input and maps the structured JSON response to a domain object — like calling
a fraud-detection API and mapping the result to a RiskAssessment.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass

from parp.triage.monitoring.dbm_poller import DBMEvidence
from parp.triage.detection.anomaly_detector import Anomaly
from parp.integrations.bedrock import get_llm_client

logger = logging.getLogger(__name__)

_SYSTEM_PROMPT = """\
You are a senior database engineer specializing in MySQL performance.

You will receive:
  1. DB anomaly signals — lock wait time spike and/or connection pool wait spike
  2. Slow query evidence from Datadog DBM — query digests, execution counts, EXPLAIN output

Your job: identify the root cause and recommend the specific index that would fix it.

Return ONLY valid JSON with no explanation, no markdown fences, in this exact shape:
{
  "table_name": "orders",
  "query_digest": "SELECT * FROM orders WHERE shop_id = ? AND created_at > ?",
  "root_cause": "Full table scan on orders — no composite index on (shop_id, created_at)",
  "suggested_index_name": "idx_orders_shop_created",
  "suggested_index_sql": "CREATE INDEX idx_orders_shop_created ON orders(shop_id, created_at);",
  "migration_sql": "pt-online-schema-change --alter \\"ADD INDEX idx_orders_shop_created (shop_id, created_at)\\" D=checkout,t=orders --execute",
  "rollback_sql": "DROP INDEX idx_orders_shop_created ON orders;",
  "estimated_query_time_before_ms": 847,
  "estimated_query_time_after_ms": 3,
  "risk_level": "LOW",
  "risk_note": "Additive change only. Table has ~2M rows — use pt-osc to avoid locking.",
  "confidence": "HIGH"
}

Index design rules:
  - Equality columns first, range columns last in composite index
  - If EXPLAIN shows type:ALL → confidence HIGH
  - If no EXPLAIN but avg_duration > 500ms with high execution_count → confidence MEDIUM
  - If table has > 10M rows in EXPLAIN (rows field), always use pt-online-schema-change
  - risk_level: LOW for additive new index, MEDIUM for widening existing index, HIGH for anything else

Confidence rules:
  - HIGH: EXPLAIN shows type:ALL or Using filesort for a clearly indexable WHERE clause
  - MEDIUM: no EXPLAIN but strong circumstantial evidence (slow + high volume)
  - LOW: insufficient evidence — explain why in risk_note
"""


@dataclass
class DBAnalysis:
    """
    Structured index recommendation produced by DBAnalyzer.

    Included in the Jira ticket body (via to_jira_section()) and the
    Slack leadership notification (via to_slack_section()).

    Java equivalent: a domain object like RiskAssessment — it carries
    structured analysis results from a service layer to the presentation layer.
    """
    table_name: str
    query_digest: str
    root_cause: str
    suggested_index_name: str
    suggested_index_sql: str
    migration_sql: str
    rollback_sql: str
    estimated_query_time_before_ms: float
    estimated_query_time_after_ms: float
    risk_level: str    # "LOW" | "MEDIUM" | "HIGH"
    risk_note: str
    confidence: str    # "HIGH" | "MEDIUM" | "LOW"

    def to_jira_section(self) -> str:
        """
        Jira wiki markup block appended to the ticket description.
        Gives the engineer everything they need to act without leaving Jira.
        """
        impact_line = (
            f"{self.estimated_query_time_before_ms:.0f}ms → "
            f"{self.estimated_query_time_after_ms:.0f}ms per query"
        )
        return (
            f"\n\n*Database Analysis (PARP)*\n"
            f"| Field | Value |\n"
            f"|-------|-------|\n"
            f"| Root cause | {self.root_cause} |\n"
            f"| Affected query | {{code}}{self.query_digest}{{code}} |\n"
            f"| Suggested index | {{code}}{self.suggested_index_sql}{{code}} |\n"
            f"| Migration | {{code}}{self.migration_sql}{{code}} |\n"
            f"| Rollback | {{code}}{self.rollback_sql}{{code}} |\n"
            f"| Estimated impact | {impact_line} |\n"
            f"| Risk | {self.risk_level} — {self.risk_note} |\n"
            f"| Confidence | {self.confidence} |\n"
        )

    def to_slack_section(self) -> dict:
        """
        Slack Block Kit section shown in the leadership notification below the
        anomaly summary. Keeps it brief — the full analysis is in Jira.
        """
        impact_line = (
            f"{self.estimated_query_time_before_ms:.0f}ms → "
            f"{self.estimated_query_time_after_ms:.0f}ms"
        )
        return {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"*DB Analysis*  |  Risk: `{self.risk_level}`  "
                    f"|  Confidence: `{self.confidence}`\n"
                    f"`{self.root_cause}`\n\n"
                    f"*Slow query:* `{self.query_digest[:80]}`\n"
                    f"*Fix:* `{self.suggested_index_sql}`\n"
                    f"*Estimated impact:* {impact_line}"
                ),
            },
        }


class DBAnalyzer:
    """
    Analyzes DB anomaly signals + slow query evidence to produce an index recommendation.

    Calls Claude Haiku with a structured prompt and maps the JSON response
    to a DBAnalysis dataclass. Returns None if evidence is insufficient or
    Haiku cannot produce a confident recommendation.

    Java equivalent: a @Service that aggregates data from multiple @Repositories
    and calls an external AI API — like an EnrichmentService that calls a
    third-party classification endpoint.
    """

    async def analyze(
        self,
        db_anomalies: list[Anomaly],
        dbm_evidence: DBMEvidence,
    ) -> DBAnalysis | None:
        """
        Produces a concrete index recommendation from anomaly signals + DBM evidence.

        Returns None (not raises) when:
          - No slow queries found in DBM evidence
          - Haiku returns confidence LOW
          - JSON parsing fails

        Args:
            db_anomalies: flagged anomalies from AnomalyDetector.detect_db()
            dbm_evidence: slow query digests from DBMPoller.fetch_slow_queries()

        Returns:
            DBAnalysis with migration SQL and impact estimate, or None.
        """
        worst_query = dbm_evidence.worst_query
        if worst_query is None:
            logger.warning(
                "db_analyzer.no_slow_queries service=%s — skipping analysis",
                dbm_evidence.service,
            )
            return None

        logger.info(
            "db_analyzer.analyze.start service=%s worst_query_table=%s "
            "avg_ms=%.0f executions=%d",
            dbm_evidence.service,
            worst_query.table_name,
            worst_query.avg_duration_ms,
            worst_query.execution_count,
        )

        user_prompt = _build_prompt(db_anomalies, dbm_evidence)

        llm = get_llm_client()
        try:
            raw_response = await llm.invoke_haiku(
                system=_SYSTEM_PROMPT,
                user=user_prompt,
                temperature=0.0,
            )
            # await: Bedrock/Anthropic is a network call — yields to the event loop
            # Java equivalent: CompletableFuture.get() but async
        except Exception as error:
            logger.error(
                "db_analyzer.llm_failed service=%s err=%s",
                dbm_evidence.service, error,
            )
            return None

        db_analysis = _parse_response(raw_response, dbm_evidence.service)

        if db_analysis is None:
            return None

        if db_analysis.confidence == "LOW":
            logger.warning(
                "db_analyzer.low_confidence service=%s risk_note=%s — returning None",
                dbm_evidence.service, db_analysis.risk_note,
            )
            return None

        logger.info(
            "db_analyzer.analyze.done service=%s table=%s index=%s "
            "impact=%.0fms→%.0fms confidence=%s",
            dbm_evidence.service,
            db_analysis.table_name,
            db_analysis.suggested_index_name,
            db_analysis.estimated_query_time_before_ms,
            db_analysis.estimated_query_time_after_ms,
            db_analysis.confidence,
        )

        return db_analysis


# ── Private helpers ───────────────────────────────────────────────────────────

def _build_prompt(db_anomalies: list[Anomaly], dbm_evidence: DBMEvidence) -> str:
    """
    Builds the user prompt for Haiku.
    Anomaly signals come first (the trigger), DBM evidence comes second (the evidence).
    """
    anomaly_lines = []
    for anomaly in db_anomalies:
        anomaly_lines.append(
            f"  - {anomaly.metric_type}: {anomaly.delta_pct:+.1f}% over baseline "
            f"(current={anomaly.current_mean:.2f}, baseline={anomaly.baseline_mean:.2f}, "
            f"severity={anomaly.severity.value})"
        )

    anomaly_section = (
        "\n".join(anomaly_lines) if anomaly_lines
        else "  (no DB anomaly signals — called directly)"
    )

    return (
        f"=== DB ANOMALY SIGNALS ===\n"
        f"{anomaly_section}\n"
        f"\n"
        f"{dbm_evidence.to_context_text()}\n"
        f"\n"
        f"Identify the root cause and recommend the index that would fix it."
    )


def _parse_response(raw_response: str, service: str) -> DBAnalysis | None:
    """
    Parses Haiku's JSON response into a DBAnalysis.
    Returns None and logs if the JSON is missing or malformed.
    """
    try:
        cleaned = raw_response.strip()

        # Haiku occasionally wraps JSON in markdown code fences despite the prompt
        if cleaned.startswith("```"):
            lines = cleaned.split("\n")
            lines = [line for line in lines if not line.startswith("```")]
            cleaned = "\n".join(lines).strip()

        data = json.loads(cleaned)

        return DBAnalysis(
            table_name=data["table_name"],
            query_digest=data["query_digest"],
            root_cause=data["root_cause"],
            suggested_index_name=data["suggested_index_name"],
            suggested_index_sql=data["suggested_index_sql"],
            migration_sql=data["migration_sql"],
            rollback_sql=data["rollback_sql"],
            estimated_query_time_before_ms=float(data["estimated_query_time_before_ms"]),
            estimated_query_time_after_ms=float(data["estimated_query_time_after_ms"]),
            risk_level=data["risk_level"],
            risk_note=data["risk_note"],
            confidence=data["confidence"],
        )

    except (json.JSONDecodeError, KeyError, ValueError, TypeError) as error:
        logger.error(
            "db_analyzer.parse_failed service=%s err=%s raw=%.300s",
            service, error, raw_response,
        )
        return None
