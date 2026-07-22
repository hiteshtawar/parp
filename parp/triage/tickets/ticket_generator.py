"""
Ticket Generator — uses Claude Haiku to turn an Anomaly into a structured Jira ticket.

Haiku is the fast/cheap model used for classification and ticket generation.
The await yields to the event loop during the Bedrock/Anthropic call (~1-2 seconds).
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass

from parp.integrations.bedrock import get_llm_client
from parp.triage.detection.anomaly_detector import Anomaly

logger = logging.getLogger(__name__)

TICKET_SYSTEM_PROMPT = """You are a senior reliability engineer creating a Jira ticket.

Given a performance anomaly, generate a structured bug ticket in JSON format.

Output ONLY valid JSON with these fields:
{
  "summary": "short title (max 80 chars)",
  "description": "2-3 sentence description of the anomaly and expected vs observed",
  "acceptance_criteria": ["AC1", "AC2", "AC3"],  // 3-5 measurable criteria
  "priority": "High|Medium|Low|Critical",
  "labels": ["checkout", "reliability", "order-service"],
  "investigation_area": "specific class/method to look at (e.g. 'OrderService.createOrder()')"
}"""


@dataclass
class GeneratedTicket:
    summary: str
    description: str
    acceptance_criteria: list[str]
    priority: str
    labels: list[str]
    investigation_area: str


class TicketGenerator:
    """
    Calls Claude Haiku to transform a detected anomaly into a structured Jira ticket.

    When APM evidence is available, exact span names (e.g. 'InventoryRepository.findById')
    are included in the prompt so Haiku names the investigation_area precisely —
    no guessing at class names. Without APM, Haiku infers the area from metric data alone.

    Haiku is used here (not Sonnet) because ticket generation is a cheap, fast operation:
    structured JSON output, low risk if slightly wrong, and runs on every anomaly.

    Java equivalent: a @Service that calls an external AI API and maps the
    response to a @Data TicketDto before passing it to the Jira @Repository.
    """

    async def generate(self, anomaly: Anomaly, apm_evidence=None) -> GeneratedTicket:
        """
        Calls Claude Haiku to generate a structured ticket.
        When APM evidence is available, exact span names are included so Haiku
        can name the precise investigation_area (e.g. 'OrderService.createOrder()').
        await yields to the event loop during the LLM call.
        """
        llm = get_llm_client()

        apm_context = ""
        if apm_evidence and apm_evidence.slow_spans:
            n1_flag = " ← N+1 DETECTED" if apm_evidence.has_n_plus_one else ""
            span_lines = "\n".join(
                f"  - {s.span_name} × {s.call_count} calls @ {s.avg_duration_ms:.0f}ms{' ← N+1' if s.is_n_plus_one else ''}"
                for s in apm_evidence.slow_spans[:5]
            )
            apm_context = (
                f"\nAPM Trace Evidence (use this to name the exact investigation_area):\n"
                f"  Total request: {apm_evidence.total_duration_ms:.0f}ms\n"
                f"  DB time: {apm_evidence.db_time_ms:.0f}ms ({apm_evidence.db_pct:.0f}% of total){n1_flag}\n"
                f"  Slow spans:\n{span_lines}\n"
            )

        prompt = (
            f"Service: {anomaly.service}\n"
            f"Endpoint: {anomaly.endpoint}\n"
            f"Metric: {anomaly.metric_type}\n"
            f"Current mean: {anomaly.current_mean:.2f}\n"
            f"Baseline mean: {anomaly.baseline_mean:.2f}\n"
            f"Change: {anomaly.delta_pct:+.1f}% ({anomaly.direction})\n"
            f"Severity: {anomaly.severity}\n"
            f"{apm_context}\n"
            f"Generate the Jira ticket JSON:"
        )

        raw = await llm.invoke_haiku(
            system=TICKET_SYSTEM_PROMPT,
            user=prompt,
            temperature=0.2,
        )

        try:
            data = json.loads(raw.strip())
        except json.JSONDecodeError:
            # Haiku sometimes wraps in markdown fences — strip them
            cleaned = raw.strip().lstrip("```json").lstrip("```").rstrip("```").strip()
            data = json.loads(cleaned)

        return GeneratedTicket(
            summary=data.get("summary", f"[PARP] {anomaly.metric_type} anomaly on {anomaly.service}"),
            description=data.get("description", ""),
            acceptance_criteria=data.get("acceptance_criteria", []),
            priority=data.get("priority", "High"),
            labels=data.get("labels", ["checkout", "reliability"]),
            investigation_area=data.get("investigation_area", ""),
        )
