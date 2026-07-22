"""
ContextTool — assembles codebase context for a PARP job.

Implements pipegate.Tool. Three context layers:
  Layer 1: static docs (ARCHITECTURE.md, openapi spec) — instant, local disk
  Layer 2: AST retrieval via tree-sitter (4-attempt strategy, APM as Attempt 0)
  Layer 3: semantic RAG via FAISS/Pinecone (embedding-based similarity search)

Also merges historical APM evidence (stored at Part 1 detection time, ~9am)
with fresh APM traces fetched now, giving a stronger statistical signal.

State reads (from job.metadata, seeded at job creation by the dispatcher):
  job.metadata["jira_ticket_id"] — ticket to fetch context for
  job.metadata["apm_evidence"]   — historical APM from triage

Returns the assembled context and merged APM evidence in the return dict.
pipegate saves them into job.state["context"] for downstream stages
(plan, approval_gate, codegen, create_pr) to read.
"""
from __future__ import annotations

import asyncio
import logging
import subprocess
from typing import Any

from parp.integrations.apm import APMEvidence, get_apm_client, merge_apm_evidence
from parp.integrations.ssm import ServiceConfig, get_service_config, load_service_registry
from parp.codebase.ast_retriever import retrieve_ast_context
from parp.codebase.rag_retriever import retrieve_rag_context
from parp.codebase.static_loader import load_static_context
from pipegate.core.job import PipelineJob

logger = logging.getLogger(__name__)


class ContextTool:
    """
    pipegate.Tool — Stage 1 context builder.

    Reads jira_ticket_id and historical apm_evidence from job.metadata.
    Writes context_summary and merged apm_evidence to the return dict —
    pipegate saves them into job.state["context"] without any direct
    DynamoDB call.

    Returns None if context assembly fails so the dispatcher marks the job
    failed and stops the pipeline.

    Java equivalent: a @Service that aggregates data from multiple sources
    (AST, RAG, APM, Jira) and returns a context DTO.
    """
    name = "context"

    async def run(self, job: PipelineJob) -> dict[str, Any] | None:
        logger.info("context.starting job_id=%s", job.job_id)

        jira_ticket_id: str = job.metadata.get("jira_ticket_id", "")
        if not jira_ticket_id:
            logger.error("context.missing_jira_ticket_id job_id=%s", job.job_id)
            return None

        # Historical APM evidence is seeded into job.metadata by the triage trigger.
        historical_apm_raw: dict = job.metadata.get("apm_evidence") or {}

        result = await _build_context(job.job_id, jira_ticket_id, historical_apm_raw)
        if result is None:
            logger.error("context.failed job_id=%s", job.job_id)
            return None

        logger.info("context.complete job_id=%s", job.job_id)
        return result


# ── Implementation ─────────────────────────────────────────────────────────────

async def _build_context(
    job_id: str,
    jira_ticket_id: str,
    historical_apm_raw: dict,
) -> dict[str, Any] | None:
    try:
        await load_service_registry()
        service_name = _extract_service_name_from_apm(historical_apm_raw)
        service_config = get_service_config(service_name)
        logger.info(
            "context.building job_id=%s jira=%s service=%s",
            job_id, jira_ticket_id, service_config.name,
        )

        ticket_content = await _fetch_ticket_content(jira_ticket_id)
        investigation_area = _extract_investigation_area(ticket_content)
        endpoint = _extract_endpoint_hint(ticket_content + " " + investigation_area)

        # await: DynamoDB and Datadog are network calls — run them in parallel
        #        since each result is independent of the other.
        #        Java equivalent: CompletableFuture.allOf()
        fresh_apm, git_summary = await asyncio.gather(
            _fetch_fresh_apm(service_config, endpoint),
            _git_pull(service_config.local_path),
        )
        logger.info(
            "context.parallel_done fresh_spans=%d git=%s",
            len(fresh_apm.slow_spans), git_summary[:40] if git_summary else "skipped",
        )

        historical_apm = _deserialize_historical_apm(historical_apm_raw, service_config, endpoint)
        merged_apm = merge_apm_evidence(historical_apm, fresh_apm)
        logger.info(
            "context.apm_merged historical=%d fresh=%d merged=%d n1=%s",
            len(historical_apm.slow_spans) if historical_apm else 0,
            len(fresh_apm.slow_spans), len(merged_apm.slow_spans), merged_apm.has_n_plus_one,
        )

        layer1_static_context = load_static_context(service_name)
        logger.info("context.l1_loaded chars=%d", len(layer1_static_context))

        layer2_ast_context = await retrieve_ast_context(
            investigation_area=investigation_area,
            apm_evidence=merged_apm,
            service_name=service_name,
            ticket_text=ticket_content,
            repo_path=service_config.local_path,
        )
        logger.info("context.l2_loaded chars=%d", len(layer2_ast_context))

        rag_query = _build_rag_query(ticket_content, investigation_area, merged_apm)
        layer3_rag_context = await retrieve_rag_context(query=rag_query, service_name=service_name)
        logger.info("context.l3_loaded chars=%d", len(layer3_rag_context))

        context_summary = _assemble_context(
            ticket_content, layer1_static_context,
            layer2_ast_context, layer3_rag_context, merged_apm,
        )
        logger.info("context.assembled total_chars=%d", len(context_summary))

        return {
            "context_summary": context_summary[:50_000],
            "apm_evidence": _serialize_apm(merged_apm),
        }

    except Exception:
        logger.exception("context.failed job_id=%s", job_id)
        return None


# ── APM helpers ────────────────────────────────────────────────────────────────

async def _fetch_fresh_apm(service_config: ServiceConfig, endpoint: str) -> APMEvidence:
    try:
        return await get_apm_client().fetch_slow_traces(
            service=service_config.datadog_service_name,
            endpoint=endpoint,
            lookback_hours=24,
        )
    except Exception:
        logger.exception("context.fresh_apm_failed service=%s", service_config.name)
        return APMEvidence(service=service_config.name, endpoint=endpoint)


def _deserialize_historical_apm(
    stored: dict | None,
    service_config: ServiceConfig,
    endpoint: str,
) -> APMEvidence | None:
    if not stored:
        return None
    try:
        from parp.integrations.apm import SlowSpan
        slow_spans = [
            SlowSpan(
                span_name=s["span_name"],
                resource=s.get("resource", s["span_name"]),
                avg_duration_ms=float(s.get("avg_duration_ms", 0)),
                call_count=int(s.get("call_count", 1)),
                trace_id="",
                is_n_plus_one=s.get("is_n_plus_one", False),
                example_sql=s.get("example_sql", ""),
            )
            for s in stored.get("slow_spans", [])
        ]
        return APMEvidence(
            service=stored.get("service", service_config.name),
            endpoint=stored.get("endpoint", endpoint),
            slow_spans=slow_spans,
            total_duration_ms=float(stored.get("total_duration_ms", 0)),
            db_time_ms=float(stored.get("db_time_ms", 0)),
            trace_viewer_url=stored.get("trace_viewer_url", ""),
            representative_trace_id=stored.get("representative_trace_id", ""),
            method_names=stored.get("method_names", []),
            class_names=stored.get("class_names", []),
            polled_at=stored.get("polled_at", ""),
        )
    except Exception:
        logger.warning("context.historical_apm_deserialize_failed")
        return None


# ── git helper ─────────────────────────────────────────────────────────────────

async def _git_pull(repo_path: str) -> str:
    import os
    if not os.path.exists(repo_path):
        return ""
    try:
        result = await asyncio.to_thread(
            subprocess.run,
            ["git", "-C", repo_path, "pull", "--ff-only", "--quiet"],
            capture_output=True, text=True, timeout=30,
        )
        # asyncio.to_thread: subprocess.run is a blocking call — offload to
        # a thread pool so the event loop stays free during git network I/O.
        # Java equivalent: CompletableFuture.supplyAsync()
        return result.stdout.strip() or "already up-to-date"
    except Exception as error:
        logger.warning("context.git_pull_failed path=%s err=%s", repo_path, error)
        return ""


# ── Context assembly ───────────────────────────────────────────────────────────

def _assemble_context(
    ticket: str,
    layer1_static_context: str,
    layer2_ast_context: str,
    layer3_rag_context: str,
    apm: APMEvidence | None,
) -> str:
    sections = [
        "=== TICKET ===", ticket,
        "=== LAYER 1: STATIC ARCHITECTURE CONTEXT ===", layer1_static_context,
    ]
    if apm and apm.slow_spans:
        sections.extend([
            "=== APM TRACE EVIDENCE (merged: historical + fresh 24h) ===",
            apm.to_context_text(),
        ])
    sections.extend([
        "=== LAYER 2: CODE STRUCTURE (AST via tree-sitter + git log) ===",
        layer2_ast_context,
        "=== LAYER 3: SIMILAR PAST PRs AND RUNBOOKS (RAG) ===",
        layer3_rag_context,
    ])
    return "\n\n".join(sections)


def _build_rag_query(ticket: str, investigation_area: str, apm: APMEvidence | None) -> str:
    base = f"{ticket[:300]} {investigation_area}"
    if apm and apm.slow_spans:
        span_names = " ".join(s.span_name for s in apm.slow_spans[:3])
        n1_flag = " N+1 query" if apm.has_n_plus_one else ""
        return f"{base} {span_names}{n1_flag}"
    return base


def _serialize_apm(evidence: APMEvidence | None) -> dict:
    if not evidence:
        return {}
    return {
        "service": evidence.service,
        "endpoint": evidence.endpoint,
        "total_duration_ms": evidence.total_duration_ms,
        "db_time_ms": evidence.db_time_ms,
        "trace_viewer_url": evidence.trace_viewer_url,
        "representative_trace_id": evidence.representative_trace_id,
        "method_names": evidence.method_names,
        "class_names": evidence.class_names,
        "has_n_plus_one": evidence.has_n_plus_one,
        "slow_spans": [
            {
                "span_name": s.span_name,
                "resource": s.resource,
                "avg_duration_ms": s.avg_duration_ms,
                "call_count": s.call_count,
                "is_n_plus_one": s.is_n_plus_one,
                "example_sql": s.example_sql,
            }
            for s in evidence.slow_spans[:10]
        ],
        "polled_at": evidence.polled_at,
    }


# ── Jira helpers ───────────────────────────────────────────────────────────────

async def _fetch_ticket_content(jira_ticket_id: str) -> str:
    try:
        from parp.integrations.jira import get_jira_client
        ticket = await get_jira_client().get_ticket(jira_ticket_id)
        fields = ticket.get("fields", {})
        title = fields.get("summary", "")
        description = fields.get("description", {})
        desc_text = _flatten_adf(description) if isinstance(description, dict) else str(description or "")
        return f"Jira Ticket: {jira_ticket_id}\nTitle: {title}\n\nDescription:\n{desc_text}"
    except Exception:
        logger.warning("context.jira_fetch_failed ticket=%s", jira_ticket_id)
        return f"Jira Ticket: {jira_ticket_id}\n(Ticket content unavailable)"


def _flatten_adf(adf: dict) -> str:
    texts = []
    for block in adf.get("content", []):
        for inline in block.get("content", []):
            if inline.get("type") == "text":
                texts.append(inline.get("text", ""))
    return " ".join(texts)


def _extract_investigation_area(ticket_content: str) -> str:
    lines = ticket_content.lower().splitlines()
    for i, line in enumerate(lines):
        if any(kw in line for kw in ("investigation", "area", "root cause", "affects", "slow")):
            return " ".join(ticket_content.splitlines()[i:i + 5])
    return ticket_content[:500]


def _extract_endpoint_hint(text: str) -> str:
    import re
    match = re.search(r'((?:POST|GET|PUT|DELETE|PATCH)\s+/[/\w{}]+)', text, re.IGNORECASE)
    if match:
        return match.group(1)
    match = re.search(r'(/v\d+/[/\w{}]+)', text)
    return match.group(1) if match else ""


def _extract_service_name_from_apm(apm_evidence: dict) -> str:
    """
    Derive the service name from the historical APM evidence in job.metadata.
    Falls back to "order-service" when no APM data is available.
    """
    if apm_evidence and apm_evidence.get("service"):
        return apm_evidence["service"]
    return "order-service"
