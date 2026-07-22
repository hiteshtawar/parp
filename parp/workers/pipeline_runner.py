"""
PARP pipeline runner — wires pipegate.Pipeline with PARP tools.

This is the only wiring file. All stage logic lives in parp/tools/.
All pipeline shape (stages, routing, timeouts) lives in parp/pipeline.yaml.

Adding a new stage:
  1. Create parp/tools/my_stage.py — implement Tool (or TriggerTool/GateTransport).
  2. Add the stage to parp/pipeline.yaml.
  3. Register it below with .register_tool() / .register_trigger() / .register_gate_transport().
  Done.
"""
from __future__ import annotations

import logging
import os
from typing import Any

from parp.config import get_settings
from parp.integrations.sqs import send_message
from parp.tools import (
    CodeGenTool,
    ContextTool,
    LeadershipGate,
    PARPSlackGate,
    PlannerTool,
    PRCreatorTool,
    TriageTool,
)
from pipegate import Pipeline
from pipegate.contrib.aws import DynamoDBStateStore

logger = logging.getLogger(__name__)

_YAML_PATH = os.path.join(os.path.dirname(__file__), "..", "pipeline.yaml")

_cfg = get_settings()
_state_store = DynamoDBStateStore(
    table_name="pipegate_jobs",
    region=_cfg.aws_default_region,
    endpoint_url=_cfg.aws_endpoint_url,
    # PARP declares jira_ticket_id as an index key so it is promoted to a top-level
    # DynamoDB attribute on every save(). The jira_ticket_id-index GSI uses it.
    # pipegate has no knowledge of what "jira_ticket_id" means — PARP owns that.
    state_index_keys=["jira_ticket_id"],
    # Opt-in append-only event log — full history of every state change.
    # Set PIPEGATE_EVENTS_TABLE in env to enable; omit to skip (zero overhead).
    events_table_name=_cfg.pipegate_events_table or None,
)

# Gate instances are exposed as module-level vars so api/routes/slack.py
# can call on_verdict() without duplicating logic.
leadership_gate = LeadershipGate(enqueue=send_message, state_store=_state_store)
engineer_gate   = PARPSlackGate(enqueue=send_message, state_store=_state_store)


async def _handle_reindex(message: dict[str, Any]) -> None:
    """
    Re-index changed files into FAISS after a PR merges.
    Kept outside the pipeline — it's infrastructure maintenance, not a job stage.
    """
    changed_files = message.get("changed_files", [])
    service = message.get("service", "order-service")
    commit_sha = message.get("commit_sha", "")
    logger.info(
        "pipeline_runner.reindex service=%s files=%d commit=%s",
        service, len(changed_files), commit_sha,
    )
    # Phase 3: re-parse changed files via tree-sitter, upsert embeddings to FAISS


_pipeline = (
    Pipeline.from_yaml(_YAML_PATH)
    # ── Part 1: Observability Triage ─────────────────────────────────────
    .register_trigger(TriageTool())   # explicit: fan-out (one POLL_METRICS → N jobs)
    .register(leadership_gate)
    # ── Part 2: Story Execution ───────────────────────────────────────────
    # No ClassifierTool — triage is the qualifier. Every job that reaches
    # this point has cleared Datadog thresholds, dedup, and leadership approval.
    .register(ContextTool())
    .register(PlannerTool())
    .register(CodeGenTool())
    .register(PRCreatorTool())
    .register(engineer_gate)
    # ── Infrastructure ────────────────────────────────────────────────────
    .use_state_store(_state_store)
    .set_fallback_dispatch(_handle_reindex)
)


async def bootstrap() -> None:
    """
    Create DynamoDB tables if they do not already exist.

    Call this once at startup before the consumer loop begins. Idempotent —
    safe to call on every deploy. Tables already present are left unchanged.

    Java equivalent: Flyway.migrate() called in @PostConstruct or SpringApplication
    startup before the @SqsListener starts consuming messages.
    """
    await _state_store.bootstrap()
    logger.info("pipeline_runner.bootstrap_complete")


async def dispatch(message: dict[str, Any]) -> None:
    """
    Entry point called by the active consumer for every inbound message.

    The consumer is pluggable — in production it is SQSConsumer (long-poll),
    in local dev or webhook-driven setups it can be HTTPConsumer (POST /pipeline/run).
    Either way the message is the same dict and this function never changes.
    """
    await _pipeline.dispatch(message)
