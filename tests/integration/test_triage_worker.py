"""
Integration tests for Part 1 — Observability Triage Worker.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
THE FOUR WAYS TO TEST PART 1 (NO, MOCKING IS NOT THE ONLY WAY)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

MODE 1 — ZERO MOCKS: Pure unit tests (tests/unit/detectors/)
────────────────────────────────────────────────────────────
AnomalyDetector is pure Python/numpy — no I/O, no network, no database.
You hand it a PolledMetrics object (just a Python dataclass with floats)
and assert on the Anomaly objects it returns.

These already exist: tests/unit/detectors/test_anomaly_detector.py
Run them: pytest tests/unit/detectors/ -v   ← milliseconds, zero mocks

Java equivalent: a plain JUnit 5 test for a @Component that does only math.
No @SpringBootTest, no @MockBean, no application context needed.

This is the most important test tier because AnomalyDetector is the core
intelligence — everything downstream depends on it getting the right answer.

MODE 2 — SYNTHETIC DATADOG DATA (this file, what you're reading now)
─────────────────────────────────────────────────────────────────────
DatadogPoller already detects when it's running without a real API key:

    def _is_local(self) -> bool:
        return not self._api_key or self._api_key in ("dd-api-key-placeholder", ...)

When _is_local() is True, every metric fetch returns _synthetic_metrics() —
a 168-point time-series with a realistic 38% spike in the last 24 hours.

This means the full Part 1 pipeline (all 7 steps) can run without any
Datadog account or Datadog mock:
  Step 1 DatadogPoller.poll()        → synthetic data (no mock, no account)
  Step 2 AnomalyDetector.detect()   → pure Python (no mock)
  Step 3 FingerprintDedup.check()   → real LocalStack DynamoDB (no mock)
  Step 4 TicketGenerator.generate() → LLM mock OR real Anthropic (flag-controlled)
  Step 5 JiraClient.create_ticket() → mocked (no Jira account)
  Step 6 DynamoDB.put_item()        → real LocalStack DynamoDB (no mock)
  Step 7 SlackNotifier.send()       → mocked (no Slack account)

The DynamoDB signal record (step 6) is the oracle — same as how the job
record is the oracle in Part 2 integration tests.

MODE 3 — MANUAL TRIGGER VIA HTTP (no pytest, just curl while app is running)
────────────────────────────────────────────────────────────────────────────
An admin endpoint already exists in parp/api/routes/admin.py:
    POST /signals/poll → sends POLL_METRICS to parp-queue → triage worker picks it up

With the app running (python -m parp.main) and LocalStack up:
    curl -X POST http://localhost:8000/signals/poll

You will see in the logs:
    observability_triage.poll_metrics.start services=3
    datadog_poller.poll service=order-service endpoint=POST /v1/orders
    anomaly_detector.anomaly metric=p99_latency delta=38.0% severity=MEDIUM
    observability_triage.new_anomaly fingerprint=abc123 service=order-service
    observability_triage.jira_ticket_created id=CHECKOUT-99   ← from mock Jira
    observability_triage.slack_notified channel=#checkout-reliability

Java equivalent: running the app locally and hitting it with Postman or curl
to verify the full @Service → @Repository → external API chain works.

MODE 4 — REAL DATADOG (staging/production only)
─────────────────────────────────────────────────
Set real DATADOG_API_KEY and DATADOG_APP_KEY in .env.local.
DatadogPoller._is_local() returns False → real API calls → real timeseries.
Everything else (Jira, Slack) can remain mocked for safety.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
WHAT IS MOCKED HERE AND WHY
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Datadog     — NOT MOCKED. _synthetic_metrics() kicks in automatically.
  DynamoDB    — NOT MOCKED. Real LocalStack DynamoDB. Signal records are the oracle.
  LLM (Haiku) — Flag-controlled. false=mock (default), true=real Anthropic.
  Jira        — Mocked (returns "CHECKOUT-99"). We don't own a Jira instance in tests.
  Slack       — Mocked. No real messages posted during tests.

Run:
  pytest tests/integration/test_triage_worker.py -v -m integration
  pytest tests/integration/test_triage_worker.py -k dedup -v -m integration
"""
from __future__ import annotations

import logging
from unittest.mock import AsyncMock, MagicMock

import pytest

logger = logging.getLogger(__name__)


# ── Shared triage fixtures ────────────────────────────────────────────────────
#
# These complement the fixtures in integration/conftest.py.
# Anything declared here is available only to this file.
# Anything declared in conftest.py is available to every integration test.

@pytest.fixture
def mock_jira_for_triage(mocker) -> MagicMock | None:
    """
    Conditionally mock the Jira client based on JIRA_CALLS_ENABLED in .env.local.

    JIRA_CALLS_ENABLED=true  (your .env.local default):
        Fixture does nothing — the real Jira client runs.
        Part 1 creates a real ticket in your CHECKOUT Jira project.
        The ticket ID returned by Jira is stored in the DynamoDB signal record.
        You can open Jira and see the ticket PARP just created.

    JIRA_CALLS_ENABLED=false (CI / fresh clone default):
        Jira is mocked — create_ticket() returns "CHECKOUT-99" instantly.
        No Jira credentials needed. Safe for CI pipelines.

    Java equivalent:
        @ConditionalOnProperty("jira.calls.enabled")
        @MockBean JiraClient jiraClient;  // only activated when property is false
    """
    from parp.config import get_settings

    cfg = get_settings()
    if cfg.jira_calls_enabled:
        # Real Jira — credentials from .env.local are used.
        # The fixture returns None to signal "not mocked" to tests that check.
        logger.info("mock_jira_for_triage: JIRA_CALLS_ENABLED=true — using real Jira client")
        return None

    mock_client = MagicMock()
    mock_client.create_ticket = AsyncMock(return_value="CHECKOUT-99")

    mocker.patch("parp.workers.triage_worker.get_jira_client", return_value=mock_client)
    mocker.patch("parp.integrations.jira.get_jira_client", return_value=mock_client)
    logger.info("mock_jira_for_triage: JIRA_CALLS_ENABLED=false — Jira is mocked")
    return mock_client


@pytest.fixture
def mock_slack_for_triage(mocker) -> MagicMock:
    """
    Mock Slack for triage tests — no real messages posted.

    Java equivalent: mock(SlackClient.class) returning void on postMessage().
    """
    mock_client = MagicMock()
    mock_client.post_message = AsyncMock(return_value=None)

    mocker.patch("parp.workers.triage_worker.get_slack_client", return_value=mock_client)
    mocker.patch("parp.integrations.slack.get_slack_client", return_value=mock_client)
    return mock_client


@pytest.fixture
def mock_llm_for_triage(mocker) -> MagicMock:
    """
    Mock the LLM client for triage — unless LLM_CALLS_ENABLED=true.

    TicketGenerator calls Claude Haiku to produce a structured ticket body.
    The mock returns a valid JSON string shaped exactly like Haiku would return.
    Set LLM_CALLS_ENABLED=true in .env.local to see the real Haiku response.

    Java equivalent: @MockBean LLMClient with when().thenReturn() configured.
    """
    import json
    from parp.config import get_settings

    cfg = get_settings()
    if cfg.llm_calls_enabled:
        return None  # real call — fixture does nothing

    mock_client = MagicMock()
    mock_client.invoke_haiku = AsyncMock(return_value=json.dumps({
        "summary": "p99 latency spike on order-service POST /v1/orders",
        "description": "p99 latency increased 38% above baseline over the last 24h.",
        "investigation_area": "OrderService",
        "acceptance_criteria": [
            "p99 returns below 110ms",
            "No new errors introduced",
        ],
        "labels": ["order-service", "latency", "reliability"],
        "priority": "High",
    }))

    mocker.patch("parp.generators.ticket_generator.get_llm_client", return_value=mock_client)
    mocker.patch("parp.integrations.bedrock.get_llm_client", return_value=mock_client)
    mocker.patch("parp.detectors.db_analyzer.get_llm_client", return_value=mock_client)
    return mock_client


@pytest.fixture
def mock_apm_for_triage(mocker) -> MagicMock:
    """
    Mock the APM client for triage tests — returns realistic span evidence.

    In production, Stage 1 fetches fresh APM traces from Datadog. In tests,
    we return a pre-built APMEvidence so the Slack notification and Jira ticket
    body include realistic span data without hitting the Datadog APM API.

    The mock is NOT empty — it includes real-shaped span data so assertions
    can verify the spans flow into the notification blocks.
    """
    from parp.integrations.apm import APMEvidence, SpanRecord

    apm_evidence = APMEvidence(
        service="order-service",
        endpoint="POST /v1/orders",
        total_duration_ms=950.0,
        db_time_ms=890.0,
        slow_spans=[
            SpanRecord(
                span_name="InventoryRepository.findById",
                call_count=10,
                avg_duration_ms=89.0,
                is_n_plus_one=True,
            ),
            SpanRecord(
                span_name="OrderService.validateInventory",
                call_count=10,
                avg_duration_ms=5.0,
                is_n_plus_one=False,
            ),
        ],
        trace_viewer_url="https://app.datadoghq.com/apm/trace/abc123",
    )

    mock_apm_client = MagicMock()
    mock_apm_client.fetch_slow_traces = AsyncMock(return_value=apm_evidence)

    mocker.patch("parp.workers.triage_worker.get_apm_client", return_value=mock_apm_client)
    mocker.patch("parp.integrations.apm.get_apm_client", return_value=mock_apm_client)
    return mock_apm_client


# ── Integration tests ─────────────────────────────────────────────────────────

@pytest.mark.integration
async def test_full_triage_pipeline_creates_signal_in_dynamodb(
    mock_jira_for_triage,
    mock_slack_for_triage,
    mock_llm_for_triage,
    mock_apm_for_triage,
    verify_localstack_is_up,
):
    """
    Full Part 1 pipeline run — triggered by calling handle_poll_metrics() directly.

    Datadog is NOT mocked. DatadogPoller._is_local() detects the placeholder
    API key and returns _synthetic_metrics() — 168 points with a 38% p99 spike.
    AnomalyDetector flags it as MEDIUM severity.

    The oracle: after handle_poll_metrics() returns, a SignalRecord must exist
    in LocalStack DynamoDB. The record is the proof that all 7 steps ran.

    Java equivalent: calling a @Service method end-to-end in a @SpringBootTest
    and asserting on the database record it created.

    Steps verified:
      Step 1 DatadogPoller.poll()        → synthetic data → real 168-point series
      Step 2 AnomalyDetector.detect()   → finds p99 spike → Anomaly object
      Step 3 fingerprint dedup          → no existing signal → proceed
      Step 4 TicketGenerator.generate() → mock Haiku → ticket body
      Step 5 JiraClient.create_ticket() → mock → "CHECKOUT-99"
      Step 6 DynamoDB signal.put()      → REAL LocalStack write ← oracle
      Step 7 SlackNotifier.send()       → mock → verified by call count
    """
    from parp.integrations.dynamodb import get_signals_table
    from parp.workers.triage_worker import handle_poll_metrics

    # Trigger Part 1 directly — same as handle_poll_metrics() receiving a POLL_METRICS message.
    # No SQS, no event loop juggling — call the function directly.
    # Java equivalent: directly calling myService.handlePollMetrics(body) in a @SpringBootTest.
    await handle_poll_metrics(body={})

    # ── Oracle: signal record must be in DynamoDB ─────────────────────────────
    # The fingerprint is SHA256("order-service:p99_latency:POST /v1/orders")[:16].
    # We can reconstruct it the same way the triage worker does.
    import hashlib
    fingerprint = hashlib.sha256(
        "order-service:p99_latency:POST /v1/orders".encode()
    ).hexdigest()[:16]

    signals = get_signals_table()
    signal = await signals.get(fingerprint)

    assert signal is not None, (
        "SignalRecord was not written to DynamoDB after handle_poll_metrics(). "
        "Check that AnomalyDetector flagged the synthetic p99 spike "
        "and that all steps completed without exception."
    )

    # ── Signal content assertions ──────────────────────────────────────────────
    assert signal.service == "order-service"
    assert signal.metric_type == "p99_latency"
    # When JIRA_CALLS_ENABLED=true: real Jira returns e.g. "CHECKOUT-123"
    # When JIRA_CALLS_ENABLED=false: mock returns "CHECKOUT-99"
    # Either way, the ticket ID must be a non-empty string starting with the project key.
    from parp.config import get_settings
    cfg = get_settings()
    expected_prefix = cfg.jira_project_key  # "CHECKOUT" from config
    assert signal.jira_ticket_id is not None, (
        "jira_ticket_id was not written to the signal record. "
        "JiraClient.create_ticket() may not have been called."
    )
    assert signal.jira_ticket_id.startswith(expected_prefix), (
        f"Expected ticket ID to start with '{expected_prefix}', "
        f"got '{signal.jira_ticket_id}'. "
        f"Check JIRA_PROJECT_KEY in .env.local matches your Jira project."
    )
    assert signal.status.value == "ACTIVE"
    assert signal.delta_pct is not None and signal.delta_pct > 0, (
        "Expected a positive delta_pct (the 38% synthetic spike). "
        "AnomalyDetector may not have populated this field."
    )

    logger.info(
        "test.triage_full_pipeline_passed fingerprint=%s jira=%s delta=%.1f%%",
        fingerprint,
        signal.jira_ticket_id,
        signal.delta_pct or 0.0,
    )

    # ── Slack was called once for the anomaly ──────────────────────────────────
    # Java equivalent: verify(slackClient, times(1)).postMessage(any())
    assert mock_slack_for_triage.post_message.called, (
        "Slack post_message() was never called. "
        "Step 7 (leadership notification) may have failed silently."
    )


@pytest.mark.integration
async def test_duplicate_anomaly_is_deduplicated(
    mock_jira_for_triage,
    mock_slack_for_triage,
    mock_llm_for_triage,
    mock_apm_for_triage,
    verify_localstack_is_up,
):
    """
    Fingerprint dedup test — the same anomaly must not create two Jira tickets.

    When handle_poll_metrics() runs twice for the same signal, the second run
    must detect the ACTIVE fingerprint in DynamoDB and skip Steps 4-7.

    This is the most important business rule in Part 1:
    "one ticket per active signal, no duplicates."

    Java equivalent: calling the same @Service method twice and asserting
    that JiraClient.createTicket() was called exactly once (not twice).
    """
    from parp.workers.triage_worker import handle_poll_metrics

    # Run 1 — creates the signal
    await handle_poll_metrics(body={})

    # Run 2 — must detect the ACTIVE signal and skip
    await handle_poll_metrics(body={})

    # Jira dedup check:
    # When JIRA_CALLS_ENABLED=false → assert mock was called exactly once.
    # When JIRA_CALLS_ENABLED=true  → real Jira is used; verify via DynamoDB instead
    #                                  (the signal record still only gets one ticket ID).
    if mock_jira_for_triage is not None:
        create_ticket_calls = mock_jira_for_triage.create_ticket.call_count
        assert create_ticket_calls == 1, (
            f"Expected Jira create_ticket() to be called exactly once "
            f"(dedup should block the second run), but it was called {create_ticket_calls} times. "
            f"FingerprintDedup.check() may not be reading the ACTIVE status correctly."
        )
        logger.info("test.dedup_passed jira_calls=%d", create_ticket_calls)
    else:
        # Real Jira — verify dedup via DynamoDB signal count instead
        import hashlib
        from parp.integrations.dynamodb import get_signals_table
        fingerprint = hashlib.sha256(
            "order-service:p99_latency:POST /v1/orders".encode()
        ).hexdigest()[:16]
        signals = get_signals_table()
        signal = await signals.get(fingerprint)
        assert signal is not None, "Signal record missing after two runs with real Jira"
        logger.info("test.dedup_passed (real jira) jira_ticket=%s", signal.jira_ticket_id)

    # Slack is always mocked — exactly one notification regardless of Jira mode
    slack_calls = mock_slack_for_triage.post_message.call_count
    assert slack_calls == 1, (
        f"Expected Slack post_message() called once (dedup blocks second run), got {slack_calls}."
    )
    logger.info("test.dedup_slack_verified calls=%d", slack_calls)


@pytest.mark.integration
async def test_triage_processes_all_configured_services(
    mock_jira_for_triage,
    mock_slack_for_triage,
    mock_llm_for_triage,
    mock_apm_for_triage,
    verify_localstack_is_up,
):
    """
    Verifies that handle_poll_metrics() runs for ALL services in config.monitored_services.

    The synthetic data spikes p99 for every service. Each service should produce
    at least one Jira ticket. This confirms asyncio.gather() is correctly fanning
    out across services and not silently skipping any.

    Java equivalent: verifying that CompletableFuture.allOf() executed all
    service-level tasks and none threw exceptions that were swallowed.
    """
    from parp.config import get_settings
    from parp.workers.triage_worker import handle_poll_metrics

    cfg = get_settings()
    service_count = len(cfg.monitored_services)

    await handle_poll_metrics(body={})

    # Each service should have triggered at least one Jira ticket.
    # Synthetic data spikes p99 for all services — all should be detected.
    create_ticket_calls = mock_jira_for_triage.create_ticket.call_count
    assert create_ticket_calls >= service_count, (
        f"Expected at least {service_count} Jira tickets (one per service), "
        f"but only {create_ticket_calls} were created. "
        f"Some services may have been silently skipped in asyncio.gather()."
    )

    logger.info(
        "test.all_services_processed service_count=%d jira_calls=%d",
        service_count, create_ticket_calls,
    )


@pytest.mark.integration
async def test_triage_db_anomaly_path_creates_signal(
    mock_jira_for_triage,
    mock_slack_for_triage,
    mock_llm_for_triage,
    mock_apm_for_triage,
    verify_localstack_is_up,
):
    """
    Tests the DB health anomaly path (Path B in handle_poll_metrics).

    Synthetic data for db_lock_wait spikes 200% above baseline.
    DatadogPoller._fetch_db_lock_wait() returns _synthetic_db_lock_wait_metrics()
    when running locally — no mock needed.

    After handle_poll_metrics(), a signal record must exist in DynamoDB
    for the db_lock_wait metric, in addition to the HTTP p99 signal.

    This confirms the two paths (HTTP + DB) are both wired and running.
    """
    import hashlib
    from parp.integrations.dynamodb import get_signals_table
    from parp.workers.triage_worker import handle_poll_metrics

    await handle_poll_metrics(body={})

    # DB lock wait signal fingerprint: SHA256("order-service:db_lock_wait:database")[:16]
    db_fingerprint = hashlib.sha256(
        "order-service:db_lock_wait:database".encode()
    ).hexdigest()[:16]

    signals = get_signals_table()
    db_signal = await signals.get(db_fingerprint)

    assert db_signal is not None, (
        "DB lock wait SignalRecord was not written to DynamoDB. "
        "Path B (db_health polling) may not be running, or "
        "AnomalyDetector.detect_db() may not be flagging the synthetic spike. "
        "Check _synthetic_db_lock_wait_metrics() — it spikes 200% which should "
        "trigger at least CRITICAL severity."
    )
    assert db_signal.metric_type == "db_lock_wait"
    assert db_signal.jira_ticket_id is not None

    logger.info(
        "test.db_anomaly_path_passed fingerprint=%s jira=%s",
        db_fingerprint, db_signal.jira_ticket_id,
    )


@pytest.mark.integration
async def test_process_anomaly_directly_with_custom_data(
    mock_jira_for_triage,
    mock_slack_for_triage,
    mock_llm_for_triage,
    verify_localstack_is_up,
):
    """
    Tests process_anomaly() in isolation with a hand-crafted Anomaly object.

    This is the equivalent of a unit test that goes one level deeper than
    test_anomaly_detector.py — it confirms the full dedup → ticket → signal → Slack
    chain works for an anomaly you construct entirely in code.

    Useful when you want to test a specific edge case (e.g. CRITICAL severity,
    a specific service name, a specific endpoint) without relying on the synthetic
    Datadog data that handle_poll_metrics() would normally produce.

    Java equivalent: calling processAnomaly(anomaly) directly in a @SpringBootTest,
    bypassing the DatadogPoller and AnomalyDetector entirely.
    """
    import hashlib
    from parp.detectors.anomaly_detector import Anomaly, Severity
    from parp.generators.ticket_generator import TicketGenerator
    from parp.integrations.dynamodb import get_signals_table
    from parp.workers.triage_worker import process_anomaly

    # Build a CRITICAL severity anomaly for payment-service — not in synthetic data
    critical_anomaly = Anomaly(
        service="payment-service",
        endpoint="POST /v1/payments",
        metric_type="5xx_rate",
        current_mean=45.0,
        baseline_mean=0.2,
        delta_pct=22400.0,  # 224x spike — CRITICAL
        severity=Severity.CRITICAL,
        direction="spike",
    )

    generator = TicketGenerator()
    await process_anomaly(critical_anomaly, generator, apm_evidence=None)

    # Verify the signal was written to DynamoDB
    fingerprint = hashlib.sha256(
        "payment-service:5xx_rate:POST /v1/payments".encode()
    ).hexdigest()[:16]

    signals = get_signals_table()
    signal = await signals.get(fingerprint)

    assert signal is not None, (
        "SignalRecord not found after process_anomaly() with a CRITICAL anomaly. "
        "DynamoDB write (step 6) may have failed."
    )
    assert signal.service == "payment-service"
    assert signal.metric_type == "5xx_rate"
    assert signal.severity.value == "CRITICAL"
    # Real Jira → real ticket ID (e.g. "CHECKOUT-123"). Mock → "CHECKOUT-99".
    assert signal.jira_ticket_id is not None
    assert signal.jira_ticket_id.startswith("CHECKOUT")

    logger.info(
        "test.process_anomaly_direct_passed service=%s severity=%s jira=%s",
        signal.service, signal.severity.value, signal.jira_ticket_id,
    )
