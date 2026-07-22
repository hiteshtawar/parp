"""
Shared pytest fixtures — available to every test in the suite.

Java equivalent: a base test class annotated with @ExtendWith(MockitoExtension.class)
that provides @Mock fields inherited by all subclasses. Here fixtures are injected by
pytest into test functions automatically when the parameter name matches a fixture name.

Fixture scopes:
  function (default) — fresh instance per test, like @BeforeEach
  session             — shared across all tests, like @BeforeAll
"""
from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from parp.triage.monitoring.datadog_poller import DBHealthMetrics, MetricSeries, PolledMetrics
from parp.triage.detection.anomaly_detector import Anomaly, Severity
from parp.models.job import JobRecord, JobSource, JobStatus


# ── Reusable data builders ────────────────────────────────────────────────────

def make_metric_series(
    metric_type: str,
    baseline_value: float,
    current_value: float,
    service: str = "order-service",
    endpoint: str = "POST /v1/orders",
    unit: str = "ms",
) -> MetricSeries:
    """
    Builds a 168-point MetricSeries (7 days) with a clean baseline and
    a spike in the last 24 hours. Used by anomaly detection tests.

    Java equivalent: a test data builder / @Builder pattern for test fixtures.
    """
    baseline_window = [baseline_value] * 144  # hours 0–143: stable baseline
    current_window = [current_value] * 24     # hours 144–167: last 24h
    return MetricSeries(
        metric_type=metric_type,
        service=service,
        endpoint=endpoint,
        hourly_values=baseline_window + current_window,
        unit=unit,
    )


def make_polled_metrics(
    service: str = "order-service",
    endpoint: str = "POST /v1/orders",
    p99_baseline: float = 100.0,
    p99_current: float = 100.0,
) -> PolledMetrics:
    """Builds a PolledMetrics with controllable p99 and flat values for the other series."""
    return PolledMetrics(
        service=service,
        endpoint=endpoint,
        p99=make_metric_series("p99_latency", p99_baseline, p99_current),
        errors_5xx=make_metric_series("5xx_rate", 0.0, 0.0, unit="errors/hour"),
        errors_4xx=make_metric_series("4xx_rate", 0.0, 0.0, unit="errors/hour"),
        throughput=make_metric_series("throughput", 1000.0, 1000.0, unit="req/hour"),
    )


def make_db_health_metrics(
    service: str = "order-service",
    lock_baseline: float = 2.0,
    lock_current: float = 2.0,
    pool_baseline: float = 1.0,
    pool_current: float = 1.0,
) -> DBHealthMetrics:
    """Builds a DBHealthMetrics with controllable lock wait and pool wait values."""
    return DBHealthMetrics(
        service=service,
        db_lock_wait=make_metric_series(
            "db_lock_wait", lock_baseline, lock_current,
            endpoint="database", unit="waits/sec",
        ),
        connection_pool_wait=make_metric_series(
            "connection_pool_wait", pool_baseline, pool_current,
            endpoint="database", unit="ms",
        ),
    )


# ── Shared fixtures ───────────────────────────────────────────────────────────

@pytest.fixture
def sample_anomaly() -> Anomaly:
    """
    A pre-built HIGH-severity p99 anomaly for tests that need one as input.
    Java equivalent: a @Mock or hardcoded test object passed to the method under test.
    """
    return Anomaly(
        service="order-service",
        endpoint="POST /v1/orders",
        metric_type="p99_latency",
        current_mean=155.0,
        baseline_mean=100.0,
        delta_pct=55.0,
        severity=Severity.HIGH,
        direction="spike",
    )


@pytest.fixture
def sample_job_record() -> JobRecord:
    """
    A pre-built OBSERVABILITY job record — the standard case for pipeline tests.
    Java equivalent: a static factory method like TestDataFactory.buildJob().
    """
    return JobRecord(
        job_id="test-job-id-0001",
        jira_ticket_id="CHECKOUT-1",
        source=JobSource.OBSERVABILITY,
        status=JobStatus.QUEUED,
        fingerprint_hash="a3f9c1b2d4e5f678",
        context_summary="=== TICKET ===\nN+1 query in OrderService",
        plan="## Root Cause\nN+1 query\n## Confidence\nHIGH",
    )


@pytest.fixture
def mock_llm(mocker) -> MagicMock:
    """
    Mocks the LLMClient returned by get_llm_client() across all modules.

    Both invoke_haiku and invoke_sonnet are AsyncMock — they return instantly
    with a valid JSON string unless the test overrides the return value.

    Java equivalent:
        LLMClient mockLlm = mock(LLMClient.class);
        when(get_llm_client()).thenReturn(mockLlm);
    """
    mock_client = MagicMock()
    mock_client.invoke_haiku = AsyncMock(return_value=json.dumps({
        "summary": "mock ticket",
        "description": "mock description",
        "investigation_area": "OrderService",
        "acceptance_criteria": ["p99 < 100ms"],
        "labels": ["order-service"],
        "priority": "High",
    }))
    mock_client.invoke_sonnet = AsyncMock(return_value=(
        "## Files to Investigate\n- `OrderService.java`\n\n"
        "## Root Cause Hypothesis\nN+1 query\n\n"
        "## Proposed Fix Approach\nBatch fetch\n\n"
        "## Tests to Add or Update\nVerify one DB call\n\n"
        "## Rollback Plan\nGit revert\n\n"
        "## Confidence\nHIGH\nAPM confirms the N+1."
    ))

    # Patch the factory function — every module that calls get_llm_client()
    # gets this mock. mocker.patch is scoped to the current test automatically.
    # Java equivalent: Mockito.mockStatic(LLMClientFactory.class)
    mocker.patch("parp.integrations.bedrock.get_llm_client", return_value=mock_client)
    mocker.patch("parp.pipeline.stage0_classifier.get_llm_client", return_value=mock_client)
    mocker.patch("parp.pipeline.stage2_planner.get_llm_client", return_value=mock_client)
    mocker.patch("parp.detectors.db_analyzer.get_llm_client", return_value=mock_client)

    return mock_client


@pytest.fixture
def mock_dynamodb_jobs(mocker) -> MagicMock:
    """
    Mocks the DynamoDB jobs table. Tests control what get() returns.

    Java equivalent:
        JobsRepository mockRepo = mock(JobsRepository.class);
        when(mockRepo.findById(any())).thenReturn(Optional.of(job));
    """
    mock_table = MagicMock()
    mock_table.get = AsyncMock(return_value=None)
    mock_table.put = AsyncMock(return_value=None)
    mock_table.update_status = AsyncMock(return_value=None)

    mocker.patch("parp.pipeline.stage0_classifier.get_jobs_table", return_value=mock_table)
    mocker.patch("parp.pipeline.stage2_planner.get_jobs_table", return_value=mock_table)
    mocker.patch("parp.integrations.dynamodb.get_jobs_table", return_value=mock_table)

    return mock_table


@pytest.fixture
def mock_dynamodb_signals(mocker) -> MagicMock:
    """
    Mocks the DynamoDB signals table. Default: no existing signal (get returns None).

    Java equivalent: mock(SignalsRepository.class) returning Optional.empty().
    """
    mock_table = MagicMock()
    mock_table.get = AsyncMock(return_value=None)
    mock_table.put_if_not_exists = AsyncMock(return_value=None)

    mocker.patch("parp.workers.triage_worker.get_signals_table", return_value=mock_table)

    return mock_table


@pytest.fixture
def mock_slack(mocker) -> MagicMock:
    """
    Mocks the Slack client so no messages are posted during tests.
    Java equivalent: mock(SlackClient.class) — verify call counts after.
    """
    mock_client = MagicMock()
    mock_client.post_message = AsyncMock(return_value=None)

    mocker.patch("parp.integrations.slack.get_slack_client", return_value=mock_client)
    mocker.patch("parp.workers.triage_worker.get_slack_client", return_value=mock_client)
    mocker.patch("parp.pipeline.stage0_classifier.get_slack_client", return_value=mock_client)

    return mock_client


@pytest.fixture
def mock_jira(mocker) -> MagicMock:
    """
    Mocks the Jira client. Default: create_ticket returns 'CHECKOUT-99'.
    Java equivalent: mock(JiraClient.class) — control return values per test.
    """
    mock_client = MagicMock()
    mock_client.create_ticket = AsyncMock(return_value="CHECKOUT-99")
    mock_client.get_ticket = AsyncMock(return_value={
        "fields": {
            "summary": "N+1 query in OrderService",
            "description": {
                "content": [{"content": [{"type": "text", "text": "Fix the N+1 query"}]}]
            },
        }
    })

    mocker.patch("parp.integrations.jira.get_jira_client", return_value=mock_client)
    mocker.patch("parp.workers.triage_worker.get_jira_client", return_value=mock_client)

    return mock_client
