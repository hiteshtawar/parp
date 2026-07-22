"""
Integration test fixtures — shared across all integration tests.

Requirements for integration tests to run:
  1. LocalStack must be running:   docker compose up localstack -d
  2. .env.local must exist with AWS_ENDPOINT_URL=http://localhost:4566
  3. DynamoDB tables must exist (run your setup script first)

LLM behavior is controlled by .env.local:
  LLM_CALLS_ENABLED=false → mock LLM responses (free, instant) — DEFAULT
  LLM_CALLS_ENABLED=true  → real Anthropic API calls (~4-8 cents per run)

Run all integration tests:
  pytest tests/integration/ -v -m integration

Run just one:
  pytest tests/integration/test_stage_classify.py -v -m integration
"""
from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest

from parp.config import get_settings


@pytest.fixture(scope="session", autouse=True)
def verify_localstack_is_up():
    """
    Session-scoped check — runs once before any integration test.
    Fails fast with a clear message if LocalStack is not running.

    Java equivalent: @BeforeAll that checks the test DB connection
    in a @SpringBootTest with a real DataSource.
    """
    import httpx

    try:
        response = httpx.get("http://localhost:4566/_localstack/health", timeout=3.0)
        response.raise_for_status()
    except Exception:
        pytest.skip(
            "LocalStack is not running. Start it with: docker compose up localstack -d\n"
            "Then re-run: pytest tests/integration/ -m integration"
        )


@pytest.fixture
def unique_job_id() -> str:
    """
    Fresh UUID for each test — prevents DynamoDB record collisions between runs.
    Java equivalent: UUID.randomUUID() in @BeforeEach.
    """
    return str(uuid.uuid4())


@pytest.fixture
def mock_llm_unless_enabled(mocker):
    """
    Mocks LLM calls unless LLM_CALLS_ENABLED=true in .env.local.

    When false (default): instant mock responses, no Anthropic billing.
    When true: real Sonnet/Haiku calls — use when you want to see actual AI output.

    Java equivalent: @ConditionalOnProperty test configuration that swaps
    a @Bean for a mock when a property is false.
    """
    cfg = get_settings()
    if cfg.llm_calls_enabled:
        # Real calls — no patching needed
        yield None
        return

    import json

    mock_client = MagicMock()

    mock_client.invoke_haiku = AsyncMock(return_value=json.dumps({
        "single_service_scope": True,
        "explicit_ac": True,
        "estimated_lines_ok": True,
        "no_db_migration": True,
        "has_test_coverage": True,
        "eligible_ticket_type": True,
        "overall": "ELIGIBLE",
        "reason": "All criteria met (mock)",
        "raw_score": 6,
    }))

    mock_client.invoke_sonnet = AsyncMock(return_value="""\
## Files to Investigate
- `OrderService.java` — contains createOrder() with the N+1 loop
- `InventoryRepository.java` — findAllById is the batch alternative

## Root Cause Hypothesis
N+1 query: validateInventory() called per item inside a for loop.

## Proposed Fix Approach
1. Collect all productIds before the loop.
2. Call findAllById(productIds) once.
3. Map results by productId for O(1) lookup inside loop.

## Tests to Add or Update
- Verify findAllById called exactly once for 5-item order.

## Rollback Plan
Git revert on parp/ branch — isolated to OrderService.java.

## Confidence
HIGH
APM confirms 10x findById calls at 190ms each.
""")

    # Patch in every module that imported the name directly.
    # Rule: patch where the name is USED, not where it is DEFINED.
    mocker.patch("parp.integrations.bedrock.get_llm_client", return_value=mock_client)
    mocker.patch("parp.tools.plan.get_llm_client", return_value=mock_client)

    yield mock_client


@pytest.fixture
def mock_slack_for_integration(mocker):
    """Always mock Slack in integration tests — no real messages posted."""
    mock_client = MagicMock()
    mock_client.post_message = AsyncMock(return_value=None)
    mock_client.build_plan_approval_blocks = MagicMock(return_value=[])
    mocker.patch("parp.integrations.slack.get_slack_client", return_value=mock_client)
    mocker.patch("parp.tools.approval_gate.get_slack_client", return_value=mock_client)
    return mock_client
