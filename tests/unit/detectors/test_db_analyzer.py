"""
Unit tests for DBAnalyzer.

All LLM calls are mocked — these tests verify the analysis orchestration logic:
  - Calls Haiku with the right inputs
  - Returns DBAnalysis when confidence is HIGH or MEDIUM
  - Returns None when confidence is LOW (not actionable)
  - Returns None on malformed JSON from LLM
  - Returns None on LLM network failure

Java equivalent: @Test methods for a @Service class where the external AI API
is replaced by a @MockBean — same pattern as mocking a payment gateway.

Run: pytest tests/unit/detectors/test_db_analyzer.py -v
"""
import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from parp.collectors.dbm_poller import _synthetic_dbm_evidence
from parp.detectors.db_analyzer import DBAnalysis, DBAnalyzer, _parse_response
from tests.conftest import make_db_health_metrics


def _make_valid_llm_response(confidence: str = "HIGH") -> str:
    """Builds a valid JSON string as Haiku would return for index analysis."""
    return json.dumps({
        "table_name": "orders",
        "query_digest": "SELECT * FROM orders WHERE shop_id = ? AND created_at > ?",
        "root_cause": "Full table scan — no index on (shop_id, created_at)",
        "suggested_index_name": "idx_orders_shop_created",
        "suggested_index_sql": "CREATE INDEX idx_orders_shop_created ON orders(shop_id, created_at);",
        "migration_sql": "pt-online-schema-change --alter \"ADD INDEX idx_orders_shop_created (shop_id, created_at)\" D=checkout,t=orders --execute",
        "rollback_sql": "DROP INDEX idx_orders_shop_created ON orders;",
        "estimated_query_time_before_ms": 847,
        "estimated_query_time_after_ms": 3,
        "risk_level": "LOW",
        "risk_note": "Additive change only. Use pt-osc on 2M row table.",
        "confidence": confidence,
    })


# ── DBAnalyzer.analyze() ──────────────────────────────────────────────────────

class TestDBAnalyzerAnalyze:

    async def test_returns_analysis_for_high_confidence(self, mocker):
        """
        Happy path — Haiku returns HIGH confidence, analysis is returned.

        Java equivalent:
            when(mockLlm.invokeHaiku(any(), any())).thenReturn(highConfidenceJson);
            DBAnalysis result = analyzer.analyze(anomalies, evidence);
            assertNotNull(result);
            assertEquals("HIGH", result.getConfidence());
        """
        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock(return_value=_make_valid_llm_response("HIGH"))
        mocker.patch("parp.detectors.db_analyzer.get_llm_client", return_value=mock_llm)

        analyzer = DBAnalyzer()
        evidence = _synthetic_dbm_evidence("order-service")
        anomalies = make_db_health_metrics(lock_baseline=2.0, lock_current=6.0)

        from parp.detectors.anomaly_detector import AnomalyDetector
        db_anomalies = AnomalyDetector().detect_db(anomalies)
        result = await analyzer.analyze(db_anomalies, evidence)

        assert result is not None
        assert result.confidence == "HIGH"
        assert result.table_name == "orders"
        assert result.suggested_index_name == "idx_orders_shop_created"

    async def test_returns_analysis_for_medium_confidence(self, mocker):
        """MEDIUM confidence is still actionable — should be returned."""
        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock(return_value=_make_valid_llm_response("MEDIUM"))
        mocker.patch("parp.detectors.db_analyzer.get_llm_client", return_value=mock_llm)

        analyzer = DBAnalyzer()
        evidence = _synthetic_dbm_evidence("order-service")

        result = await analyzer.analyze([], evidence)

        assert result is not None
        assert result.confidence == "MEDIUM"

    async def test_returns_none_for_low_confidence(self, mocker):
        """
        LOW confidence = not enough evidence for a specific recommendation.
        The analyzer should return None rather than surface a weak suggestion.

        Java equivalent:
            when(mockLlm.invokeHaiku(any(), any())).thenReturn(lowConfidenceJson);
            assertNull(analyzer.analyze(anomalies, evidence));
        """
        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock(return_value=_make_valid_llm_response("LOW"))
        mocker.patch("parp.detectors.db_analyzer.get_llm_client", return_value=mock_llm)

        analyzer = DBAnalyzer()
        evidence = _synthetic_dbm_evidence("order-service")

        result = await analyzer.analyze([], evidence)

        assert result is None

    async def test_returns_none_when_no_slow_queries(self, mocker):
        """
        Empty DBMEvidence (no slow queries found) → skip LLM call → return None.
        There is nothing to analyze without query evidence.
        """
        from parp.collectors.dbm_poller import DBMEvidence

        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock()
        mocker.patch("parp.detectors.db_analyzer.get_llm_client", return_value=mock_llm)

        analyzer = DBAnalyzer()
        empty_evidence = DBMEvidence(service="order-service")

        result = await analyzer.analyze([], empty_evidence)

        assert result is None
        # LLM must NOT be called if there is no evidence to analyze
        # Java equivalent: verify(mockLlm, never()).invokeHaiku(any(), any());
        mock_llm.invoke_haiku.assert_not_called()

    async def test_returns_none_on_llm_network_failure(self, mocker):
        """
        LLM call raises an exception (timeout, throttling) → return None gracefully.
        Should never propagate exceptions to the caller.
        """
        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock(side_effect=Exception("Connection timeout"))
        mocker.patch("parp.detectors.db_analyzer.get_llm_client", return_value=mock_llm)

        analyzer = DBAnalyzer()
        evidence = _synthetic_dbm_evidence("order-service")

        result = await analyzer.analyze([], evidence)

        assert result is None

    async def test_llm_is_called_exactly_once(self, mocker):
        """
        Haiku should be called exactly once per analyze() invocation.
        Java equivalent: verify(mockLlm, times(1)).invokeHaiku(any(), any());
        """
        mock_llm = MagicMock()
        mock_llm.invoke_haiku = AsyncMock(return_value=_make_valid_llm_response("HIGH"))
        mocker.patch("parp.detectors.db_analyzer.get_llm_client", return_value=mock_llm)

        analyzer = DBAnalyzer()
        evidence = _synthetic_dbm_evidence("order-service")
        await analyzer.analyze([], evidence)

        mock_llm.invoke_haiku.assert_called_once()


# ── _parse_response() — JSON parsing helper ───────────────────────────────────

class TestParseResponse:
    """
    Tests for the JSON parsing helper — isolated from the LLM call.
    Java equivalent: @Test methods on a private helper extracted for testability.
    """

    def test_parses_valid_json_to_db_analysis(self):
        raw_json = _make_valid_llm_response("HIGH")
        result = _parse_response(raw_json, "order-service")

        assert result is not None
        assert isinstance(result, DBAnalysis)
        assert result.table_name == "orders"
        assert result.risk_level == "LOW"
        assert result.estimated_query_time_before_ms == 847.0
        assert result.estimated_query_time_after_ms == 3.0

    def test_strips_markdown_code_fences(self):
        # Haiku sometimes wraps the JSON in ```json ... ``` despite instructions
        raw_with_fences = "```json\n" + _make_valid_llm_response("HIGH") + "\n```"
        result = _parse_response(raw_with_fences, "order-service")

        assert result is not None
        assert result.confidence == "HIGH"

    def test_returns_none_for_malformed_json(self):
        result = _parse_response("this is not json at all", "order-service")
        assert result is None

    def test_returns_none_for_missing_required_field(self):
        # table_name is missing from the response
        incomplete = {"confidence": "HIGH", "root_cause": "full scan"}
        result = _parse_response(json.dumps(incomplete), "order-service")
        assert result is None

    def test_returns_none_for_empty_response(self):
        result = _parse_response("", "order-service")
        assert result is None


# ── DBAnalysis output formatters ──────────────────────────────────────────────

class TestDBAnalysisFormatters:
    """Tests for to_jira_section() and to_slack_section() output shape."""

    def _make_analysis(self) -> DBAnalysis:
        return DBAnalysis(
            table_name="orders",
            query_digest="SELECT * FROM orders WHERE shop_id = ?",
            root_cause="Full table scan",
            suggested_index_name="idx_orders_shop_created",
            suggested_index_sql="CREATE INDEX idx_orders_shop_created ON orders(shop_id, created_at);",
            migration_sql="pt-osc ...",
            rollback_sql="DROP INDEX idx_orders_shop_created ON orders;",
            estimated_query_time_before_ms=847.0,
            estimated_query_time_after_ms=3.0,
            risk_level="LOW",
            risk_note="Additive change only.",
            confidence="HIGH",
        )

    def test_jira_section_contains_index_sql(self):
        analysis = self._make_analysis()
        jira_text = analysis.to_jira_section()

        assert "idx_orders_shop_created" in jira_text
        assert "847ms" in jira_text
        assert "3ms" in jira_text
        assert "LOW" in jira_text

    def test_slack_section_is_valid_block_kit(self):
        analysis = self._make_analysis()
        slack_block = analysis.to_slack_section()

        assert slack_block["type"] == "section"
        assert "text" in slack_block
        assert slack_block["text"]["type"] == "mrkdwn"
        assert "HIGH" in slack_block["text"]["text"]
