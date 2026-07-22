"""
Unit tests for DBMPoller helper functions and DBMEvidence data model.

Two categories:
  1. Pure logic helpers — _extract_table_name, _detect_full_scan, _extract_query_type.
     Zero mocks, zero I/O, instant.
  2. DBMEvidence model — worst_query property, to_context_text() shape.
     Zero mocks — just dataclass behavior.

The network call (fetch_slow_queries) is tested in integration tests where
LocalStack or a real Datadog key is available.

Java equivalent: @Test methods on utility/static methods and domain object
behavior — no @SpringBootTest needed.

Run: pytest tests/unit/collectors/test_dbm_poller.py -v
"""
import pytest

from parp.collectors.dbm_poller import (
    DBMEvidence,
    SlowQuery,
    _detect_full_scan,
    _extract_query_type,
    _extract_table_name,
    _synthetic_dbm_evidence,
)


# ── _extract_table_name() ─────────────────────────────────────────────────────

class TestExtractTableName:
    """
    Tests for table name extraction from normalized SQL.
    Java equivalent: @Test on a private static helper promoted for testability.
    """

    def test_extracts_from_select_from(self):
        assert _extract_table_name("SELECT * FROM orders WHERE shop_id = ?") == "orders"

    def test_extracts_from_insert_into(self):
        assert _extract_table_name("INSERT INTO order_items (id) VALUES (?)") == "order_items"

    def test_extracts_from_update(self):
        assert _extract_table_name("UPDATE orders SET status = ? WHERE id = ?") == "orders"

    def test_extracts_from_join(self):
        query = "SELECT o.id FROM customers c JOIN orders o ON c.id = o.customer_id"
        # FROM comes before JOIN — should extract 'customers'
        result = _extract_table_name(query)
        assert result in ("customers", "orders")  # either is correct

    def test_strips_backtick_quoting(self):
        assert _extract_table_name("SELECT * FROM `orders` WHERE id = ?") == "orders"

    def test_returns_unknown_for_unrecognized_sql(self):
        assert _extract_table_name("EXPLAIN FORMAT=JSON SELECT 1") == "unknown"

    def test_returns_unknown_for_empty_string(self):
        assert _extract_table_name("") == "unknown"


# ── _extract_query_type() ─────────────────────────────────────────────────────

class TestExtractQueryType:

    def test_select_query(self):
        assert _extract_query_type("SELECT * FROM orders") == "SELECT"

    def test_insert_query(self):
        assert _extract_query_type("INSERT INTO orders (id) VALUES (?)") == "INSERT"

    def test_update_query(self):
        assert _extract_query_type("UPDATE orders SET status = ?") == "UPDATE"

    def test_delete_query(self):
        assert _extract_query_type("DELETE FROM orders WHERE id = ?") == "DELETE"

    def test_unknown_for_explain(self):
        assert _extract_query_type("EXPLAIN SELECT * FROM orders") == "UNKNOWN"

    def test_unknown_for_empty(self):
        assert _extract_query_type("") == "UNKNOWN"


# ── _detect_full_scan() ───────────────────────────────────────────────────────

class TestDetectFullScan:
    """
    Tests for full table scan detection from EXPLAIN output.
    'type: ALL' is the primary signal — means MySQL read every row.
    """

    def test_detects_type_all(self):
        explain = "id: 1 | table: orders | type: ALL | rows: 2100000"
        assert _detect_full_scan(explain) is True

    def test_detects_using_filesort(self):
        explain = "id: 1 | table: orders | type: range | Extra: Using filesort"
        assert _detect_full_scan(explain) is True

    def test_detects_using_temporary(self):
        explain = "id: 1 | table: orders | Extra: Using temporary; Using filesort"
        assert _detect_full_scan(explain) is True

    def test_no_full_scan_when_index_used(self):
        explain = "id: 1 | table: orders | type: ref | key: idx_orders_shop | rows: 50"
        assert _detect_full_scan(explain) is False

    def test_empty_explain_returns_false(self):
        assert _detect_full_scan("") is False

    def test_case_insensitive(self):
        # Datadog might return mixed case EXPLAIN output
        explain = "TYPE: ALL | EXTRA: USING FILESORT"
        assert _detect_full_scan(explain) is True


# ── DBMEvidence model behavior ────────────────────────────────────────────────

class TestDBMEvidence:

    def _make_slow_query(self, total_time_ms: float, table: str = "orders") -> SlowQuery:
        return SlowQuery(
            query_digest=f"SELECT * FROM {table} WHERE id = ?",
            query_signature="sig-001",
            avg_duration_ms=total_time_ms / 10,
            execution_count=10,
            total_time_ms=total_time_ms,
            query_type="SELECT",
            table_name=table,
            explain_plan="",
            has_full_scan=False,
        )

    def test_worst_query_returns_highest_total_time(self):
        """
        worst_query property must return the query with the most total execution time —
        that is the most likely root cause of connection pool exhaustion.
        Java equivalent: assertEquals(expectedQuery, evidence.getWorstQuery());
        """
        fast_query = self._make_slow_query(total_time_ms=1_000.0)
        slow_query = self._make_slow_query(total_time_ms=3_500_000.0)
        faster_query = self._make_slow_query(total_time_ms=500.0)

        evidence = DBMEvidence(
            service="order-service",
            slow_queries=[fast_query, slow_query, faster_query],
        )

        assert evidence.worst_query is slow_query

    def test_worst_query_returns_none_for_empty_evidence(self):
        evidence = DBMEvidence(service="order-service")
        assert evidence.worst_query is None

    def test_to_context_text_contains_query_info(self):
        """
        to_context_text() is the LLM prompt section — it must include the
        query digest, table name, and full scan indicator so Haiku has
        everything it needs to recommend the right index.
        """
        evidence = _synthetic_dbm_evidence("order-service")
        context_text = evidence.to_context_text()

        assert "orders" in context_text
        assert "shop_id" in context_text
        assert "847" in context_text                   # avg duration
        assert "True" in context_text                  # has_full_scan
        assert "type: ALL" in context_text             # EXPLAIN output

    def test_to_context_text_returns_placeholder_for_empty_evidence(self):
        evidence = DBMEvidence(service="order-service")
        context_text = evidence.to_context_text()

        assert "No slow queries found" in context_text


# ── Synthetic data (local dev mode) ──────────────────────────────────────────

class TestSyntheticDBMEvidence:
    """
    Verifies that the synthetic evidence used in local dev is realistic enough
    to exercise the full DBAnalyzer prompt. If synthetic data is wrong, local
    runs produce garbage — catching that here saves debugging time.
    """

    def test_synthetic_evidence_has_two_queries(self):
        evidence = _synthetic_dbm_evidence("order-service")
        assert len(evidence.slow_queries) == 2

    def test_synthetic_worst_query_is_the_full_scan(self):
        evidence = _synthetic_dbm_evidence("order-service")
        worst = evidence.worst_query

        assert worst is not None
        assert worst.has_full_scan is True
        assert worst.table_name == "orders"
        assert "shop_id" in worst.query_digest

    def test_synthetic_worst_query_has_explain_output(self):
        evidence = _synthetic_dbm_evidence("order-service")
        worst = evidence.worst_query

        assert worst.explain_plan != ""
        assert "type: ALL" in worst.explain_plan
