"""
Unit tests for AnomalyDetector and DBHealthMetrics anomaly detection.

Zero mocks — pure numpy/Python math. These run in milliseconds with no
external dependencies. Highest-value tests to write first because they
exercise the core detection logic that drives every downstream action.

Java equivalent: @Test methods in a plain JUnit 5 class — no @SpringBootTest,
no @MockBean, no application context. Just instantiate the class and call it.

Run: pytest tests/unit/detectors/test_anomaly_detector.py -v
"""
import pytest

from parp.detectors.anomaly_detector import (
    AnomalyDetector,
    Severity,
    _classify_severity,
    _safe_mean,
)
from tests.conftest import make_db_health_metrics, make_metric_series, make_polled_metrics


# ── _safe_mean() ──────────────────────────────────────────────────────────────

class TestSafeMean:
    """
    Tests for the _safe_mean() helper — filters NaN and negatives.
    Java equivalent: a @Nested test class grouping tests for one private helper.
    """

    def test_returns_mean_of_valid_values(self):
        values = [10.0, 20.0, 30.0]
        assert _safe_mean(values) == 20.0

    def test_ignores_negative_values(self):
        # Datadog sometimes returns -1 for missing data points — must be excluded
        values = [10.0, -1.0, 30.0]
        assert _safe_mean(values) == 20.0

    def test_returns_zero_for_empty_list(self):
        assert _safe_mean([]) == 0.0

    def test_returns_zero_for_all_negatives(self):
        assert _safe_mean([-1.0, -2.0]) == 0.0


# ── _classify_severity() ──────────────────────────────────────────────────────

class TestClassifySeverity:
    """
    Tests for severity threshold classification.
    Verifies that delta percentages map to the correct Severity enum values.
    Java equivalent: @ParameterizedTest with @CsvSource for boundary conditions.
    """

    def test_spike_below_low_threshold_returns_none(self):
        thresholds = {"LOW": 20, "MEDIUM": 30, "HIGH": 50, "CRITICAL": 100}
        result = _classify_severity(delta_pct=15.0, direction="spike", thresholds=thresholds)
        assert result is None

    def test_spike_at_low_threshold_returns_low(self):
        thresholds = {"LOW": 20, "MEDIUM": 30, "HIGH": 50, "CRITICAL": 100}
        result = _classify_severity(delta_pct=20.0, direction="spike", thresholds=thresholds)
        assert result == Severity.LOW

    def test_spike_at_medium_threshold_returns_medium(self):
        thresholds = {"LOW": 20, "MEDIUM": 30, "HIGH": 50, "CRITICAL": 100}
        result = _classify_severity(delta_pct=30.0, direction="spike", thresholds=thresholds)
        assert result == Severity.MEDIUM

    def test_spike_at_high_threshold_returns_high(self):
        thresholds = {"LOW": 20, "MEDIUM": 30, "HIGH": 50, "CRITICAL": 100}
        result = _classify_severity(delta_pct=50.0, direction="spike", thresholds=thresholds)
        assert result == Severity.HIGH

    def test_spike_at_critical_threshold_returns_critical(self):
        thresholds = {"LOW": 20, "MEDIUM": 30, "HIGH": 50, "CRITICAL": 100}
        result = _classify_severity(delta_pct=100.0, direction="spike", thresholds=thresholds)
        assert result == Severity.CRITICAL

    def test_drop_below_threshold_returns_none(self):
        # Throughput drop — thresholds are negative
        thresholds = {"LOW": -15, "MEDIUM": -25, "HIGH": -40, "CRITICAL": -60}
        result = _classify_severity(delta_pct=-10.0, direction="drop", thresholds=thresholds)
        assert result is None

    def test_drop_at_critical_threshold_returns_critical(self):
        thresholds = {"LOW": -15, "MEDIUM": -25, "HIGH": -40, "CRITICAL": -60}
        result = _classify_severity(delta_pct=-60.0, direction="drop", thresholds=thresholds)
        assert result == Severity.CRITICAL


# ── AnomalyDetector.detect() — HTTP metrics ───────────────────────────────────

class TestDetectHttpMetrics:
    """
    Tests for AnomalyDetector.detect() against standard HTTP metric series.
    Java equivalent: @Test methods testing the business logic of a @Service class.
    """

    def setup_method(self):
        # Java equivalent: @BeforeEach — fresh detector per test
        self.detector = AnomalyDetector()

    def test_p99_spike_above_high_threshold_is_detected(self):
        # baseline=100ms, current=160ms → 60% spike → HIGH severity
        metrics = make_polled_metrics(p99_baseline=100.0, p99_current=160.0)

        anomalies = self.detector.detect(metrics)

        assert len(anomalies) == 1
        anomaly = anomalies[0]
        assert anomaly.metric_type == "p99_latency"
        assert anomaly.severity == Severity.HIGH
        assert anomaly.direction == "spike"

    def test_flat_series_produces_no_anomalies(self):
        # Stable baseline and current — nothing to flag
        metrics = make_polled_metrics(p99_baseline=100.0, p99_current=100.0)

        anomalies = self.detector.detect(metrics)

        assert len(anomalies) == 0

    def test_small_spike_below_low_threshold_is_not_flagged(self):
        # 10% spike — below LOW threshold of 20%
        metrics = make_polled_metrics(p99_baseline=100.0, p99_current=110.0)

        anomalies = self.detector.detect(metrics)

        assert len(anomalies) == 0

    def test_insufficient_data_returns_no_anomalies(self):
        # Fewer than 48 hours of data — not enough for reliable baseline
        from parp.collectors.datadog_poller import MetricSeries, PolledMetrics
        short_series = MetricSeries(
            metric_type="p99_latency",
            service="order-service",
            endpoint="POST /v1/orders",
            hourly_values=[150.0] * 24,  # only 24 points — below the 48 minimum
            unit="ms",
        )
        metrics = PolledMetrics(
            service="order-service",
            endpoint="POST /v1/orders",
            p99=short_series,
            errors_5xx=make_metric_series("5xx_rate", 0.0, 0.0, unit="errors/hour"),
            errors_4xx=make_metric_series("4xx_rate", 0.0, 0.0, unit="errors/hour"),
            throughput=make_metric_series("throughput", 1000.0, 1000.0, unit="req/hour"),
        )

        anomalies = self.detector.detect(metrics)

        assert len(anomalies) == 0

    def test_zero_baseline_is_skipped_safely(self):
        # Baseline of 0 — division by zero protection
        metrics = make_polled_metrics(p99_baseline=0.0, p99_current=100.0)

        anomalies = self.detector.detect(metrics)

        # p99 with 0 baseline skipped, but other series still run
        p99_anomalies = [a for a in anomalies if a.metric_type == "p99_latency"]
        assert len(p99_anomalies) == 0

    def test_throughput_drop_is_detected(self):
        # Throughput drops 50% → CRITICAL (threshold is -60 for CRITICAL, -40 for HIGH)
        from parp.collectors.datadog_poller import PolledMetrics
        metrics = PolledMetrics(
            service="order-service",
            endpoint="POST /v1/orders",
            p99=make_metric_series("p99_latency", 100.0, 100.0),
            errors_5xx=make_metric_series("5xx_rate", 0.0, 0.0, unit="errors/hour"),
            errors_4xx=make_metric_series("4xx_rate", 0.0, 0.0, unit="errors/hour"),
            throughput=make_metric_series(
                "throughput", 1000.0, 500.0, unit="req/hour"
            ),  # 50% drop → HIGH
        )

        anomalies = self.detector.detect(metrics)

        throughput_anomalies = [a for a in anomalies if a.metric_type == "throughput"]
        assert len(throughput_anomalies) == 1
        assert throughput_anomalies[0].direction == "drop"
        assert throughput_anomalies[0].severity in (Severity.HIGH, Severity.CRITICAL)

    def test_anomaly_delta_pct_is_calculated_correctly(self):
        # baseline=100, current=138 → delta = (138-100)/100 * 100 = 38%
        metrics = make_polled_metrics(p99_baseline=100.0, p99_current=138.0)

        anomalies = self.detector.detect(metrics)

        assert len(anomalies) == 1
        assert abs(anomalies[0].delta_pct - 38.0) < 0.1  # float tolerance


# ── AnomalyDetector.detect_db() — DB health metrics ──────────────────────────

class TestDetectDbMetrics:
    """
    Tests for AnomalyDetector.detect_db() — the DB health check path.
    Completely separate from detect() — different thresholds, different series.
    Java equivalent: @Nested class testing a different method of the same @Service.
    """

    def setup_method(self):
        self.detector = AnomalyDetector()

    def test_lock_wait_spike_is_detected(self):
        # baseline=2 waits/sec, current=6 waits/sec → 200% spike → CRITICAL
        db_metrics = make_db_health_metrics(lock_baseline=2.0, lock_current=6.0)

        anomalies = self.detector.detect_db(db_metrics)

        lock_anomalies = [a for a in anomalies if a.metric_type == "db_lock_wait"]
        assert len(lock_anomalies) == 1
        assert lock_anomalies[0].severity in (Severity.HIGH, Severity.CRITICAL)
        assert lock_anomalies[0].direction == "spike"

    def test_connection_pool_spike_is_detected(self):
        # baseline=1ms, current=2.5ms → 150% spike → CRITICAL
        db_metrics = make_db_health_metrics(pool_baseline=1.0, pool_current=2.5)

        anomalies = self.detector.detect_db(db_metrics)

        pool_anomalies = [a for a in anomalies if a.metric_type == "connection_pool_wait"]
        assert len(pool_anomalies) == 1
        assert pool_anomalies[0].severity in (Severity.HIGH, Severity.CRITICAL)

    def test_healthy_db_metrics_produce_no_anomalies(self):
        db_metrics = make_db_health_metrics(
            lock_baseline=2.0, lock_current=2.1,   # 5% — below LOW threshold
            pool_baseline=1.0, pool_current=1.05,  # 5% — below LOW threshold
        )

        anomalies = self.detector.detect_db(db_metrics)

        assert len(anomalies) == 0

    def test_both_db_checks_can_fire_simultaneously(self):
        # Both lock wait AND pool wait spike at the same time
        db_metrics = make_db_health_metrics(
            lock_baseline=2.0, lock_current=6.0,   # 200% spike
            pool_baseline=1.0, pool_current=2.5,   # 150% spike
        )

        anomalies = self.detector.detect_db(db_metrics)

        assert len(anomalies) == 2
        metric_types = {a.metric_type for a in anomalies}
        assert "db_lock_wait" in metric_types
        assert "connection_pool_wait" in metric_types

    def test_detect_db_is_independent_of_detect(self):
        # Running detect() on the same data should not affect detect_db()
        polled_metrics = make_polled_metrics(p99_baseline=100.0, p99_current=100.0)
        db_metrics = make_db_health_metrics(lock_baseline=2.0, lock_current=6.0)

        http_anomalies = self.detector.detect(polled_metrics)
        db_anomalies = self.detector.detect_db(db_metrics)

        # HTTP path is clean, DB path has one anomaly — no cross-contamination
        assert len(http_anomalies) == 0
        assert len(db_anomalies) >= 1
