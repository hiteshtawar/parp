"""
Anomaly Detector — pure Python/numpy, no await needed.

Baseline window: hours 25-168 (last 6 days, excluding current day).
Current window:  hours 0-24  (last 24 hours).
delta = (current_mean - baseline_mean) / baseline_mean * 100

Thresholds per metric type are tunable via config.
Pure CPU work — microseconds. No I/O, no await.
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from enum import Enum

from parp.triage.monitoring.datadog_poller import DBHealthMetrics, MetricSeries, PolledMetrics

logger = logging.getLogger(__name__)


class Severity(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


@dataclass
class Anomaly:
    service: str
    endpoint: str
    metric_type: str        # "p99_latency" | "5xx_rate" | "4xx_rate" | "throughput"
    current_mean: float
    baseline_mean: float
    delta_pct: float
    severity: Severity
    direction: str          # "spike" | "drop"

    @property
    def fingerprint_input(self) -> str:
        return f"{self.service}:{self.metric_type}:{self.endpoint}"


THRESHOLDS: dict[str, dict[str, float]] = {
    # metric_type → {LOW, MEDIUM, HIGH, CRITICAL} as % delta to flag
    "p99_latency": {"LOW": 20, "MEDIUM": 30, "HIGH": 50, "CRITICAL": 100},
    "5xx_rate":    {"LOW": 10, "MEDIUM": 25, "HIGH": 50, "CRITICAL": 100},
    "4xx_rate":    {"LOW": 20, "MEDIUM": 50, "HIGH": 100, "CRITICAL": 200},
    "throughput":  {"LOW": -15, "MEDIUM": -25, "HIGH": -40, "CRITICAL": -60},  # drops
}

# p99/5xx/4xx → flag on spike; throughput → flag on drop
DIRECTION: dict[str, str] = {
    "p99_latency": "spike",
    "5xx_rate": "spike",
    "4xx_rate": "spike",
    "throughput": "drop",
}

# ── DB health thresholds — separate from HTTP thresholds ─────────────────────
#
# Kept in their own dict so it's immediately obvious which checks are DB-specific.
# Both are spike direction: rising lock waits and rising pool wait time are bad.
DB_THRESHOLDS: dict[str, dict[str, float]] = {
    # mysql.innodb.row_lock_waits — count per second
    # normal baseline: ~1-3 waits/sec. spike = contention brewing.
    "db_lock_wait":         {"LOW": 30, "MEDIUM": 60, "HIGH": 100, "CRITICAL": 200},

    # hikaricp.connections.acquire — milliseconds to get a connection
    # normal baseline: <2ms. spike = pool pressure, slow queries holding connections.
    "connection_pool_wait": {"LOW": 25, "MEDIUM": 50, "HIGH": 100, "CRITICAL": 200},
}

DB_DIRECTION: dict[str, str] = {
    "db_lock_wait": "spike",
    "connection_pool_wait": "spike",
}


class AnomalyDetector:
    """
    Pure Python anomaly detection via rolling mean comparison.
    No I/O — called synchronously after DatadogPoller.poll() returns.
    """

    def detect_db(self, db_health_metrics: DBHealthMetrics) -> list[Anomaly]:
        """
        DB health anomaly detection — completely separate from detect().

        Checks lock wait time and connection pool wait independently.
        Each check has its own threshold dict (DB_THRESHOLDS) and uses
        the same rolling-mean logic as the HTTP checks.

        Returns 0, 1, or 2 anomalies — one per metric if flagged.
        """
        anomalies: list[Anomaly] = []

        lock_wait_anomaly = self._check_db_series(db_health_metrics.db_lock_wait)
        if lock_wait_anomaly:
            anomalies.append(lock_wait_anomaly)

        pool_wait_anomaly = self._check_db_series(db_health_metrics.connection_pool_wait)
        if pool_wait_anomaly:
            anomalies.append(pool_wait_anomaly)

        if anomalies:
            logger.info(
                "anomaly_detector.db_flagged service=%s count=%d signals=%s",
                db_health_metrics.service,
                len(anomalies),
                [a.metric_type for a in anomalies],
            )

        return anomalies

    def _check_db_series(self, series: MetricSeries) -> Anomaly | None:
        """
        Same rolling-mean logic as _check_series() but reads from DB_THRESHOLDS.
        Kept as its own method — different threshold dict, different log prefix.
        """
        values = series.hourly_values
        if len(values) < 48:
            logger.debug(
                "anomaly_detector.db.insufficient_data metric=%s points=%d",
                series.metric_type, len(values),
            )
            return None

        current_window = values[-24:]
        baseline_window = values[:-24]

        current_mean = _safe_mean(current_window)
        baseline_mean = _safe_mean(baseline_window)

        if baseline_mean == 0:
            return None

        delta_pct = (current_mean - baseline_mean) / baseline_mean * 100
        direction = DB_DIRECTION.get(series.metric_type, "spike")
        thresholds = DB_THRESHOLDS.get(series.metric_type, {})

        severity = _classify_severity(delta_pct, direction, thresholds)
        if severity is None:
            return None

        logger.info(
            "anomaly_detector.db_anomaly metric=%s current=%.2f baseline=%.2f delta=%.1f%% severity=%s",
            series.metric_type, current_mean, baseline_mean, delta_pct, severity,
        )

        return Anomaly(
            service=series.service,
            endpoint=series.endpoint,
            metric_type=series.metric_type,
            current_mean=current_mean,
            baseline_mean=baseline_mean,
            delta_pct=delta_pct,
            severity=severity,
            direction=direction,
        )

    def detect(self, metrics: PolledMetrics) -> list[Anomaly]:
        anomalies: list[Anomaly] = []

        for series in [metrics.p99, metrics.errors_5xx, metrics.errors_4xx, metrics.throughput]:
            anomaly = self._check_series(series)
            if anomaly:
                anomalies.append(anomaly)

        if anomalies:
            logger.info(
                "anomaly_detector.flagged service=%s count=%d",
                metrics.service, len(anomalies),
            )
        return anomalies

    def _check_series(self, series: MetricSeries) -> Anomaly | None:
        values = series.hourly_values
        if len(values) < 48:
            logger.debug(
                "anomaly_detector.insufficient_data metric=%s points=%d",
                series.metric_type, len(values),
            )
            return None

        # current = last 24 hours (most recent, index -24 onward)
        # baseline = hours 25–168 (everything before that)
        current_window = values[-24:]
        baseline_window = values[:-24]

        current_mean = _safe_mean(current_window)
        baseline_mean = _safe_mean(baseline_window)

        if baseline_mean == 0:
            return None

        delta_pct = (current_mean - baseline_mean) / baseline_mean * 100
        direction = DIRECTION.get(series.metric_type, "spike")
        thresholds = THRESHOLDS.get(series.metric_type, {})

        severity = _classify_severity(delta_pct, direction, thresholds)
        if severity is None:
            return None

        logger.info(
            "anomaly_detector.anomaly metric=%s current=%.2f baseline=%.2f delta=%.1f%% severity=%s",
            series.metric_type, current_mean, baseline_mean, delta_pct, severity,
        )

        return Anomaly(
            service=series.service,
            endpoint=series.endpoint,
            metric_type=series.metric_type,
            current_mean=current_mean,
            baseline_mean=baseline_mean,
            delta_pct=delta_pct,
            severity=severity,
            direction=direction,
        )


def _safe_mean(values: list[float]) -> float:
    valid = [v for v in values if not math.isnan(v) and v >= 0]
    return sum(valid) / len(valid) if valid else 0.0


def _classify_severity(
    delta_pct: float,
    direction: str,
    thresholds: dict[str, float],
) -> Severity | None:
    if direction == "drop":
        # Negative delta means drop — thresholds are negative
        if delta_pct <= thresholds.get("CRITICAL", -60):
            return Severity.CRITICAL
        elif delta_pct <= thresholds.get("HIGH", -40):
            return Severity.HIGH
        elif delta_pct <= thresholds.get("MEDIUM", -25):
            return Severity.MEDIUM
        elif delta_pct <= thresholds.get("LOW", -15):
            return Severity.LOW
        return None
    else:
        # Positive delta means spike
        if delta_pct >= thresholds.get("CRITICAL", 100):
            return Severity.CRITICAL
        elif delta_pct >= thresholds.get("HIGH", 50):
            return Severity.HIGH
        elif delta_pct >= thresholds.get("MEDIUM", 30):
            return Severity.MEDIUM
        elif delta_pct >= thresholds.get("LOW", 20):
            return Severity.LOW
        return None
