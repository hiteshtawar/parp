"""
Named constants for the PARP pipeline.

Every magic number in the codebase must be defined here, never inline.

Java equivalent:
    public static final int CONSTANT_NAME = value;

Usage:
    from parp.constants import JOB_TTL_SECONDS, MAX_SLOW_SPANS_IN_SLACK
"""
from __future__ import annotations

# ── Time ────────────────────────────────────────────────────────────────────

SECONDS_PER_DAY: int = 24 * 3600

# ── DynamoDB TTLs ────────────────────────────────────────────────────────────

# parp_jobs table: job records expire after 90 days
JOB_TTL_DAYS: int = 90
JOB_TTL_SECONDS: int = JOB_TTL_DAYS * SECONDS_PER_DAY

# parp_signals table: signal records expire after 30 days
SIGNAL_TTL_DAYS: int = 30
SIGNAL_TTL_SECONDS: int = SIGNAL_TTL_DAYS * SECONDS_PER_DAY

# ── Stage 3 — Slack plan approval ────────────────────────────────────────────

# Maximum number of slow APM spans shown in the Slack approval message.
# Showing more would overflow the Slack block character limit.
MAX_SLOW_SPANS_IN_SLACK: int = 5

# ── Stage 4 — Code generation + test runner ──────────────────────────────────

# Last N characters of test stderr kept for the self-correction prompt.
# Enough to capture all failures without overloading the Claude context window.
ERROR_SUMMARY_TRUNCATE_CHARS: int = 3000

# Last N characters of test output included in the Slack failure notification.
# Keeps the Slack message readable without losing the critical failure lines.
SLACK_ERROR_BODY_TRUNCATE_CHARS: int = 800

# Maximum number of failed test names stored in TestResults.failed_tests.
MAX_FAILED_TESTS_STORED: int = 20

# Maximum number of failed test names shown in Slack notifications and log messages.
MAX_FAILED_TESTS_IN_NOTIFICATION: int = 10

# Maximum number of failed test names shown in failure reason strings.
MAX_FAILED_TESTS_IN_FAILURE_REASON: int = 5

# ── SQS consumer ────────────────────────────────────────────────────────────

# Long-poll window for SQS receive_message calls.
# AWS enforces a maximum of 20 seconds — do not increase above this.
SQS_LONG_POLL_WAIT_SECONDS: int = 20

# ── Git commit title ─────────────────────────────────────────────────────────

# Maximum characters taken from the plan for the git commit subject line.
GIT_COMMIT_TITLE_MAX_CHARS: int = 60
