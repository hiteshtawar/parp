"""
PARP exception hierarchy.

Every custom exception extends ParpError (the base class).
Catch ParpError to handle any PARP-specific failure.
Catch a specific subclass when you need granular recovery logic.

Java equivalent:
    ParpError          → RuntimeException  (base for all PARP errors)
    Stage*Error        → specific checked exception per pipeline stage
    *IntegrationError  → specific exception per external integration
"""
from __future__ import annotations


class ParpError(Exception):
    """
    Base for all PARP exceptions.

    Catch this in top-level handlers (e.g. SQSConsumer) to safely catch any
    PARP-specific failure without swallowing unrelated Python errors.

    Java equivalent: RuntimeException (base of the project exception hierarchy)
    """


# ── Pipeline stage errors ────────────────────────────────────────────────────

class ClassificationError(ParpError):
    """
    Stage 0: Ticket classifier failed or returned an unusable result.

    Raised when the Bedrock call errors out or the response cannot be parsed
    into a ClassifierResult. The job is moved to SKIPPED.
    """


class ContextBuildError(ParpError):
    """
    Stage 1: All four AST attempts failed and RAG returned no useful results.

    This is a hard stop — without context the plan generator cannot run.
    The job is moved to FAILED with a failure_reason.
    """


class PlanGenerationError(ParpError):
    """
    Stage 2: Plan generator LLM call failed or returned an unparseable response.

    Raised on Bedrock errors, empty responses, or responses that cannot be
    split into the required plan sections. Job moves to FAILED.
    """


class PlanApprovalError(ParpError):
    """
    Stage 3: Slack plan approval message could not be delivered.

    Raised when the Slack API call throws after retries. The pipeline is not
    terminated — the job stays PENDING_PLAN_APPROVAL and will timeout normally.
    """


class CodeGenerationError(ParpError):
    """
    Stage 4: Code generation, diff apply, or test run failed after all retries.

    Raised when max_self_correction_retries are exhausted without a clean test
    run. The job moves to FAILED and the engineer is notified via Slack.
    """


class PRCreationError(ParpError):
    """
    Stage 5: Pull request could not be created or pushed to GitHub.

    Raised when the GitHub API call fails. The branch still exists locally —
    the engineer can push and open the PR manually.
    """


# ── Integration errors ────────────────────────────────────────────────────────

class BedrockError(ParpError):
    """
    Bedrock LLM call failed (network error, timeout, or malformed response).

    Java equivalent: RuntimeException wrapping an AWS SDK exception.
    """


class BedrockThrottlingError(BedrockError):
    """
    Bedrock returned a ThrottlingException.

    Safe to retry after a short delay — the caller should catch this separately
    and sleep before retrying rather than failing the job immediately.
    """


class DynamoDBError(ParpError):
    """
    DynamoDB read or write failed.

    Raised when aioboto3 throws after retries. The SQS message is NOT deleted
    on this error so it will be redelivered and the job can be retried.
    """


class SlackNotificationError(ParpError):
    """
    Slack message or modal could not be delivered.

    Non-fatal in most stages — the pipeline continues even if the notification
    fails, unless the notification IS the pipeline step (e.g. Stage 3 DM).
    """


class JiraIntegrationError(ParpError):
    """
    Jira ticket read, write, or transition failed.

    Raised by the Jira integration client on non-2xx responses after retries.
    """


class DatadogError(ParpError):
    """
    Datadog metrics or APM trace fetch failed.

    Raised by the Datadog poller or APM integration on network errors or
    unexpected API response shapes.
    """


class GitOperationError(ParpError):
    """
    A git command (clone, pull, apply, commit, push) failed.

    Wraps subprocess.CalledProcessError with the relevant command context
    so the error message is meaningful in logs and Slack notifications.
    """


class AnomalyDetectionError(ParpError):
    """
    Anomaly detector could not produce a result.

    Raised when the metric timeseries is too short, all values are zero,
    or the baseline window contains no data to compute a mean from.
    """


class IndexingError(ParpError):
    """
    Codebase indexing failed during a REINDEX_DELTA job.

    Raised when tree-sitter parsing, Titan embedding, or FAISS/Pinecone
    upsert fails for a changed file.
    """
