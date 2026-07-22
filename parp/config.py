from __future__ import annotations

from enum import Enum
from functools import lru_cache
from typing import Literal

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class BedrockMode(str, Enum):
    anthropic = "anthropic"
    bedrock = "bedrock"
    ollama = "ollama"


class EmbeddingMode(str, Enum):
    local = "local"
    pinecone = "pinecone"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env.local",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Runtime
    env: Literal["local", "staging", "production"] = "local"

    # AWS / LocalStack
    aws_endpoint_url: str | None = None
    aws_default_region: str = "us-east-1"
    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"

    # SQS
    sqs_queue_url: str = "http://localhost:4566/000000000000/parp-queue"
    sqs_dlq_url: str = "http://localhost:4566/000000000000/parp-dlq"
    sqs_visibility_timeout: int = 1800
    sqs_wait_seconds: int = 20

    # DynamoDB
    dynamodb_jobs_table: str = "parp_jobs"      # legacy — unused after Phase 3
    dynamodb_signals_table: str = "parp_signals"
    # Optional append-only event log for full pipeline history.
    # Leave empty (default) to skip event writes — zero overhead.
    # Set to "pipegate_events" (or any table name) to enable.
    pipegate_events_table: str = ""

    # LLM
    bedrock_mode: BedrockMode = BedrockMode.anthropic
    anthropic_api_key: str = ""
    llm_haiku_model: str = "claude-haiku-4-5"
    llm_sonnet_model: str = "claude-sonnet-4-6"
    ollama_base_url: str = "http://localhost:11434"
    ollama_model: str = "codellama:13b"

    # Embeddings
    embedding_mode: EmbeddingMode = EmbeddingMode.local
    faiss_index_path: str = "/tmp/parp-index"
    pinecone_api_key: str = ""
    pinecone_index_name: str = "parp-codebase"

    # Slack
    slack_bot_token: str = ""
    slack_app_token: str = ""
    slack_socket_mode: bool = True
    slack_signing_secret: str = ""
    slack_channel_reliability: str = "#checkout-reliability"
    slack_channel_prs: str = "#checkout-prs"
    slack_alerts_channel: str = "#parp-alerts"
    slack_leadership_channel: str = "#checkout-reliability"
    slack_prs_channel: str = "#checkout-prs"

    # GitHub
    github_token: str = ""
    github_org: str = ""
    github_repo_order_service: str = "order-service"
    github_webhook_secret: str = "local-webhook-secret"

    # Jira
    jira_base_url: str = ""
    jira_api_token: str = ""
    jira_user_email: str = ""
    jira_project_key: str = "CHECKOUT"

    # Target services
    order_service_repo_path: str = "../services/order-service"
    order_service_base_url: str = "http://localhost:8080"

    # Datadog
    datadog_api_key: str = "dd-api-key-placeholder"
    datadog_app_key: str = "dd-app-key-placeholder"
    monitored_services: list[dict] = [
        {"name": "order-service", "primary_endpoint": "POST /v1/orders"},
        {"name": "payment-service", "primary_endpoint": "POST /v1/payments"},
        {"name": "inventory-service", "primary_endpoint": "GET /v1/inventory/{productId}"},
    ]

    # GitHub
    default_github_reviewer: str = ""

    # Debug toggles
    # Set LLM_CALLS_ENABLED=true in .env.local to hit the real Anthropic API.
    # Leave false (default) during debug sessions to skip billing and get a
    # hardcoded mock plan instantly — useful when iterating on context quality.
    # When true: real Claude Haiku (ticket generation) + real Claude Sonnet (plan + code).
    llm_calls_enabled: bool = False

    # Set JIRA_CALLS_ENABLED=true in .env.local to create real Jira tickets.
    # Requires JIRA_BASE_URL, JIRA_API_TOKEN, JIRA_USER_EMAIL to be populated.
    # When true: Part 1 (triage) creates a real ticket on anomaly detection.
    #            Integration tests skip the Jira mock and hit your actual Jira project.
    # When false (default): integration tests mock Jira and return "CHECKOUT-99".
    jira_calls_enabled: bool = False

    # Set SLACK_CALLS_ENABLED=true in .env.local to post real Slack messages.
    # Leave false (default) during debug sessions — Stage 3 logs the approval
    # message to the terminal instead of posting to Slack.
    slack_calls_enabled: bool = False

    # Set TESTS_ENABLED=true to actually run mvn test / pytest after applying
    # the diff. Leave false (default) during local dev — the test suite needs
    # Docker (Testcontainers) and a full JDK build environment.
    # When false, Stage 4 skips the test run and proceeds directly to Stage 5.
    tests_enabled: bool = False

    # Pipeline limits
    max_diff_lines: int = 200
    test_runner_timeout_secs: int = 600
    plan_approval_timeout_hours: int = 24
    max_self_correction_retries: int = 2

    @field_validator("anthropic_api_key")
    @classmethod
    def warn_missing_anthropic_key(cls, v: str, info) -> str:
        return v

    @property
    def is_local(self) -> bool:
        return self.env == "local"

    @property
    def boto3_kwargs(self) -> dict:
        kwargs: dict = {"region_name": self.aws_default_region}
        if self.aws_endpoint_url:
            kwargs["endpoint_url"] = self.aws_endpoint_url
            kwargs["aws_access_key_id"] = self.aws_access_key_id
            kwargs["aws_secret_access_key"] = self.aws_secret_access_key
        return kwargs


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
