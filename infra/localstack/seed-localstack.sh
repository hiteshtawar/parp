#!/usr/bin/env bash
# Seed LocalStack with all AWS resources PARP needs.
# Safe to re-run — deletes and recreates everything from scratch.
#
# Usage:
#   chmod +x infra/localstack/seed-localstack.sh
#   ./infra/localstack/seed-localstack.sh
#
# Requires: AWS CLI installed (brew install awscli)
# LocalStack must already be running: docker compose up localstack -d

set -euo pipefail

AWS="aws --endpoint-url=http://localhost:4566 --region us-east-1 --no-cli-pager"
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1

echo ""
echo "======================================================"
echo "  PARP — LocalStack Seed Script"
echo "======================================================"
echo ""

# ── Verify LocalStack is reachable ────────────────────────────────────────────
echo "--> Checking LocalStack health..."
curl -sf http://localhost:4566/_localstack/health > /dev/null \
  || { echo "ERROR: LocalStack is not running. Run: docker compose up localstack -d"; exit 1; }
echo "    LocalStack is up."
echo ""

# ── SQS ───────────────────────────────────────────────────────────────────────
echo "--> Creating SQS queues..."

# Delete if exists (idempotent re-run)
$AWS sqs delete-queue \
  --queue-url http://localhost:4566/000000000000/parp-dlq 2>/dev/null || true
$AWS sqs delete-queue \
  --queue-url http://localhost:4566/000000000000/parp-queue 2>/dev/null || true

sleep 1   # SQS needs a moment after delete before recreating same name

$AWS sqs create-queue \
  --queue-name parp-dlq \
  --attributes '{"MessageRetentionPeriod":"86400"}' > /dev/null
echo "    Created: parp-dlq"

$AWS sqs create-queue \
  --queue-name parp-queue \
  --attributes '{
    "VisibilityTimeout": "1800",
    "MessageRetentionPeriod": "86400",
    "RedrivePolicy": "{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:000000000000:parp-dlq\",\"maxReceiveCount\":\"3\"}"
  }' > /dev/null
echo "    Created: parp-queue"
echo ""

# ── DynamoDB ──────────────────────────────────────────────────────────────────
echo "--> Creating DynamoDB tables..."

# Delete if exists (idempotent re-run)
$AWS dynamodb delete-table --table-name pipegate_jobs 2>/dev/null || true
$AWS dynamodb delete-table --table-name parp_signals 2>/dev/null || true

# Wait for deletes to settle
sleep 2

# pipegate_jobs — single source of truth for all pipeline execution state.
# PK: job_id
# GSI: pipeline-status-index  (pipeline_name HASH + status RANGE)
# GSI: jira_ticket_id-index   (sparse — only jobs with jira_ticket_id in state)
$AWS dynamodb create-table \
  --table-name pipegate_jobs \
  --billing-mode PAY_PER_REQUEST \
  --attribute-definitions \
    AttributeName=job_id,AttributeType=S \
    AttributeName=pipeline_name,AttributeType=S \
    AttributeName=status,AttributeType=S \
    AttributeName=jira_ticket_id,AttributeType=S \
  --key-schema \
    AttributeName=job_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "pipeline-status-index",
      "KeySchema": [
        {"AttributeName":"pipeline_name","KeyType":"HASH"},
        {"AttributeName":"status","KeyType":"RANGE"}
      ],
      "Projection": {"ProjectionType":"ALL"}
    },
    {
      "IndexName": "jira_ticket_id-index",
      "KeySchema": [{"AttributeName":"jira_ticket_id","KeyType":"HASH"}],
      "Projection": {"ProjectionType":"ALL"}
    }
  ]' > /dev/null
echo "    Created: pipegate_jobs"

$AWS dynamodb create-table \
  --table-name parp_signals \
  --billing-mode PAY_PER_REQUEST \
  --attribute-definitions \
    AttributeName=fingerprint_hash,AttributeType=S \
    AttributeName=jira_ticket_id,AttributeType=S \
    AttributeName=status,AttributeType=S \
    AttributeName=created_at,AttributeType=S \
  --key-schema \
    AttributeName=fingerprint_hash,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "jira_ticket_id-index",
      "KeySchema": [{"AttributeName":"jira_ticket_id","KeyType":"HASH"}],
      "Projection": {"ProjectionType":"ALL"}
    },
    {
      "IndexName": "status-created_at-index",
      "KeySchema": [
        {"AttributeName":"status","KeyType":"HASH"},
        {"AttributeName":"created_at","KeyType":"RANGE"}
      ],
      "Projection": {"ProjectionType":"ALL"}
    }
  ]' > /dev/null
echo "    Created: parp_signals"

echo "--> Waiting for tables to become ACTIVE..."
$AWS dynamodb wait table-exists --table-name pipegate_jobs
$AWS dynamodb wait table-exists --table-name parp_signals
echo "    Tables are ACTIVE."

echo "--> Setting TTL on tables..."
$AWS dynamodb update-time-to-live \
  --table-name pipegate_jobs \
  --time-to-live-specification Enabled=true,AttributeName=ttl > /dev/null
$AWS dynamodb update-time-to-live \
  --table-name parp_signals \
  --time-to-live-specification Enabled=true,AttributeName=ttl > /dev/null
echo "    TTL configured."
echo ""

# ── SSM Parameters ────────────────────────────────────────────────────────────
echo "--> Creating SSM parameters..."

$AWS ssm put-parameter \
  --name /parp/config/services \
  --type String \
  --overwrite \
  --value '{
    "order-service": {
      "repo_url": "https://github.com/hiteshtawar/order-service",
      "local_path": "/tmp/parp-repos/order-service",
      "language": "java",
      "test_command": "mvn test",
      "datadog_service_name": "order-service",
      "service_layer_path": "src/main/java/com/checkout/order/service",
      "controller_path": "src/main/java/com/checkout/order/controller",
      "endpoints": ["POST /v1/orders", "GET /v1/orders/{id}"]
    }
  }' > /dev/null
echo "    Created: /parp/config/services"

$AWS ssm put-parameter \
  --name /parp/config/thresholds \
  --type String \
  --overwrite \
  --value '{"p99_latency_pct":20,"p99_trend_pct_per_day":5,"error_rate_5xx_pct":15,"error_rate_4xx_pct":25,"throughput_drop_pct":30}' > /dev/null
echo "    Created: /parp/config/thresholds"

$AWS ssm put-parameter \
  --name /parp/config/slack-user-ids \
  --type String \
  --overwrite \
  --value '{"pm":"U_PM_PLACEHOLDER","em":"U_EM_PLACEHOLDER","tl":"U_TL_PLACEHOLDER"}' > /dev/null
echo "    Created: /parp/config/slack-user-ids"
echo ""

# ── Secrets Manager ───────────────────────────────────────────────────────────
echo "--> Creating Secrets Manager secrets..."

for secret in parp/datadog-api-key parp/jira-api-token parp/slack-bot-token parp/github-token parp/anthropic-key; do
  $AWS secretsmanager delete-secret \
    --secret-id "$secret" \
    --force-delete-without-recovery 2>/dev/null || true
done

$AWS secretsmanager create-secret --name parp/datadog-api-key \
  --secret-string "local-dd-key-placeholder" > /dev/null
$AWS secretsmanager create-secret --name parp/jira-api-token \
  --secret-string "local-jira-token-placeholder" > /dev/null
$AWS secretsmanager create-secret --name parp/slack-bot-token \
  --secret-string "${SLACK_BOT_TOKEN:-local-slack-token-placeholder}" > /dev/null
$AWS secretsmanager create-secret --name parp/github-token \
  --secret-string "${GITHUB_TOKEN:-local-github-token-placeholder}" > /dev/null
$AWS secretsmanager create-secret --name parp/anthropic-key \
  --secret-string "${ANTHROPIC_API_KEY:-local-anthropic-key-placeholder}" > /dev/null
echo "    Created: 5 secrets"
echo ""

# ── Summary ───────────────────────────────────────────────────────────────────
echo "======================================================"
echo "  Seed complete. Resources created:"
echo ""
echo "  SQS:       parp-queue, parp-dlq"
echo "  DynamoDB:  pipegate_jobs, parp_signals"
echo "  SSM:       /parp/config/services"
echo "             /parp/config/thresholds"
echo "             /parp/config/slack-user-ids"
echo "  Secrets:   parp/datadog-api-key"
echo "             parp/jira-api-token"
echo "             parp/slack-bot-token"
echo "             parp/github-token"
echo "             parp/anthropic-key"
echo "======================================================"
echo ""
