#!/usr/bin/env bash
# Runs automatically when LocalStack starts (placed in /etc/localstack/init/ready.d/)
# Creates all AWS resources PARP needs locally.
set -euo pipefail

AWS="aws --endpoint-url=http://localhost:4566 --region us-east-1"

echo "==> [PARP] Creating SQS queues..."
$AWS sqs create-queue --queue-name parp-dlq \
  --attributes '{"MessageRetentionPeriod":"86400"}' > /dev/null

$AWS sqs create-queue --queue-name parp-queue \
  --attributes '{
    "VisibilityTimeout": "1800",
    "MessageRetentionPeriod": "86400",
    "RedrivePolicy": "{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:000000000000:parp-dlq\",\"maxReceiveCount\":\"3\"}"
  }' > /dev/null

echo "==> [PARP] Creating DynamoDB tables..."
$AWS dynamodb create-table --cli-input-json file:///dynamodb/pipegate_jobs.json > /dev/null
$AWS dynamodb create-table --cli-input-json file:///dynamodb/parp_signals.json > /dev/null

echo "==> [PARP] Waiting for tables to become ACTIVE..."
$AWS dynamodb wait table-exists --table-name pipegate_jobs
$AWS dynamodb wait table-exists --table-name parp_signals

echo "==> [PARP] Creating Secrets Manager secrets..."
$AWS secretsmanager create-secret \
  --name parp/datadog-api-key \
  --secret-string "local-dd-key-placeholder" > /dev/null

$AWS secretsmanager create-secret \
  --name parp/jira-api-token \
  --secret-string "local-jira-token-placeholder" > /dev/null

$AWS secretsmanager create-secret \
  --name parp/slack-bot-token \
  --secret-string "${SLACK_BOT_TOKEN:-local-slack-token-placeholder}" > /dev/null

$AWS secretsmanager create-secret \
  --name parp/github-token \
  --secret-string "${GITHUB_TOKEN:-local-github-token-placeholder}" > /dev/null

$AWS secretsmanager create-secret \
  --name parp/anthropic-key \
  --secret-string "${ANTHROPIC_API_KEY:-local-anthropic-key-placeholder}" > /dev/null

echo "==> [PARP] Creating SSM parameters..."
# Full service registry — the ONLY place repo URLs, local paths, and test commands live.
# Adding a new service = adding one JSON object here. No code changes required.
$AWS ssm put-parameter \
  --name /parp/config/services \
  --type String \
  --overwrite \
  --value '{
    "order-service": {
      "repo_url": "https://github.com/your-org/order-service",
      "local_path": "/tmp/parp-repos/order-service",
      "language": "java",
      "test_command": "mvn test",
      "datadog_service_name": "order-service",
      "service_layer_path": "src/main/java/com/checkout/order/service",
      "controller_path": "src/main/java/com/checkout/order/controller",
      "endpoints": ["POST /v1/orders", "GET /v1/orders/{id}", "PUT /v1/orders/{id}/cancel", "GET /v1/orders/status/{status}"]
    },
    "payment-service": {
      "repo_url": "https://github.com/your-org/payment-service",
      "local_path": "/tmp/parp-repos/payment-service",
      "language": "java",
      "test_command": "mvn test",
      "datadog_service_name": "payment-service",
      "service_layer_path": "src/main/java/com/checkout/payment/service",
      "controller_path": "src/main/java/com/checkout/payment/controller",
      "endpoints": ["POST /v1/payments", "GET /v1/payments/{id}"]
    },
    "inventory-service": {
      "repo_url": "https://github.com/your-org/inventory-service",
      "local_path": "/tmp/parp-repos/inventory-service",
      "language": "java",
      "test_command": "mvn test",
      "datadog_service_name": "inventory-service",
      "service_layer_path": "src/main/java/com/checkout/inventory/service",
      "controller_path": "src/main/java/com/checkout/inventory/controller",
      "endpoints": ["GET /v1/inventory/{productId}", "PUT /v1/inventory/{productId}"]
    }
  }' > /dev/null

$AWS ssm put-parameter \
  --name /parp/config/thresholds \
  --type String \
  --value '{"p99_latency_pct":20,"p99_trend_pct_per_day":5,"error_rate_5xx_pct":15,"error_rate_4xx_pct":25,"throughput_drop_pct":30}' > /dev/null

$AWS ssm put-parameter \
  --name /parp/config/slack-user-ids \
  --type String \
  --value '{"pm":"U_PM_PLACEHOLDER","em":"U_EM_PLACEHOLDER","tl":"U_TL_PLACEHOLDER"}' > /dev/null

echo "==> [PARP] LocalStack bootstrap complete."
echo "    SQS:     parp-queue, parp-dlq"
echo "    DynamoDB: pipegate_jobs, parp_signals"
echo "    Secrets:  parp/datadog-api-key, parp/jira-api-token, parp/slack-bot-token, parp/github-token, parp/anthropic-key"
echo "    SSM:     /parp/config/services, /parp/config/thresholds, /parp/config/slack-user-ids"
