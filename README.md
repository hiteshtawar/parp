# PARP — Proactive Application Reliability Pipeline

> *Every system produces more observability data than any team has the attention to act on.*
> *PARP closes that gap — systematically surfacing what matters and driving it to a fix.*

An **AI-powered orchestration pipeline** that connects Datadog, Jira, Slack, and GitHub — with Claude in the middle doing the reading and writing. It detects reliability anomalies, drafts Jira tickets, proposes code fixes, and opens PRs. Engineers approve every meaningful decision; the pipeline eliminates the hours of boilerplate in between.

---

## The Problem It Solves

Every team produces more observability data than anyone has the attention to act on.
A Datadog alert fires at 9am. By the time a human reads it, opens Jira, writes a ticket,
gets it prioritised, assigns it, and an engineer picks it up — it's Thursday.

PARP shortens that loop. It reads Datadog every morning, detects real anomalies,
and handles everything between "alert fires" and "PR is ready for review" automatically.
The engineers still review and merge. The AI does the boilerplate.

---

## What This Is

PARP is a two-part system built entirely in Python 3.12 with FastAPI and asyncio.

**Part 1 — Observability Triage**
Runs on a daily cron. Polls Datadog for latency and error-rate anomalies across services, deduplicates signals using SHA-256 fingerprinting (one ticket per active signal, no duplicates), generates structured Jira tickets using Claude Haiku, and delivers an interactive Slack message to PM/EM/TL with three actions: **Execute Now / Move to Backlog / Delete**.

**Part 2 — Story Execution Engine**
Picks up any approved ticket and drives it through five stages:

```
Classify → Build Context → Generate Plan → Engineer Approval → Code + PR
```

Two hard human gates. No auto-merges. Ever.

---

## Why It Qualifies as an Agent

| Agent property | How PARP implements it |
|---|---|
| **Observe** | Polls Datadog Metrics API + APM traces on a schedule |
| **Reason** | Claude Haiku classifies eligibility; Claude Sonnet generates plans and code |
| **Act** | Creates Jira tickets, git branches, GitHub PRs, Slack interactive messages |
| **Memory** | DynamoDB persists all state; FAISS indexes the codebase for semantic retrieval |
| **Self-correct** | On test failure, feeds `stderr` + failed test names back to Claude (up to 2 retries) |
| **Human gates** | Plan approval before any code is written; PR review before anything merges |

This is not a chatbot wrapper. It is a pipeline that takes autonomous action in a production engineering workflow with structured human oversight at the critical decision points.

---

## Architecture

```
                         ┌───────────────────────────────────────────┐
PART 1                   │        Observability Triage               │
                         │                                           │
  EventBridge            │  Datadog Metrics API                      │
  (daily 09:00) ────────▶│  → numpy anomaly detection (rolling mean) │
                         │  → SHA-256 fingerprint dedup              │
                         │  → Claude Haiku → Jira ticket body        │
                         │  → Slack interactive message              │
                         └─────────────────┬─────────────────────────┘
                                           │ "Execute Now" click
                                           ▼
                         ┌───────────────────────────────────────────┐
PART 2                   │        Story Execution Engine             │
                         │                                           │
  POST /jobs/enqueue     │  Stage 0 — Classify (MANUAL tickets only) │
  (manual queue) ───────▶│  Stage 1 — Build Context                 │
                         │    L1: static docs (ARCHITECTURE.md)      │
                         │    L2: tree-sitter AST (4-attempt)        │
                         │    L3: RAG — Titan Embeddings + FAISS     │
                         │  Stage 2 — Plan (Claude Sonnet)          │
                         │  Stage 3 — Engineer Approval ← HARD GATE │
                         │  Stage 4 — Code + Tests (mvn test)       │
                         │  Stage 5 — PR → GitHub ← HARD GATE      │
                         └───────────────────────────────────────────┘
```

Deep dive → [ARCHITECTURE.md](./ARCHITECTURE.md)

---

## Stack

| Layer | Technology |
|---|---|
| Agent platform | Python 3.12 · FastAPI · asyncio |
| Target service | Java 21 · Spring Boot 3 · JPA |
| LLM — classify + tickets | Claude Haiku (`claude-haiku-4-5`) via Amazon Bedrock |
| LLM — plan + code | Claude Sonnet (`claude-sonnet-4-6`) via Amazon Bedrock |
| Embeddings | Amazon Titan Embeddings v2 |
| Vector store | FAISS (local) · Pinecone (production) |
| Queue | AWS SQS (single queue, routed by message type) |
| State | AWS DynamoDB (`parp_jobs` · `parp_signals`) |
| Code parsing | tree-sitter (AST — 4-attempt: APM → endpoint → class → sweep) |
| Scheduler | Amazon EventBridge |
| Local dev | LocalStack Community (free Docker image) |

---

## API Cost — Mocked by Default, Real When You Want It

**You can run the full pipeline without spending a cent.** Every external integration has a mock mode controlled by a flag in `.env.local`.

| Integration | Default | When enabled |
|---|---|---|
| **Datadog** | **Always mocked** — synthetic 168-hour time series with a 38% p99 spike built in | Requires a paid Datadog account — not needed locally |
| **LLM (Claude)** | **Mocked** — instant hardcoded plan + diff, zero cost | `LLM_CALLS_ENABLED=true` → real Claude; ~$0.10–0.15 per full run |
| **Slack** | **Mocked** — approval messages printed to terminal | `SLACK_CALLS_ENABLED=true` → real interactive Slack message |
| **Jira** | **Real by default** — Atlassian permanent free tier (up to 10 users) | No cost; 5-min signup at atlassian.com |
| **GitHub** | **Real** — your existing account + a PAT token | Free |
| **DynamoDB / SQS** | **Real (LocalStack)** — Docker, behaves identically to AWS | Free; no AWS account needed |

### Choose your mode

```
Dry run — understand the system, $0 cost
  → All defaults: Datadog synthetic, LLM mocked, Slack logged, Jira real

See real AI intelligence — ~$0.10–0.15 per run
  → LLM_CALLS_ENABLED=true + ANTHROPIC_API_KEY in .env.local
  → New Anthropic accounts get $5 free credits (~30–50 full runs)

Production
  → Remove AWS_ENDPOINT_URL (boto3 hits real AWS)
  → BEDROCK_MODE=bedrock (IAM role auth — no API key needed)
```

---

## Quick Start

### Prerequisites

- Docker Desktop
- Python 3.12
- Java 21 + Maven *(only needed when `TESTS_ENABLED=true` in Stage 4)*

### 1. Clone and configure

```bash
git clone https://github.com/YOUR_USERNAME/proactive-reliability-application-pipeline
cd proactive-reliability-application-pipeline

cp .env.example .env.local
# Fill in your values — minimum fields listed in the next section
```

### 2. Start infrastructure

```bash
docker compose up -d localstack

# Wait for LocalStack init script to complete (~15s)
docker compose logs -f localstack
# Look for: "==> [PARP] LocalStack bootstrap complete."

# Verify tables and queues exist
aws --endpoint-url=http://localhost:4566 dynamodb list-tables
aws --endpoint-url=http://localhost:4566 sqs list-queues
```

### 3. Install dependencies

```bash
cd parp
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cd ..
```

### 4. Run PARP

```bash
python3 -m parp.main
# INFO  uvicorn — Uvicorn running on http://0.0.0.0:8000
# INFO  parp.workers.sqs_consumer — SQS consumer started
```

### 5. Trigger the pipeline

```bash
# Part 1 — anomaly detection cycle
curl -X POST http://localhost:8000/signals/poll

# Part 2 — queue a ticket manually
curl -X POST http://localhost:8000/jobs/enqueue \
  -H "Content-Type: application/json" \
  -d '{"jira_ticket_id": "CHECKOUT-042", "source": "MANUAL"}'

# Track progress
curl http://localhost:8000/jobs/{job_id}
```

### 6. Watch the job in DynamoDB

```bash
watch -n 3 'aws --endpoint-url=http://localhost:4566 dynamodb scan \
  --table-name parp_jobs \
  --query "Items[*].{id:job_id.S,status:status.S,jira:jira_ticket_id.S,branch:branch_name.S}"'

# Status progression:
# QUEUED → CLASSIFYING → CONTEXT_BUILDING → PENDING_PLAN_APPROVAL → CODING → PR_OPEN
```

### 7. See real AI reasoning *(optional)*

```bash
# Add to .env.local, then restart python3 -m parp.main
ANTHROPIC_API_KEY=sk-ant-...
LLM_CALLS_ENABLED=true
```

Claude now classifies the ticket, identifies the root cause, and generates a unified diff.

---

## Environment Reference

`.env.local` — complete field reference:

```bash
# ── Runtime ───────────────────────────────────────────────────────────
ENV=local

# ── Debug toggles ─────────────────────────────────────────────────────
JIRA_CALLS_ENABLED=true          # true=real Jira | false=mock returns "CHECKOUT-99"
LLM_CALLS_ENABLED=false          # true=real Claude (~$0.10/run) | false=instant mock
SLACK_CALLS_ENABLED=false        # true=real Slack messages | false=log to terminal
TESTS_ENABLED=false              # true=runs mvn test after diff | false=skip

# ── AWS / LocalStack ──────────────────────────────────────────────────
AWS_ENDPOINT_URL=http://localhost:4566   # remove this line for real AWS
AWS_DEFAULT_REGION=us-east-1
AWS_ACCESS_KEY_ID=test
AWS_SECRET_ACCESS_KEY=test

# ── SQS ───────────────────────────────────────────────────────────────
SQS_QUEUE_URL=http://localhost:4566/000000000000/parp-queue
SQS_DLQ_URL=http://localhost:4566/000000000000/parp-dlq
SQS_VISIBILITY_TIMEOUT=1800      # 30 min (matches pipeline max runtime)

# ── DynamoDB ──────────────────────────────────────────────────────────
DYNAMODB_JOBS_TABLE=parp_jobs
DYNAMODB_SIGNALS_TABLE=parp_signals

# ── LLM ───────────────────────────────────────────────────────────────
BEDROCK_MODE=anthropic           # anthropic | bedrock | ollama
ANTHROPIC_API_KEY=sk-ant-...
LLM_HAIKU_MODEL=claude-haiku-4-5
LLM_SONNET_MODEL=claude-sonnet-4-6
OLLAMA_BASE_URL=http://localhost:11434   # zero-cost alternative
OLLAMA_MODEL=codellama:13b

# ── Embeddings / Vector store ─────────────────────────────────────────
EMBEDDING_MODE=local             # local=FAISS | pinecone=production
FAISS_INDEX_PATH=/tmp/parp-index
PINECONE_API_KEY=
PINECONE_INDEX_NAME=parp-codebase

# ── Slack ─────────────────────────────────────────────────────────────
SLACK_BOT_TOKEN=xoxb-...
SLACK_APP_TOKEN=xapp-...         # socket mode token (local only)
SLACK_SOCKET_MODE=true
SLACK_SIGNING_SECRET=...
SLACK_CHANNEL_RELIABILITY=#checkout-reliability
SLACK_CHANNEL_PRS=#checkout-prs

# ── GitHub ────────────────────────────────────────────────────────────
GITHUB_TOKEN=ghp_...
GITHUB_ORG=your-github-username
GITHUB_REPO_ORDER_SERVICE=order-service
GITHUB_WEBHOOK_SECRET=local-webhook-secret
DEFAULT_GITHUB_REVIEWER=your-github-username

# ── Jira ──────────────────────────────────────────────────────────────
JIRA_BASE_URL=https://yourname.atlassian.net
JIRA_API_TOKEN=...
JIRA_USER_EMAIL=you@example.com
JIRA_PROJECT_KEY=CHECKOUT

# ── Pipeline limits ───────────────────────────────────────────────────
MAX_DIFF_LINES=200
TEST_RUNNER_TIMEOUT_SECS=600     # 10 minutes
PLAN_APPROVAL_TIMEOUT_HOURS=24
MAX_SELF_CORRECTION_RETRIES=2
```

---

## Tests

```bash
# Unit tests — zero mocks, pure Python/numpy, milliseconds
pytest tests/unit/ -v

# Integration tests — needs LocalStack running
pytest tests/integration/ -v -m integration

# Single scenario
pytest tests/integration/test_e2e_pipeline.py -k n_plus_one -v -m integration

# With real LLM
LLM_CALLS_ENABLED=true pytest tests/integration/test_e2e_pipeline.py -k n_plus_one -v -m integration -s
```

The unit tests for `AnomalyDetector` (`tests/unit/detectors/test_anomaly_detector.py`) are worth reading first — zero mocks, just floats in and `Anomaly` objects out.

---

## Project Structure

```
parp/
├── main.py                     ← entry: asyncio.gather(uvicorn, sqs_consumer)
├── config.py                   ← pydantic-settings (reads .env.local, type-safe)
├── constants.py                ← all magic numbers in one place
├── exceptions.py               ← ParpError hierarchy (one class per stage)
├── api/routes/                 ← FastAPI routes (admin, slack callbacks, github webhooks)
├── workers/                    ← SQS consumer + pipeline message router
├── pipeline/                   ← stage0 through stage5, one file per stage
├── context/                    ← Stage 1 internals (static docs, AST, RAG)
├── collectors/                 ← Datadog Metrics + DBM API pollers
├── detectors/                  ← numpy anomaly detection (pure Python, no I/O)
├── generators/                 ← ticket body generation (Claude Haiku)
├── integrations/               ← one file per external system
└── models/                     ← Pydantic models (JobRecord, SignalRecord)

tests/
├── unit/                       ← zero mocks, milliseconds
└── integration/                ← LocalStack required; Jira/LLM flag-controlled
```

---

## Design Decisions

**One SQS queue, message-type routing** — simpler for an MVP. Split into separate queues only when visibility timeout or scaling requirements genuinely differ.

**Lazy git clone** — PARP never clones at startup. It clones on the first job for a service and `git pull`s on every subsequent job. A startup clone would be stale by the time the first job runs.

**`asyncio.to_thread()` for all blocking libraries** — PyGithub, FAISS, tree-sitter, subprocess, and git are all synchronous. Calling them on the event loop would freeze uvicorn. Every sync call goes through `asyncio.to_thread()`. Java equivalent: `CompletableFuture.supplyAsync()`.

**APM traces as the primary context source** — Datadog APM provides exact class and method names. Without APM: Claude guesses and tree-sitter may miss. With APM: `"InventoryRepository.findById called 5×"` → tree-sitter finds the exact node.

**No auto-merge** — engineers always review and merge PRs manually. Hard product requirement.

---

## Troubleshooting

**"SSM load failed — using local defaults"**
LocalStack isn't ready yet.
```bash
docker compose ps localstack
curl http://localhost:4566/_localstack/health
# If healthy but init script didn't run:
docker compose exec localstack bash /etc/localstack/init/ready.d/init-aws.sh
```

**Stage 4: "Target repo not found at /tmp/parp-repos/order-service"**
PARP clones on first run. Check `GITHUB_TOKEN` has `repo` scope and the repo exists under `GITHUB_ORG`. Verify the `repo_url` in SSM:
```bash
aws --endpoint-url=http://localhost:4566 ssm get-parameter --name /parp/config/services
```

**Stage 5: "git push failed"**
The GitHub repo must exist under your account and your token must have write access. Test:
```bash
git clone https://YOUR_TOKEN@github.com/YOUR_ORG/order-service.git /tmp/test-clone
```

**Slack messages not appearing**
Set `SLACK_CALLS_ENABLED=true` and verify `SLACK_BOT_TOKEN` / `SLACK_APP_TOKEN` are valid. The pipeline still completes when Slack fails — check logs for `stage3.slack_skipped`.

**LLM calls failing**
```bash
curl https://api.anthropic.com/v1/messages \
  -H "x-api-key: $ANTHROPIC_API_KEY" \
  -H "anthropic-version: 2023-06-01" \
  -H "content-type: application/json" \
  -d '{"model":"claude-haiku-4-5","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}'
```

---

## Security

`.env.local` is in `.gitignore` and will never be committed. The `.env.example` template contains no real credentials and is safe to push as-is.

---

*PARP — Proactive Application Reliability Pipeline | Python 3.12 · FastAPI · Claude Sonnet · asyncio*
