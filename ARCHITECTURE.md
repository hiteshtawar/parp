# PARP — Architecture Reference

> *Every system produces more observability data than any team has the attention to act on.*
> *PARP exists to close that gap — systematically surfacing what matters, and driving it to a fix.*
> *This is the "Fix the Basics" charter, automated.*

**Version:** 1.0 | **Stack:** Python 3.12 · FastAPI · Java 21 · Spring Boot 3 · AWS

---

## Table of Contents

1. [Production Cloud Architecture](#1-production-cloud-architecture)
2. [Component Details](#2-component-details)
   - [observability-triage](#21-observability-triage--part-1)
   - [story-execution](#22-story-execution--part-2)
   - [shared](#23-shared-internal-library)
   - [services/order-service](#24-servicesorder-service--target)
3. [Codebase Indexing & Freshness](#3-codebase-indexing--freshness)
4. [How PARP Optimizes the Order Service](#4-how-parp-optimizes-the-order-service)
5. [Local Testing — Zero Infrastructure Cost](#5-local-testing--zero-infrastructure-cost)
6. [AWS Deploy Readiness](#6-aws-deploy-readiness)

---

## 1. Production Cloud Architecture

```
╔══════════════════════════════════════════════════════════════════════════════════════════╗
║                                  EXTERNAL TRIGGERS                                       ║
╠══════════════════════════════════════════════════════════════════════════════════════════╣
║                                                                                          ║
║   ┌─────────────────┐       ┌──────────────────────┐       ┌────────────────────────┐   ║
║   │  Datadog        │       │  Slack               │       │  GitHub                │   ║
║   │  Metrics API    │       │  Interactive msgs    │       │  PR merge/close        │   ║
║   │  (read-only)    │       │  Button callbacks    │       │  webhooks              │   ║
║   └────────┬────────┘       └──────────┬───────────┘       └──────────┬─────────────┘   ║
║            │ HTTPS (httpx)             │ HTTPS POST                    │ HTTPS POST       ║
║            │                          └──────────────┐  ┌─────────────┘                 ║
║            │                                         ▼  ▼                                ║
╚════════════│═════════════════════════════════════════════════════════════════════════════╝
             │
╔════════════│═══════════════════════════ AWS ════════════════════════════════════════════╗
║            │                                                                            ║
║            │         ┌──────────────────────────────────────────────────────────┐      ║
║            │         │  Application Load Balancer  (HTTPS :443)                 │      ║
║            │         │  Listeners: /slack/actions · /github/webhooks            │      ║
║            │         │             /jobs/* · /signals/poll · /health            │      ║
║            │         └───────────────────────────┬──────────────────────────────┘      ║
║            │                                     │ HTTP forward                         ║
║            │    ┌────────────────────────────────▼──────────────────────────────────┐  ║
║            │    │                     EC2  t3.medium                                │  ║
║            │    │                                                                   │  ║
║            │    │  ┌─────────────────────────────────────────────────────────────┐ │  ║
║            │    │  │  story-execution  (single Python process · one event loop)  │ │  ║
║            │    │  │                                                             │ │  ║
║            │    │  │   ┌──────────────────────┐   ┌──────────────────────────┐  │ │  ║
║            │    │  │   │  uvicorn (FastAPI)    │   │  SQS Consumer Worker     │  │ │  ║
║            │    │  │   │  Inbound HTTP from   │   │  Long-polls parp-queue   │  │ │  ║
║            │    │  │   │  ALB: webhooks +     │   │  Dispatches jobs to      │  │ │  ║
║            │    │  │   │  admin API           │   │  pipeline stages         │  │ │  ║
║            │    │  │   └──────────────────────┘   └──────────────────────────┘  │ │  ║
║            │    │  │          asyncio.gather() ── shared event loop              │ │  ║
║            │    │  │                                                             │ │  ║
║            │    │  │   Sequential pipeline stages (one coroutine per job):       │ │  ║
║            │    │  │   ├─ Stage 0  Classifier       Claude Haiku → Bedrock      │ │  ║
║            │    │  │   ├─ Stage 1  Context Builder   AST + RAG + static docs    │ │  ║
║            │    │  │   ├─ Stage 2  Plan Generator    Claude Sonnet → Bedrock    │ │  ║
║            │    │  │   ├─ Stage 3  Engineer Approval  Slack DM ← human gate     │ │  ║
║            │    │  │   ├─ Stage 4  Code Gen + Tests   Claude Sonnet → git apply │ │  ║
║            │    │  │   └─ Stage 5  PR Creator          GitHub API → PR open     │ │  ║
║            │    │  └─────────────────────────────────────────────────────────────┘ │  ║
║            │    │                                                                   │  ║
║            │    │  ┌─────────────────────────────────────────────────────────────┐ │  ║
║            │    │  │  observability-triage  (separate process · cron-triggered)  │ │  ║
║            │    │  │                                                             │ │  ║
║            │    │  │  EventBridge Scheduler ──► SQS POLL_METRICS ──► worker     │ │  ║
║            │    │  │                                                             │ │  ║
║            │    │  │  Datadog Poller  (httpx async, all services in parallel)   │ │  ║
║            │    │  │       ↓                                                     │ │  ║
║            │    │  │  Anomaly Detector  (numpy rolling baseline + delta%)       │ │  ║
║            │    │  │       ↓                                                     │ │  ║
║            │    │  │  Fingerprint Dedup  (DynamoDB conditional write)           │ │  ║
║            │    │  │       ↓                                                     │ │  ║
║            │    │  │  Ticket Generator  (Claude Haiku → structured Jira body)   │ │  ║
║            │    │  │       ↓                                                     │ │  ║
║            │    │  │  Jira API  (create ticket in CHECKOUT project)             │ │  ║
║            │    │  │       ↓                                                     │ │  ║
║            │    │  │  Slack Notifier  (interactive msg: Execute/Backlog/Delete) │ │  ║
║            │    │  │       ↓ on Execute                                          │ │  ║
║            │    │  │  SQS  EXECUTE_TICKET msg ──► story-execution pipeline      │ │  ║
║            │    │  └─────────────────────────────────────────────────────────────┘ │  ║
║            │    └───────────────────────────────────────────────────────────────────┘  ║
║            │                                                                            ║
║   ┌────────┴──────────────────────────────────────────────────────────────────────┐    ║
║   │  AWS Managed Services                                                          │    ║
║   │                                                                                │    ║
║   │  ┌──────────────────────┐  ┌───────────────────────┐  ┌──────────────────┐   │    ║
║   │  │  SQS                 │  │  DynamoDB              │  │  Amazon Bedrock  │   │    ║
║   │  │                      │  │                        │  │                  │   │    ║
║   │  │  parp-queue          │  │  parp_jobs             │  │  Claude Haiku    │   │    ║
║   │  │  ├ visibility: 30min │  │  ├ PK: job_id          │  │  Claude Sonnet   │   │    ║
║   │  │  └ max receive: 3    │  │  ├ GSI: jira_ticket_id │  │  Titan Embed v2  │   │    ║
║   │  │                      │  │  └ GSI: fingerprint    │  │                  │   │    ║
║   │  │  parp-dlq            │  │                        │  └──────────────────┘   │    ║
║   │  │  └ Slack alert on    │  │  parp_signals          │                         │    ║
║   │  │    DLQ delivery      │  │  ├ PK: fingerprint     │  ┌──────────────────┐   │    ║
║   │  │                      │  │  ├ GSI: status+date    │  │  EventBridge     │   │    ║
║   │  └──────────────────────┘  │  └ GSI: jira_ticket_id │  │  Scheduler       │   │    ║
║   │                            └───────────────────────┘  │  Daily 09:00     │   │    ║
║   │  ┌──────────────────────┐  ┌───────────────────────┐  │  → POLL_METRICS  │   │    ║
║   │  │  Secrets Manager     │  │  SSM Parameter Store   │  │  → REINDEX_DELTA │   │    ║
║   │  │                      │  │                        │  └──────────────────┘   │    ║
║   │  │  parp/datadog-key    │  │  /parp/config/         │                         │    ║
║   │  │  parp/slack-token    │  │    services            │                         │    ║
║   │  │  parp/github-token   │  │    thresholds          │                         │    ║
║   │  │  parp/jira-token     │  │    slack-user-ids      │                         │    ║
║   │  │  parp/anthropic-key  │  │    endpoints           │                         │    ║
║   │  └──────────────────────┘  └───────────────────────┘                         │    ║
║   └────────────────────────────────────────────────────────────────────────────────┘    ║
║                                                                                          ║
╚══════════════════════════════════════════════════════════════════════════════════════════╝

╔══════════════════════════════════════════════════════════════════════════════════════════╗
║                         EXTERNAL SERVICES  (outside AWS VPC)                            ║
║                                                                                          ║
║  ┌───────────────┐  ┌─────────────────┐  ┌─────────────────┐  ┌──────────────────────┐ ║
║  │  Jira Cloud   │  │  Pinecone       │  │  Slack          │  │  GitHub              │ ║
║  │               │  │  (prod vector   │  │  Workspace      │  │  checkout/** repos   │ ║
║  │  CHECKOUT     │  │   store)        │  │                 │  │                      │ ║
║  │  project      │  │  Serverless     │  │  #checkout-     │  │  PR create           │ ║
║  │  Ticket CRUD  │  │  1536-dim       │  │  reliability    │  │  Branch push         │ ║
║  │  Status sync  │  │  Filtered by    │  │  #checkout-prs  │  │  Merge webhook       │ ║
║  │               │  │  service name   │  │  #parp-alerts   │  │  Repo clone/diff     │ ║
║  └───────────────┘  └─────────────────┘  └─────────────────┘  └──────────────────────┘ ║
╚══════════════════════════════════════════════════════════════════════════════════════════╝

╔══════════════════════════════════════════════════════════════════════════════════════════╗
║                    TARGET SERVICES  (what PARP reads and improves)                       ║
║                                                                                          ║
║  ┌────────────────────────────────────────────────────────────────────────────────────┐ ║
║  │  services/order-service   (Java 21 · Spring Boot 3 · JPA · PostgreSQL)            │ ║
║  │                                                                                    │ ║
║  │  EC2 / ECS ──► RDS PostgreSQL ──► Micrometer metrics ──► Datadog StatsD agent     │ ║
║  │                                                                                    │ ║
║  │  PARP story-execution:                                                             │ ║
║  │    Dev  → mounts repo as Docker volume for local AST analysis                     │ ║
║  │    Prod → clones via GitHub API into /tmp/, analyses, then deletes                 │ ║
║  │    Generates PRs · assigns reviewer · tracks merge via webhook                    │ ║
║  └────────────────────────────────────────────────────────────────────────────────────┘ ║
╚══════════════════════════════════════════════════════════════════════════════════════════╝
```

---

## 2. Component Details

### 2.1 `observability-triage` — Part 1

**Role:** Runs on a daily cron. Detects anomalies in Datadog metrics, deduplicates signals, creates Jira tickets, and routes them to leadership via Slack for prioritization. On Execute approval, enqueues a job for Part 2.

**Trigger path:**
```
EventBridge Scheduler (09:00 daily)
  └─► SQS: POLL_METRICS message
        └─► triage_worker.py
              ├─ collectors/datadog_poller.py   — async gather() across all services + metrics
              ├─ detectors/anomaly_detector.py  — numpy rolling baseline, delta%, severity
              ├─ dedup/fingerprint.py           — SHA-256 hash, DynamoDB conditional write
              ├─ collectors/apm_poller.py       — Datadog APM → exact span names, repeated calls, SQL evidence
              ├─ tickets/ticket_generator.py    — Claude Haiku → structured Jira ticket body (APM gives exact method names)
              ├─ Jira REST API                  — creates ticket in DRAFT state
              └─ notifiers/slack_notifier.py    — interactive Slack msg to #checkout-reliability
```

**Anomaly thresholds (configurable in SSM):**

| Signal | Trigger | Severity |
|---|---|---|
| p99 Latency spike | delta > 20% vs 7-day baseline | HIGH if >50%, MEDIUM if 20–50% |
| p99 Latency trend | linear slope > 5%/day over 7 days | MEDIUM |
| 5xx Rate | delta > 15% | HIGH |
| 4xx Rate | delta > 25% | MEDIUM |
| Throughput drop | delta < −30% | HIGH |

**Deduplication logic:**

```
fingerprint = SHA-256(service + sorted_metric_types + endpoint)[:16]

Existing status → Action
─────────────────────────────────────────────────────────
No record       → proceed to ticket creation
ACTIVE          → skip (ticket already open)
IN_EXECUTION    → skip (Part 2 currently fixing it)
BACKLOGGED      → skip, update ticket with latest metric values
DELETED         → suppress for 14 days, then allow
RESOLVED        → allow (issue may have recurred)
```

**Slack leadership message — three actions:**
- **Execute Now** → updates DynamoDB status to `IN_EXECUTION`, publishes `EXECUTE_TICKET` to `parp-queue`
- **Move to Backlog** → updates status to `BACKLOGGED`, moves Jira ticket to backlog
- **Delete** → updates status to `DELETED`, closes Jira ticket, starts 14-day suppression window

---

### 2.2 `story-execution` — Part 2

**Role:** Accepts any well-scoped Jira ticket (from Part 1 or manually queued by an engineer) and drives it through a five-stage pipeline to a merged GitHub PR. Engineers control two hard gates: plan approval and PR merge.

**Entry point:** `api/main.py`
```python
async def main():
    app = create_app()          # FastAPI: webhooks + admin API
    consumer = SQSConsumer()    # Long-poll loop: Part 1 + Part 2 dispatch
    await asyncio.gather(
        uvicorn.Server(config).serve(),
        consumer.start(),
    )
```

**Pipeline stages:**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  Stage 0 — Classifier  (Claude Haiku)                                       │
│  Human-queued tickets only. Part 1 tickets are pre-qualified.               │
│  Scores: single-service scope · explicit AC · <200 lines · no DB migration  │
│          existing test coverage · eligible ticket type                      │
│  SKIP → DynamoDB status=SKIPPED, Slack DM to submitter with reason          │
├─────────────────────────────────────────────────────────────────────────────┤
│  Stage 1 — Context Builder  (three layers + APM evidence)                  │
│                                                                             │
│  L1 Static   ARCHITECTURE.md, OpenAPI specs, contribution guide             │
│              ~5k tokens — always injected                                   │
│                                                                             │
│  L2 AST      APM-first 4-attempt strategy (stops at first success):        │
│              0: APM span names → tree-sitter  (primary)                    │
│              1: endpoint annotation → call graph walk  (fallback)          │
│              2: class hint from ticket investigation_area  (fallback)      │
│              3: RAG semantic fallback — Layer 3 carries context             │
│              4: broad service sweep — always returns something              │
│              Extracts: call graph (1 hop), associated tests, git log       │
│              ~20–40k tokens                                                  │
│                                                                             │
│  L3 RAG      Embed ticket + investigation_area + APM spans (Titan v2)      │
│              Query FAISS/Pinecone: top 3 similar closed PRs + runbooks     │
│              ~5–10k tokens                                                  │
│                                                                             │
│  APM         Fresh Datadog traces + historical DynamoDB signal (parallel)  │
│              Exact span names · repeated call counts · SQL evidence        │
│              ~2k tokens — richer snapshot than 9am triage fetch            │
│                                                                             │
│  Total: ~50k tokens — well within Claude Sonnet's 200k window             │
├─────────────────────────────────────────────────────────────────────────────┤
│  Stage 2 — Plan Generator  (Claude Sonnet)                                  │
│  Output: files to change · root cause hypothesis · fix approach             │
│          tests to add · rollback plan · confidence (HIGH/MEDIUM/LOW)        │
│  DynamoDB: status=PENDING_PLAN_APPROVAL                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│  Stage 3 — Engineer Plan Approval  (Slack DM — hard gate)                   │
│  Message: anomaly summary (if Part 1) · full plan · files + recent commits  │
│           confidence rating                                                  │
│  Approve → status=PLAN_APPROVED, SQS dispatch to Stage 4                   │
│  Reject  → status=SKIPPED, Jira comment                                     │
│  Modify  → modal collects feedback, plan regenerated once with feedback     │
│  Timeout → 24h → status=EXPIRED (resumable via admin API)                   │
├─────────────────────────────────────────────────────────────────────────────┤
│  Stage 4 — Code Generator + Test Runner  (Claude Sonnet)                    │
│  1. Clone/pull target service repo                                           │
│  2. Create branch: parp/{ticket_id}-{slug}                                  │
│  3. Sonnet call → unified diff                                               │
│  4. Validate diff is parseable                                               │
│  5. git apply                                                                │
│  6. git commit: [PARP] {ticket_id}: {title}                                 │
│  7. Run test suite (mvn test / pytest) — 10min timeout                       │
│  Self-correct: on failure, append stderr + failed tests → retry (max 2)     │
│  All retries exhausted → status=FAILED, Slack DM, Jira back to In Progress  │
├─────────────────────────────────────────────────────────────────────────────┤
│  Stage 5 — PR Creator + Merge Tracker                                       │
│  1. Push branch to GitHub origin                                             │
│  2. Open PR: title [PARP] {ticket_id}: {title}                              │
│             body: plan summary + metric data + test results + Jira link      │
│  3. Labels: parp-generated · checkout · {service} · {anomaly-type}          │
│  4. Request review from ticket assignee                                      │
│  5. Post to #checkout-prs: "PARP PR ready — {pr_url}"                       │
│  6. DynamoDB: status=PR_OPEN                                                 │
│                                                                             │
│  Post-merge (GitHub webhook → /github/webhooks):                            │
│  • status=MERGED or CLOSED_UNMERGED                                         │
│  • pr_was_modified flag (compare original diff vs final merge diff)         │
│  • Jira: transition to Done (MERGED) or comment (CLOSED_UNMERGED)           │
│  • parp_signals fingerprint: status=RESOLVED                                │
└─────────────────────────────────────────────────────────────────────────────┘
```

**DynamoDB `parp_jobs` — job status lifecycle:**
```
QUEUED → CLASSIFYING → CONTEXT_BUILDING → PENDING_PLAN_APPROVAL
       → PLAN_APPROVED → CODING → PR_OPEN → MERGED
                                           → CLOSED_UNMERGED
       → FAILED    (any stage — Slack DM, Jira back to In Progress)
       → SKIPPED   (classifier rejects or engineer rejects plan)
       → EXPIRED   (plan approval 24h timeout — resumable)
```

**FastAPI routes:**

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/jobs/enqueue` | Manually queue a Jira ticket ID into Part 2 |
| `GET` | `/jobs/{job_id}` | Check current job status + full DynamoDB record |
| `POST` | `/slack/actions` | Slack button/modal callback (plan approval, leadership actions) |
| `POST` | `/github/webhooks` | PR merge/close event + incremental index re-build |
| `POST` | `/signals/poll` | Manually trigger a Part 1 Datadog poll run (admin/testing) |
| `GET` | `/health` | Health check |

---

### 2.3 `shared` — Internal Library

An installable Python package (`pip install -e ./shared`) imported by both `observability-triage` and `story-execution`. Prevents client drift — one implementation of each integration, used everywhere.

| Module | Responsibility |
|---|---|
| `integrations/bedrock.py` | Switches between Bedrock SDK (prod) and Anthropic SDK (dev) based on `BEDROCK_MODE` env var. Both paths use the same interface — callers never know which backend is active. |
| `integrations/dynamodb.py` | Typed CRUD helpers for `parp_jobs` and `parp_signals`. Wraps `aioboto3`, handles conditional writes, GSI queries, TTL fields. |
| `integrations/sqs.py` | Async producer (`send_message`) and consumer helpers (visibility timeout extension, delete on success). |
| `integrations/slack.py` | `slack-bolt` async client, pre-wired for socket mode (dev) or HTTP mode (prod). |
| `integrations/github.py` | PyGithub wrapped in `asyncio.to_thread()` for async compatibility. PR creation, branch management, diff extraction. |
| `integrations/jira.py` | Jira REST API v3 async client via `httpx`. Ticket create, status transition, comment append. |
| `models/job.py` | `JobRecord` Pydantic model + `JobStatus` enum. Single source of truth for all DynamoDB field names. |
| `models/signal.py` | `SignalRecord` + `SignalStatus` enum. Fingerprint fields, metric values, suppression window. |
| `config.py` | `pydantic-settings` `Settings` object. Reads `.env.local` / env vars. Type-safe, validated at startup. |

---

### 2.4 `services/order-service` — Target

The checkout microservice PARP is built to analyze and improve. Written intentionally with common reliability issues so PARP has real problems to fix.

**Endpoints:**

| Method | Path | Description | Intentional Issue |
|---|---|---|---|
| `POST` | `/v1/orders` | Create a new order | N+1 query in inventory check loop |
| `GET` | `/v1/orders/{id}` | Fetch order by ID | No caching — DB hit on every call |
| `GET` | `/v1/orders` | List orders (paginated) | Missing index on `customer_id` |
| `PUT` | `/v1/orders/{id}/cancel` | Cancel an order | Synchronous blocking payment API call |
| `GET` | `/v1/orders/status/{status}` | Orders by status | Full table scan, no filter pushdown |
| `GET` | `/actuator/health` | Spring health check | — |
| `GET` | `/actuator/metrics` | Micrometer metrics | Exposed for Datadog scraping |

**Stack:** Java 21 · Spring Boot 3.3 · Spring Data JPA / Hibernate · PostgreSQL 15 · Flyway · Micrometer · JUnit 5 + Testcontainers · Maven

**Why Java:** Realistic for checkout systems at scale. tree-sitter supports Java for AST analysis. Test runner uses `mvn test` via `asyncio.create_subprocess_exec`. Claude Sonnet handles Java code generation without any special configuration.

---

## 3. Codebase Indexing & Freshness

PARP uses a **hybrid AST + vector index** for all codebase context assembled in Stage 1. The index updates itself within seconds of any merge — no separate batch pipeline needed.

### How the Index is Built

```
services/order-service/  (and any future service added to services/)
         │
         ▼  tree-sitter  —  function-level granularity (not fixed-size chunks)
         │
┌────────────────────────────────────────────────────────┐
│  Function chunk                                         │
│  ─────────────────────────────────────────────────     │
│  file_path:      src/main/java/.../OrderService.java    │
│  function_name:  createOrder                            │
│  service:        order-service                          │
│  commit_sha:     a3f9c21                                │
│  source_text:    public Order createOrder(...) { ... }  │
└──────────────────────────────┬─────────────────────────┘
                               │
                               ▼  Amazon Titan Embeddings v2  (1536 dimensions)
                               │
                    ┌──────────┴──────────┐
                    │ FAISS  (local/dev)  │  on-disk, zero cost, zero setup
                    │ Pinecone  (prod)    │  serverless, metadata-filtered by service
                    └─────────────────────┘
```

### How It Stays Current — Two Mechanisms

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  PRIMARY — webhook-triggered incremental re-index  (runs within seconds)    │
│                                                                             │
│  GitHub PR merge event                                                      │
│    └─► POST /github/webhooks  →  ALB  →  story-execution                   │
│         │                                                                   │
│         ├─ git diff --name-only {merge_commit_sha}                          │
│         │    → [OrderService.java, OrderRepository.java, ...]               │
│         │                                                                   │
│         └─ For each changed file:                                            │
│              1. Delete stale chunks keyed by file_path                      │
│              2. tree-sitter re-parse → fresh function chunks                │
│              3. Titan Embeddings v2 → upsert into FAISS / Pinecone         │
│                                                                             │
│  Typical PR: 5–20 files changed.  Time: seconds.                           │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│  SECONDARY — nightly safety net  (catches anything that bypassed PRs)      │
│                                                                             │
│  EventBridge cron  →  SQS REINDEX_DELTA  →  triage_worker                  │
│    └─ Same incremental logic over a 24h git diff window                     │
│       Catches: direct commits · force pushes · infra script changes        │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Design Decisions

| Decision | Why |
|---|---|
| **Upsert keyed by `file_path`** | Stale and fresh chunks for the same file can never coexist. Delete-before-insert is atomic per file. |
| **Function-level chunking, not fixed-size** | A 2000-line file is not one chunk. Each function is independently retrievable. Call graph context stays semantically precise. |
| **Re-index only changed files** | A typical merge touches 5–20 files. Re-embedding the full codebase on every merge is wasteful and slow. |
| **Context snapshot at job start** | If a file merges mid-execution (Stage 1 → Stage 4), the running job uses its Stage 1 snapshot. The next job picks up the fresh index. No mid-job consistency issues. |
| **Webhook + nightly, not nightly-only** | Nightly-only means up to 24h stale. Webhook-primary means at most minutes stale after any merge. Nightly is just a safety net. |

### Freshness Guarantees

| Scenario | Index Staleness |
|---|---|
| Normal PR merge | Updated within seconds |
| Webhook delivery failure (GitHub retries for 72h) | Updated within minutes |
| Webhook missed entirely | Updated by next nightly run (max 24h) |
| Direct push bypassing PR | Caught by nightly safety net (max 24h) |

---

## 4. How PARP Optimizes the Order Service

This is the core loop. PARP reads the Order Service codebase, analyzes Jira tickets describing reliability issues, and generates PRs that fix the underlying code.

### End-to-End Example — N+1 Query Fix

**Step 1 — Ticket queued** (by engineer or from Part 1 detecting a p99 spike):
```
CHECKOUT-042: POST /v1/orders p99 latency up 38% — N+1 query in inventory check

Acceptance Criteria: POST /v1/orders p99 returns to <80ms sustained over 48h.
Investigation area:  OrderService.createOrder() → InventoryRepository calls in loop.
```

**Step 2 — Stage 0:** Classifier scores the ticket:
- Single service scope ✅
- Explicit, testable AC ✅
- Estimated <200 lines ✅
- No DB schema migration ✅
- Test coverage exists for `OrderService` ✅
- Result: **ELIGIBLE**

**Step 3 — Stage 1:** Context Builder assembles:
- L1: `ARCHITECTURE.md`, Order Service OpenAPI spec, contribution guide
- L2: tree-sitter parses `OrderService.java` → extracts `createOrder()` call graph → pulls `InventoryRepository.java`, `OrderServiceTest.java`, last 10 commits on these files
- L3: RAG finds top match from closed PRs: *"batch inventory check refactor"* (3 months ago, merged as-is)

**Step 4 — Stage 2:** Claude Sonnet generates the plan:
```
Root cause hypothesis:
  createOrder() calls inventoryRepository.findById(item.productId) inside a
  for-loop over order line items. Each call is a separate DB round trip.
  With a 5-item order, that's 5 sequential queries where 1 would do.

Fix approach:
  Collect all productIds upfront, call inventoryRepository.findAllById(productIds)
  once, build a Map<UUID, Inventory> for O(1) lookup inside the loop.
  Change is confined to OrderService.java lines 87–103.

Tests to add:
  OrderServiceTest.createOrder_bulkInventoryCheck_singleQuery()
  Verify via Mockito that findAllById() is called exactly once, not N times.

Rollback plan:
  Revert the branch. No DB migration — pure application code change.

Confidence: HIGH
  Similar pattern fixed successfully 3 months ago (ref: PR #847).
```

**Step 5 — Stage 3:** Slack DM sent to assigned engineer. Engineer clicks **Approve**.

**Step 6 — Stage 4:** Claude Sonnet generates unified diff. `git apply` succeeds. `mvn test` passes on first attempt.

**Step 7 — Stage 5:** Branch `parp/CHECKOUT-042-n-plus-one-inventory` pushed. PR opened, assigned to engineer, posted to `#checkout-prs`.

**Step 8:** Engineer reviews, merges. DynamoDB: `MERGED`. Signal fingerprint: `RESOLVED`. Jira ticket: `Done`.

### Types of Optimizations PARP Can Drive

| Category | Example |
|---|---|
| Query optimization | N+1 → batch fetch, missing index, eager vs lazy loading |
| Caching | Add `@Cacheable` on high-traffic read endpoints |
| Async / non-blocking | Replace blocking `RestTemplate` with `WebClient` |
| Connection pool tuning | HikariCP settings in `application.yml` |
| Error handling | Proper exception mapping, retry with backoff |
| Test coverage | Add missing unit/integration tests for reliability paths |
| Dependency upgrades | Bump Spring Boot patch versions, fix CVEs |

---

## 5. Local Testing — Zero Infrastructure Cost

**Short answer: yes — infrastructure is free. LLM calls are near-zero cost.**

### Cost Breakdown

| Component | Local Solution | Cost |
|---|---|---|
| SQS | LocalStack Community (Docker) | **$0** |
| DynamoDB | LocalStack Community (Docker) | **$0** |
| Secrets Manager | LocalStack Community (Docker) | **$0** |
| SSM Parameter Store | LocalStack Community (Docker) | **$0** |
| EventBridge Scheduler | LocalStack Community (Docker) | **$0** |
| PostgreSQL | Docker image | **$0** |
| FAISS (vector store) | Local on-disk index | **$0** |
| Slack | Socket mode — free Slack app | **$0** |
| GitHub | Personal fork | **$0** |
| Jira | Cloud free tier (up to 10 users) | **$0** |
| Amazon Bedrock | **Not available locally** — see below | — |

**Bedrock exception:** LocalStack does not emulate Amazon Bedrock. In local dev, set `BEDROCK_MODE=anthropic` and the `shared/integrations/bedrock.py` wrapper transparently routes all LLM calls to the Anthropic API instead. Same models (`claude-haiku-4-5`, `claude-sonnet-4-6`), same interface, different SDK.

| LLM Usage | Approximate Cost Per Full Pipeline Run |
|---|---|
| Stage 0 Classifier (Haiku) | ~$0.001 |
| Stage 1 Context embedding (Titan) | Not available locally → skip or use sentence-transformers |
| Stage 2 Plan generation (Sonnet) | ~$0.05 |
| Stage 4 Code generation (Sonnet) | ~$0.05–$0.15 |
| **Total per run** | **~$0.10–$0.20** |

For development (a handful of runs per day), this is **dollars per week** at most.

### Want True Zero Cost — Even for LLM?

Use Ollama locally with a code-capable model:

```bash
# Install Ollama
brew install ollama

# Pull a code-capable model
ollama pull codellama:13b   # or mistral, deepseek-coder, etc.
```

Set `BEDROCK_MODE=ollama` in `.env.local`. The `bedrock.py` wrapper adds an Ollama backend that speaks the same interface. **Quality will be noticeably lower than Claude Sonnet** for code generation — expect more self-correction retries and occasional unparseable diffs. Good enough for testing the pipeline mechanics end-to-end without any API cost.

### Local Dev Architecture

```
docker-compose up -d          ← single command boots everything below

┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│  story-execution :8000    observability-triage (no port, cron)     │
│        │                         │                                  │
│        └──────────┬──────────────┘                                  │
│                   ▼                                                 │
│  LocalStack :4566   (free, Community edition)                       │
│  SQS · DynamoDB · Secrets Manager · SSM · EventBridge              │
│                                                                     │
│  PostgreSQL :5432    FAISS /tmp/parp-index/                        │
│  (Order Service DB)  (replaces Pinecone — zero cost)               │
│                                                                     │
│  services/order-service :8080                                       │
│  (mounted volume → PARP reads source for AST analysis)             │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘

Anthropic API  (replaces Bedrock — pennies per run)
Slack socket mode  ·  GitHub personal fork  ·  Jira free tier
```

---

## 6. AWS Deploy Readiness

The code is designed to switch from local to AWS by changing environment variables only. No code changes required.

### The Switch: Local → AWS

| Setting | Local (`.env.local`) | AWS Production |
|---|---|---|
| `AWS_ENDPOINT_URL` | `http://localhost:4566` | *(unset — boto3 uses real AWS)* |
| `AWS_ACCESS_KEY_ID` | `test` | EC2 IAM instance role *(no static key)* |
| `AWS_SECRET_ACCESS_KEY` | `test` | EC2 IAM instance role *(no static key)* |
| `BEDROCK_MODE` | `anthropic` | `bedrock` |
| `EMBEDDING_MODE` | `local` (FAISS) | `pinecone` |
| `SLACK_SOCKET_MODE` | `true` | `false` (HTTP via ALB) |
| `SQS_QUEUE_URL` | `http://localhost:4566/...` | `https://sqs.us-east-1.amazonaws.com/...` |

### AWS Infrastructure Checklist (Phase 5 — CDK)

```
Compute
  ☐ EC2 t3.medium (or ECS Fargate for horizontal scaling)
  ☐ IAM instance role: SQS · DynamoDB · Bedrock · Secrets Manager · SSM (least privilege)
  ☐ Security group: inbound 443 from ALB only, no direct internet access

Networking
  ☐ Application Load Balancer (HTTPS :443, ACM certificate)
  ☐ Target group → EC2 :8000
  ☐ Listener rules for /slack/actions · /github/webhooks · /jobs/* · /health

Queue & State
  ☐ SQS standard queue: parp-queue (visibility timeout 30min, max receive 3)
  ☐ SQS DLQ: parp-dlq (CloudWatch alarm → Slack on DLQ delivery)
  ☐ DynamoDB: parp_jobs table + GSIs + TTL enabled (90 days)
  ☐ DynamoDB: parp_signals table + GSIs + TTL enabled (30 days)

Secrets & Config
  ☐ Secrets Manager: parp/datadog-key · parp/slack-token · parp/github-token
                      parp/jira-token  (Bedrock uses IAM — no secret needed)
  ☐ SSM: /parp/config/services · /parp/config/thresholds · /parp/config/slack-user-ids

Scheduling
  ☐ EventBridge Scheduler: daily cron → POLL_METRICS to parp-queue
  ☐ EventBridge Scheduler: nightly cron → REINDEX_DELTA to parp-queue

Observability
  ☐ CloudWatch log groups: /parp/story-execution · /parp/observability-triage
  ☐ CloudWatch alarms: DLQ depth · EC2 CPU · Bedrock spend budget
  ☐ Bedrock spend alert: set monthly budget in AWS Billing
```

### Minimal Prod Cost Estimate

| Service | Usage | Monthly Cost |
|---|---|---|
| EC2 t3.medium | 1 instance, on-demand | ~$30 |
| ALB | 1 ALB, low traffic | ~$20 |
| DynamoDB | On-demand, light read/write | ~$1–5 |
| SQS | Standard queue, few thousand msgs/month | <$1 |
| Bedrock (Claude Haiku) | Ticket generation, classification | ~$1–5 |
| Bedrock (Claude Sonnet) | Plan + code generation (per ticket executed) | ~$2–10/ticket |
| Bedrock (Titan Embeddings) | Nightly re-index delta | ~$1–3 |
| Secrets Manager | 5 secrets, few API calls | <$1 |
| Pinecone Serverless | Free tier (1 index, up to 1GB) | **$0** |
| **Total fixed** | | **~$55/month** |
| **Total per ticket executed** | | **~$2–10/ticket** |

> Pinecone serverless free tier covers the full corpus of a 3-service checkout codebase (order + payment + inventory) with room to spare.

---

*PARP — Proactive Application Reliability Pipeline | Architecture Reference v1.0*
