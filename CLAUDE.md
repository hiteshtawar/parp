# PARP — Proactive Application Reliability Pipeline

## What This System Does
Every system produces more observability data than any team has the attention to act on.
PARP closes that gap — systematically surfacing what matters, and driving it to a fix.
This is the "Fix the Basics" charter, automated.

## Two Parts
**Part 1: Observability Triage Layer**
- Datadog metrics + APM traces → anomaly detection (numpy rolling average)
- DynamoDB fingerprint dedup → one ticket per active signal, no duplicates
- Claude Haiku → structured Jira ticket body (APM traces give exact method names)
- Slack interactive message to PM, EM, TL → Execute Now / Backlog / Delete

**Part 2: Story Execution Engine**
- Accepts anomaly jobs that cleared the leadership gate (Part 1 qualified them)
- 4 stages: Context Build → Plan → Engineer Approval → Code + PR
- Two hard human gates: plan approval before code, PR review before merge
- Never auto-merges. Ever.

---

## Architecture Decisions and Why

**ONE SQS queue (parp-queue), ONE consumer, routes by message type**
- why: simpler for MVP, no operational overhead of multiple queues
- message types: POLL_METRICS, EXECUTE_TICKET, REINDEX_DELTA
- split into two queues only when a real scaling reason exists

**ONE Python process, ONE event loop, TWO responsibilities**
- uvicorn (left ear): inbound HTTP — Slack callbacks, GitHub webhooks, admin API
- SQSConsumer (right ear): inbound SQS messages — all job dispatching
- both run via asyncio.gather() on the same event loop
- Java equivalent: SpringApplication.run() starting Tomcat + @SqsListener together

**git clone is LAZY — never at startup**
- why: no job is running at boot, clone would be stale by first job
- pattern: clone on first job for that service, git pull on every subsequent job
- cached in-memory: _cloned dict tracks which services have been cloned

**asyncio.gather() only when steps are truly independent**
- gather() = run in parallel (like CompletableFuture.allOf() in Java)
- sequential = when each step needs the previous result
- wrong gather() usage is a bug, not a style issue

**All sync libraries go through asyncio.to_thread()**
- why: a blocking call on the event loop freezes uvicorn AND the SQS consumer
- Java equivalent: CompletableFuture.supplyAsync() for offloading to thread pool
- libs that need this: PyGithub, faiss-cpu, subprocess, py-tree-sitter (large files)
- libs that are natively async: aioboto3, httpx, slack-bolt, pinecone-client

**APM traces are the PRIMARY context source for AST retrieval**
- why: Datadog APM gives exact class + method names, no guessing needed
- without APM: Claude Haiku guesses method names → tree-sitter might miss
- with APM: "InventoryRepository.findById called 5×" → tree-sitter finds it exactly

**Python over Java for the pipeline**
- LLM ecosystem is Python-first: aioboto3, FAISS, tree-sitter, LangChain, Pinecone
- Java Bedrock SDK lags 2-3 versions behind
- No Java equivalent of FAISS
- Every LLM tutorial, cookbook, and example is Python first
- Java is right for order-service (business logic); Python is right for PARP (AI pipeline)

---

## Full Flow

### Startup
```
boto3 (sync, before event loop):
  load SSM /parp/config/services    → service_config dict (repo_url, local_path, test_cmd, language)
  load SSM /parp/config/thresholds  → anomaly threshold config
  load SSM /parp/config/slack-users → pm_id, em_id, tl_id

faiss-cpu:
  load FAISS index from /tmp/parp-index/   → loaded once, reused by all jobs

asyncio.run(main()):
  asyncio.gather(
    uvicorn.Server(config).serve(),   ← left ear: HTTP
    SQSConsumer().start()             ← right ear: SQS
  )
  NO git clone here. NO repo setup here.
```

### SQS Consumer Loop
```
Library: aioboto3
Class:   SQSConsumer

while True:
  messages = await aioboto3.sqs.receive_message(WaitTimeSeconds=20)
  # long-poll: event loop FREE during 20s wait
  # uvicorn handles any incoming webhooks meanwhile

  match message.type:
    POLL_METRICS    → await ObservabilityTriageWorker().run()
    EXECUTE_TICKET  → await StoryExecutionPipeline().run(message)
    REINDEX_DELTA   → await CodebaseIndexer().update(message)

  await aioboto3.sqs.delete_message()
  # only deleted on success — crash before this = message redelivered automatically
```

### Part 1: Observability Triage Worker
```
Trigger: POLL_METRICS message from EventBridge Scheduler (9am daily)

STEP 1: fetch all metrics in parallel
  Library: httpx + asyncio.gather()
  metrics = await asyncio.gather(
    fetch(datadog_api, p99_latency,  service, 7d),
    fetch(datadog_api, 5xx_rate,     service, 7d),
    fetch(datadog_api, 4xx_rate,     service, 7d),
    fetch(datadog_api, throughput,   service, 7d)
  )
  # all 4 fetched simultaneously — total wait = slowest call, not sum

STEP 2: anomaly detection
  Library: numpy (CPU, sync, no await)
  baseline  = np.mean(timeseries[25:168])   # days 2-7
  current   = np.mean(timeseries[0:24])     # last 24h
  delta_pct = (current - baseline) / baseline * 100
  → p99 up 38% → FLAGGED, severity=HIGH

STEP 3: fingerprint dedup
  Library: aioboto3 → DynamoDB (consistent read)
  fingerprint = sha256(f"{service}:{metric_type}:{endpoint}")[:16]
  existing    = await aioboto3.dynamodb.get_item(fingerprint, ConsistentRead=True)

  match existing.status:
    None         → proceed ✅
    ACTIVE       → skip (already tracked)
    IN_EXECUTION → skip (being fixed by Part 2)
    BACKLOGGED   → skip, update metric values only
    DELETED      → skip for 14 days (suppression window)
    RESOLVED     → proceed ✅ (issue may have recurred)

STEP 4: fetch APM traces
  Library: httpx → Datadog APM API
  traces = await httpx.get(
    datadog_apm_api,
    service=service, endpoint=endpoint,
    min_duration=500, limit=5, window="24h"
  )
  → exact span names: "OrderService.generateOrder"
  → repeated calls:   "InventoryRepository.findById × 5"
  → SQL evidence:     "SELECT * FROM inventory WHERE product_id = ?"
  → stored in DynamoDB signal record for Stage 1 to reuse

STEP 5: generate Jira ticket body
  Library: aioboto3 → Bedrock (Claude Haiku — cheap, fast)
  await bedrock.invoke(
    model  = claude-haiku-4-5,
    system = "Senior checkout engineer. Return JSON only.",
    user   = anomaly_data + apm_traces + ARCHITECTURE.md content
  )
  → title, description, investigation_area, acceptance_criteria, labels
  # APM traces mean Haiku knows exact method names — no guessing

STEP 6: create Jira ticket + write fingerprint (parallel, independent)
  await asyncio.gather(
    httpx.post(jira_api, ticket_body),
    aioboto3.dynamodb.put_item(parp_signals, fingerprint_record)
  )

STEP 7: notify leadership
  Library: slack-bolt (async)
  await slack_bolt.chat_postMessage(
    channel = "#checkout-reliability",
    blocks  = [anomaly_summary, apm_evidence, proposed_ticket,
               datadog_trace_links, Execute/Backlog/Delete buttons]
  )
  also DMs pm_id, em_id, tl_id from SSM config

  WORKER DONE. Waiting for human. Zero resources consumed.
```

### Leadership Clicks "Execute Now"
```
Slack → POST /slack/actions → ALB → EC2:8000
  → uvicorn wakes up (LEFT EAR)
  → FastAPI /slack/actions handler

Library: slack-bolt, aioboto3, httpx

await asyncio.gather(               # all independent
  dynamodb.update(parp_signals, status=IN_EXECUTION),
  httpx.post(jira_api, move_to_sprint),
  sqs.send_message({
    type:           "EXECUTE_TICKET",
    job_id:         uuid4(),
    jira_ticket_id: "CHECKOUT-042",
    source:         "OBSERVABILITY",
    stage:          "CLASSIFY"
  })
)
FastAPI returns HTTP 200 to Slack immediately (Slack requires < 3s)
```

### Part 2: Story Execution Pipeline
```
Trigger: PIPEGATE_RESUME stage=context (after leadership gate approved)
  → SQSConsumer routes to pipeline_runner.dispatch(message)
  → pipegate reads stage from message → resumes from correct stage
  → all state persisted to pipegate_jobs between stages
  → crash and restart = resumes from last known good state
  → no classify stage — triage already qualified the anomaly
```

### Stage 1: Context Builder
```
Class:   ContextBuilder
Library: httpx, aioboto3, py-tree-sitter, faiss-cpu, subprocess,
         asyncio.to_thread (bridges all sync libs to event loop)

INPUT RESOLUTION (SSM already loaded at startup — no network call):
  service_name = ticket.labels["order-service"]
  config       = service_config["order-service"]
  local_path   = "/tmp/parp-repos/order-service"
  test_cmd     = "mvn test"
  language     = "java"

REPO SYNC (lazy — only clones first time, pulls after):
  if not os.path.exists(local_path):
    await asyncio.to_thread(subprocess.run, ["git", "clone", repo_url, local_path])
  else:
    await asyncio.to_thread(subprocess.run, ["git", "pull"], cwd=local_path)
  # asyncio.to_thread: git is sync/blocking — must offload to thread pool
  # event loop stays FREE during clone/pull

LAYER 1 — Static Context (~5k tokens, always injected):
  Library: Python built-in open() — no await, instant, local disk
  static_docs = (
    open(f"{local_path}/ARCHITECTURE.md").read()   +
    open(f"{local_path}/openapi-spec.yaml").read() +
    open(f"{local_path}/CONTRIBUTING.md").read()
  )

LAYER 2 — AST Structural Retrieval:

  Fetch APM + historical signal in parallel (independent):
  fresh_traces, historical = await asyncio.gather(
    httpx.get(datadog_apm_api, service, endpoint, window="24h"),
    aioboto3.dynamodb.get_item(parp_signals, fingerprint_hash)
  )
  merged_evidence = merge(fresh_traces, historical)
  # fresh traces richer than 9am snapshot — hours of additional evidence

  4-ATTEMPT AST STRATEGY (stops at first success):

  Attempt 0 — APM trace names → tree-sitter (PRIMARY):
    if merged_evidence.slow_spans:
      method_names = ["OrderService.generateOrder",
                      "InventoryRepository.findById"]
      # tree-sitter: CPU work, sync, no await needed
      parser = Parser()
      parser.set_language(Java)   ← language from SSM config
      for method in method_names:
        tree  = parser.parse(open(service_java_file).read())
        nodes = find_method_node(tree, method.name)
        → exact line ranges + callers + callees
      git_log = await asyncio.to_thread(
        subprocess.run,
        ["git", "log", "--oneline", "-10", "OrderService.java"],
        cwd=local_path
      )
      if nodes found → ast_chunks = nodes + git_log ✅ skip 1,2,3,4

  Attempt 1 — Endpoint annotation → tree-sitter (FALLBACK):
    search all controller files for @PostMapping("/v1/orders")
    walk call graph: controller → service → repository
    → finds generateOrder() without knowing the name
    if found → ast_chunks ✅ skip 2,3,4

  Attempt 2 — Class hint from Haiku (FALLBACK):
    class_hint = ticket.investigation_area  → "OrderService"
    search .java files for matching class name
    extract all public methods from matching classes
    if found → ast_chunks ✅ skip 3,4

  Attempt 3 — RAG semantic fallback (FALLBACK):
    skip tree-sitter entirely
    go to Layer 3 — semantic search catches what AST missed
    ast_chunks = []   Layer 3 carries the context

  Attempt 4 — Broad service sweep (LAST RESORT):
    scan entire service_layer_path from SSM config
    extract all public method signatures
    always returns something — pipeline never stalls

LAYER 3 — Semantic RAG (~8k tokens):
  Library: aioboto3 → Bedrock (Titan Embeddings v2)
           faiss-cpu (dev) / pinecone-client (prod)

  query     = f"{ticket.title} {ticket.investigation_area} {merged_evidence.slow_spans}"
  embedding = await aioboto3.bedrock.invoke("amazon.titan-embed-text-v2", query)
  # await: Bedrock network call — yields to event loop

  similar_prs = await asyncio.to_thread(
    faiss_index.search, embedding, top_k=3,
    filter={"service": service_name}
  )
  # asyncio.to_thread: FAISS is sync — must offload to thread pool
  → PR #847, PR #612, runbook entry

FINAL ASSEMBLY:
  assembled_context = {
    layer1: static_docs,           ~5k  tokens
    layer2: ast_chunks + git_log,  ~35k tokens
    layer3: similar_prs,           ~8k  tokens
    apm:    merged_evidence         ~2k  tokens
  }
  → ~50k tokens total, well within Claude Sonnet 200k window
```

### Stage 2: Plan Generator
```
Class:   PlanGenerator
Library: aioboto3 → Bedrock (Claude Sonnet — quality matters here)
         Sequential — single LLM call, needs full context first

await bedrock.invoke(
  model  = claude-sonnet-4-6,
  system = "Senior checkout engineer. Write a plan only. No code.",
  user   = assembled_context + ticket + merged_evidence
)
→ root_cause, files_to_change, fix_approach,
  tests_to_add, rollback_plan, confidence (HIGH/MEDIUM/LOW)

await dynamodb.update(status=PENDING_PLAN_APPROVAL, plan=generated_plan)
```

### Stage 3: Engineer Plan Approval (Hard Gate)
```
Class:   PlanApprovalHandler
Library: slack-bolt (async), aioboto3

await slack_bolt.chat_postMessage(
  user   = ticket.assignee_slack_id,
  blocks = [anomaly_summary, apm_evidence, full_plan,
            git_log_summary, confidence_badge,
            Approve/Reject/Modify buttons]
)

PIPELINE SUSPENDS — job sits in DynamoDB: PENDING_PLAN_APPROVAL
  no coroutine running, no thread consumed, zero cost while waiting

On Approve (Slack → POST /slack/actions → uvicorn LEFT EAR):
  await asyncio.gather(
    dynamodb.update(status=PLAN_APPROVED, approved_by, approved_at),
    sqs.send_message({type: EXECUTE_TICKET, stage: CODE_GEN})
    # re-enqueues into SAME parp-queue
    # SQSConsumer picks it up, resumes at Stage 4
  )

On Reject:
  await asyncio.gather(
    dynamodb.update(status=SKIPPED),
    httpx.post(jira_api, add_comment, "Plan rejected by engineer")
  )
  pipeline ends

On Modify:
  Slack modal → engineer types feedback
  dynamodb.update(plan_feedback=feedback)
  sqs.send_message({stage: REPLAN})
  → resumes at Stage 2 with feedback appended to prompt
  → one regeneration allowed → back to Stage 3

Timeout 24h:
  background asyncio task scans DynamoDB for stale PENDING_PLAN_APPROVAL
  dynamodb.update(status=EXPIRED)
  slack DM reminder sent
  resumable via POST /jobs/{job_id}/resume admin API
```

### Stage 4: Code Generator + Test Runner
```
Class:   CodeGenerator
Library: aioboto3 → Bedrock (Claude Sonnet)
         asyncio.to_thread + subprocess → git, mvn test
         Sequential — each step depends on previous

await dynamodb.update(status=CODING)

1. git pull latest
   await asyncio.to_thread(subprocess.run, ["git", "pull"], cwd=local_path)

2. create branch
   await asyncio.to_thread(subprocess.run,
     ["git", "checkout", "-b", f"parp/{ticket_id}-{slug}"], cwd=local_path)

3. generate diff
   await bedrock.invoke(
     model  = claude-sonnet-4-6,
     system = "Produce a unified diff only. No explanation. No markdown.",
     user   = assembled_context + approved_plan + merged_evidence
   )

4. validate diff (CPU, no await — instant)
   parse_unified_diff(diff_string)
   if invalid → dynamodb.update(FAILED) + slack DM → pipeline ends

5. apply diff
   await asyncio.to_thread(subprocess.run,
     ["git", "apply", patch_file], cwd=local_path)

6. commit
   await asyncio.to_thread(subprocess.run,
     ["git", "commit", "-m", f"[PARP] {ticket_id}: {title}"], cwd=local_path)

7. run tests
   await asyncio.to_thread(subprocess.run,
     test_cmd, cwd=local_path, timeout=600)
   # asyncio.to_thread: mvn test runs 2-5 minutes
   # event loop FREE entire time — uvicorn handles webhooks meanwhile

   PASS → continue to Stage 5 ✅

   FAIL → self-correct loop (max 2 retries):
     if retry_count < 2:
       append stderr + failed_test_names to next bedrock call
       retry_count += 1 → back to step 3
     else:
       await asyncio.gather(
         dynamodb.update(status=FAILED),
         slack_bolt.chat_postMessage(engineer, full_test_output),
         httpx.post(jira_api, transition, "In Progress")
       )
       pipeline ends
```

### Stage 5: PR Creator + Merge Tracker
```
Class:   PRCreator
Library: PyGithub (via asyncio.to_thread — sync SDK)
         aioboto3, slack-bolt, httpx, subprocess

1. push branch
   await asyncio.to_thread(subprocess.run,
     ["git", "push", "origin", branch_name], cwd=local_path)

2. open PR
   await asyncio.to_thread(
     github.repo.create_pull,
     title    = f"[PARP] {ticket_id}: {title}",
     body     = plan_summary + apm_evidence + datadog_trace_links
                + test_results + jira_link,
     labels   = ["parp-generated", "checkout", service_name],
     reviewer = ticket.assignee_github_id
   )

3. notify (side effect — pr_url returned in stage output, pipegate saves to state)
   await slack_bolt.chat_postMessage("#checkout-prs", f"PARP PR ready — {pr_url}")
   stage returns {"pr_url": pr_url, "_status": "PR_OPEN"}
   → pipegate saves to pipegate_jobs.state["create_pr"]["pr_url"]

PIPELINE SUSPENDS — engineer reviews PR in GitHub
  no coroutine running, no resources consumed

Post-merge (GitHub → POST /github/webhooks → uvicorn LEFT EAR):
  await asyncio.gather(          # all 4 independent → parallel
    dynamodb.update(pipegate_jobs, state["_status"]=MERGED),
    httpx.post(jira_api, transition, "Done"),
    dynamodb.update(parp_signals, fingerprint, status=RESOLVED),
    sqs.send_message({type: REINDEX_DELTA, changed_files: [...]})
  )
```

### Codebase Indexing (REINDEX_DELTA)
```
Trigger: GitHub webhook on every PR merge (primary — seconds after merge)
         EventBridge nightly cron (safety net — catches direct commits)

Class:   CodebaseIndexer
Library: py-tree-sitter, aioboto3 → Bedrock (Titan Embeddings v2)
         faiss-cpu / pinecone-client

for each changed_file:
  1. delete stale chunks keyed by file_path (upsert — no stale + fresh coexist)
  2. re-parse with tree-sitter → fresh function-level chunks
  3. embed all chunks in parallel:
     embeddings = await asyncio.gather(
       *[bedrock.invoke("titan-embed-text-v2", chunk) for chunk in chunks]
     )
  4. upsert into FAISS / Pinecone
  → index fresh within seconds of merge
```

---

## DynamoDB Tables

**parp_signals** — Part 1 fingerprint dedup and signal lifecycle
- PK: fingerprint_hash
- GSI: jira_ticket_id-index, status-created_at-index
- TTL: 30 days
- Status lifecycle: ACTIVE → IN_EXECUTION / BACKLOGGED / DELETED / RESOLVED

**pipegate_jobs** — single source of truth for ALL Part 2 execution state
- PK: job_id
- GSI: pipeline-status-index (pipeline_name + status), jira_ticket_id-index
- TTL: 90 days
- Pipegate lifecycle status: queued → running → pending_gate → done / failed / aborted
- Domain status (job.state["_status"]): QUEUED → CONTEXT_BUILDING →
  PENDING_PLAN_APPROVAL → PLAN_APPROVED → CODING_COMPLETE → PR_OPEN → MERGED
  → FAILED / SKIPPED / EXPIRED / CLOSED_UNMERGED
- Stage outputs stored in job.state:
    job.state["classify"]   → {classifier_result}
    job.state["context"]   → {context_summary, apm_evidence}
    job.state["plan"]       → {plan, plan_feedback}
    job.state["codegen"]    → {branch_name, test_results, retry_count}
    job.state["create_pr"]  → {pr_url}
- Top-level seed fields (set at job creation from SQS message or triage seed):
    job.state["jira_ticket_id"], job.state["source"], job.state["fingerprint_hash"],
    job.state["apm_evidence"] (raw triage APM), job.state["service"], …

---

## FastAPI Routes

| Method | Path | Purpose |
|--------|------|---------|
| POST | /jobs/enqueue | Manually queue a Jira ticket ID into Part 2 |
| GET  | /jobs/{job_id} | Check current job status + full DynamoDB record |
| POST | /slack/actions | Slack button/modal callback handler |
| POST | /github/webhooks | PR merge/close + trigger REINDEX_DELTA |
| POST | /signals/poll | Manually trigger Part 1 Datadog poll (testing) |
| GET  | /health | ALB health check |

---

## gather() Usage Map
```
gather() — steps are independent, run in parallel:
  Datadog metrics fetch         all 4 metric types simultaneously
  APM traces + DynamoDB signal  fresh traces + historical in parallel
  Jira create + fingerprint     ticket creation + signal record
  Post-merge cleanup            DynamoDB + Jira + signal + reindex
  Re-embed chunks               all chunks embedded simultaneously
  Plan approval + SQS enqueue   state update + re-enqueue together

Sequential — each step needs previous result:
  Startup                       config must load before event loop
  Stages 0 → 1 → 2 → 3 → 4    each stage needs prior output
  Layer 1 → 2 → 3              repo must be cloned before AST
  Embedding → FAISS search      need embedding before searching
  Diff → validate → apply →
  commit → test                 strict order, no exceptions
```

---

## Library Reference

| Library | Type | Used For | async pattern |
|---------|------|----------|---------------|
| aioboto3 | async | DynamoDB, SQS, Bedrock, SSM | native await |
| httpx | async | Datadog API, Jira API | native await |
| slack-bolt | async | messages, modals, callbacks | native await |
| PyGithub | sync | PR create, branch push, diff | asyncio.to_thread() |
| py-tree-sitter | sync (CPU) | AST parsing | no await needed |
| faiss-cpu | sync | vector index search (dev) | asyncio.to_thread() |
| pinecone-client | async | vector index search (prod) | native await |
| subprocess | sync | git, mvn test | asyncio.to_thread() |
| boto3 | sync | SSM at startup only | before event loop |
| numpy | sync (CPU) | anomaly detection | no await needed |
| uvicorn | async | ASGI server for FastAPI | runs on event loop |

---

## SSM Parameter Store Layout
```
/parp/config/services → {
  "order-service": {
    "repo_url":          "https://github.com/org/order-service",
    "local_path":        "/tmp/parp-repos/order-service",
    "language":          "java",
    "test_command":      "mvn test",
    "service_layer_path":"src/main/java/com/org/order/service",
    "controller_path":   "src/main/java/com/org/order/controller"
  }
}
/parp/config/thresholds → p99_delta_pct, 5xx_delta_pct etc
/parp/config/slack-users → pm_id, em_id, tl_id
```

---

## Code Style — Non-Negotiable

### Audience
I am learning Python coming from a Java / Spring Boot background.
Code must be readable first. Clever never.

### Simplicity Rules
- One thing per function — if you need to scroll, split it
- Full variable names, never abbreviations
  ✅ ticket_identifier   ❌ tid
  ✅ assembled_context   ❌ ctx
  ✅ fingerprint_hash    ❌ fp
- No list comprehensions that need a second read
  ✅ for item in items:        ❌ [x.id for x in items if x.active]
      if item.active:
          ids.append(item.id)
- No chained method calls beyond 2 levels
  ✅ response = await client.get(url)
     data = response.json()
  ❌ data = (await client.get(url)).json()

### Java → Python Mapping Comments
Wherever a Python pattern replaces a familiar Java one, add a comment:
  # asyncio.to_thread() = running a blocking method off the main thread
  #                        Java equivalent: CompletableFuture.supplyAsync()
  # await              = non-blocking wait
  #                        Java equivalent: CompletableFuture.get() but async
  # asyncio.gather()   = run multiple coroutines in parallel
  #                        Java equivalent: CompletableFuture.allOf()
  # @dataclass         = Lombok @Data without annotation processing
  # match statement    = switch expression (Java 14+)
  # dict               = HashMap but built into the language

### Logging — Treat Like JavaDoc
```python
import logging
logger = logging.getLogger(__name__)

# class docstring
class ContextBuilder:
    """
    Assembles codebase context for a Jira ticket across three layers
    before passing to the plan generator.

    Layer 1: Static docs always injected (ARCHITECTURE.md, OpenAPI spec)
    Layer 2: AST structural retrieval via tree-sitter (4-attempt strategy)
    Layer 3: Semantic RAG via FAISS (dev) or Pinecone (prod)

    Java equivalent: a @Service that orchestrates multiple @Repository
    calls before delegating work to an external API.
    """

# method docstring
async def build(self, ticket: JobRecord) -> AssembledContext:
    """
    Builds the full context package for a ticket.

    Args:
        ticket: The Jira ticket record from DynamoDB.
                Must have service label, investigation_area,
                and fingerprint_hash populated.

    Returns:
        AssembledContext with all three layers ready to pass
        directly to PlanGenerator.

    Raises:
        ContextBuildError: if all 4 AST attempts fail
                           and RAG returns no useful results.

    Java equivalent: a @Service method that aggregates data
    from multiple sources before calling an external API.
    """

# log every meaningful operation
logger.info("Stage 1 starting — building context for ticket %s", ticket_id)
logger.info("Layer 1 complete — static docs loaded (%d tokens)", token_count)
logger.info("APM traces fetched — %d slow spans found", len(slow_spans))
logger.info("AST Attempt 0 succeeded — found %d method nodes", len(nodes))
logger.warning("AST Attempt 0 failed — no APM spans, trying endpoint annotation")
logger.warning("AST Attempt 1 failed — no @PostMapping found, trying class hint")
logger.error("All 4 AST attempts failed — falling back to broad service sweep")
logger.info("Context assembly complete — %d total tokens", total_tokens)

# log levels
logger.info()    → normal flow, every meaningful step
logger.warning() → fallback triggered, handled but unexpected
logger.error()   → something failed, pipeline may not continue
logger.debug()   → raw payloads, full API responses (dev only)
```

### Error Handling — Explicit, Never Silent
```python
# ✅ correct
try:
    result = await bedrock_client.invoke(model, prompt)
except BedrockThrottlingError as error:
    logger.warning("Bedrock throttled — retrying in 5s for job %s", job_id)
    await asyncio.sleep(5)
    result = await bedrock_client.invoke(model, prompt)
except BedrockError as error:
    logger.error("Bedrock call failed for job %s: %s", job_id, str(error))
    raise PlanGenerationError(f"Bedrock unavailable: {error}") from error

# ❌ never do this
except Exception:
    pass
```

### Type Hints — Always, on Everything
```python
# ✅ correct — Python requires you to be explicit, unlike Java
async def build(self, ticket: JobRecord) -> AssembledContext:
slow_spans: list[SpanRecord] = []
service_config: dict[str, ServiceConfig] = {}

# ❌ never
async def build(self, ticket):
slow_spans = []
```

### Async Rules — Comment Every await
```python
result = await aioboto3.dynamodb.get_item(key)
# await: DynamoDB is a network call — yields control to event loop
#        uvicorn can handle incoming webhooks while we wait

chunks = await asyncio.to_thread(faiss_index.search, embedding)
# asyncio.to_thread: FAISS is a sync library
#                    calling it directly would block the entire event loop
#                    to_thread() runs it in a background thread pool
#                    Java equivalent: CompletableFuture.supplyAsync()

metrics, traces = await asyncio.gather(
    fetch_metrics(service),
    fetch_traces(service)
)
# asyncio.gather: metrics and traces are independent fetches
#                 gather() runs both simultaneously
#                 total wait = slowest single call, not both combined
#                 Java equivalent: CompletableFuture.allOf()
```

### File and Class Structure — Mirrors Spring Boot
```
One class per file (same as Java)
File name = class name in snake_case

story_execution/
  api/           ← @RestController equivalent (FastAPI routes)
  pipeline/      ← @Service equivalent (business logic)
  integrations/  ← @Repository equivalent (external API calls)
  models/        ← @Entity / @Data equivalent (Pydantic models)
  config/        ← @Configuration equivalent (settings)
```

---

## Do Not Change These — Deliberate Decisions
```
Sequential job processing (one job at a time)
  → deliberate MVP choice
  → expand with asyncio.Semaphore(N) when real scaling need exists
  → not a bug, not an oversight

Single SQS queue (parp-queue)
  → split into two queues only when visibility timeout or
    scaling requirements genuinely differ between Part 1 and Part 2

Python for the pipeline, Java for order-service
  → not up for debate
  → LLM ecosystem is Python-first
  → see Architecture Decisions section

Lazy git clone (never at startup)
  → clone only when first job for that service arrives
  → git pull on every subsequent job
  → do not move clone to startup

No auto-merge
  → engineers always review and merge PRs manually
  → this is a hard product requirement, not a technical limitation

Max 2 self-correction retries on test failure
  → more retries = more Bedrock cost with diminishing returns
  → fail fast, notify engineer, let human decide
```
