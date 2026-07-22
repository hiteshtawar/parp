"""
Realistic observability scenarios for e2e pipeline tests.

Philosophy: don't mock lazily. Each scenario is shaped exactly like what
Datadog + APM would return for a real order-service incident. When you wire
up real Datadog later, your detector interface doesn't change — just the
data source switches from these fixtures to the live API.

Scenarios covering distinct failure modes visible in order-service:

  n_plus_one            — InventoryRepository.findById called per-item in a loop
                          Root cause: explicit in APM traces
                          Fix: deterministic (findAllById batch call)

  thread_block          — PaymentNotificationService.notifySync holds thread 3000ms
                          Root cause: sync HTTP call on the request thread
                          Fix: make notification fire-and-forget / async

  connection_pool       — HikariCP pool exhausted, OrderRepository full table scan
                          Root cause: missing index on customer_id
                          Fix: pagination + index (connects to our DB monitoring work)

  json_cycle            — Jackson infinite recursion on bidirectional JPA relationship
                          Root cause: @JsonBackReference / @JsonManagedReference missing
                          Fix: annotate getOrder() / getItems() getter pair

  hikari_pool_exhaustion — Two-part production incident: (1) HikariCP pool-size of 10
                           silently misconfigured (flat spring.datasource.hikari instead
                           of correct prefix), (2) OrderService.cancelOrder() calls
                           notifyPaymentServiceSync() inside @Transactional, holding the
                           DB connection during a blocking HTTP call.
                           Error: HikariPool-1 — Connection is not available, request
                           timed out after 37167ms (total=10, active=10, idle=0, waiting=21)
                           Fix: raise maximum-pool-size + add leak-detection-threshold,
                           move payment notification outside the transaction boundary.

`apm_evidence` dict format mirrors _serialize_apm() in stage1_context_builder.py
exactly — so Stage 1 deserializes it without any adaptation when pre-seeded
into the JobRecord before the pipeline runs.
"""
from __future__ import annotations

# ── Scenario 1: N+1 query ─────────────────────────────────────────────────────

N_PLUS_ONE = {
    "id": "n_plus_one",
    "description": "InventoryRepository.findById called once per order item in a loop",
    "jira_ticket_id": "CHECKOUT-1",
    "jira_ticket": {
        "summary": "order-service p99 latency spike — N+1 query in createOrder",
        "description": (
            "Service: order-service. "
            "p99 on POST /v1/orders has risen 38% over 24h (baseline 210ms, current 290ms). "
            "APM traces show InventoryRepository.findById called once per order item inside a loop. "
            "An order with 5 line items fires 5 separate SELECT queries instead of one batch fetch. "
            "Investigation area: OrderService.createOrder() — validateInventory() is called inside "
            "the for-loop over request.items(). "
            "Acceptance criteria: p99 on POST /v1/orders returns below 220ms sustained over 48h. "
            "InventoryRepository.findById not called inside any loop in OrderService."
        ),
    },
    # Pre-seeded into job.apm_evidence — deserialized by Stage 1 as historical snapshot
    "apm_evidence": {
        "service": "order-service",
        "endpoint": "POST /v1/orders",
        "total_duration_ms": 1092.0,
        "db_time_ms": 962.0,
        "trace_viewer_url": "https://app.datadoghq.com/apm/trace/abc123synthetic0001",
        "representative_trace_id": "abc123synthetic0001",
        "method_names": ["findById", "createOrder", "save"],
        "class_names": ["InventoryRepository", "OrderService", "OrderRepository"],
        "has_n_plus_one": True,
        "polled_at": "2026-04-06T09:00:00+00:00",
        "slow_spans": [
            {
                "span_name": "InventoryRepository.findById",
                "resource": "SELECT i.* FROM inventory i WHERE i.product_id = ?",
                "avg_duration_ms": 190.0,
                "call_count": 5,
                "is_n_plus_one": True,
                "example_sql": "SELECT i.id, i.product_id, i.quantity FROM inventory i WHERE i.product_id = ?",
            },
            {
                "span_name": "OrderService.createOrder",
                "resource": "OrderService.createOrder",
                "avg_duration_ms": 1092.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "",
            },
            {
                "span_name": "OrderRepository.save",
                "resource": "INSERT INTO orders (...) VALUES (?)",
                "avg_duration_ms": 12.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "INSERT INTO orders (id, customer_id, status, total_amount) VALUES (?, ?, ?, ?)",
            },
        ],
    },
}


# ── Scenario 2: Blocking sync notification ────────────────────────────────────

THREAD_BLOCK = {
    "id": "thread_block",
    "description": "PaymentNotificationService.notifySync blocks request thread for 3000ms",
    "jira_ticket_id": "CHECKOUT-2",
    "jira_ticket": {
        "summary": "order-service thread pool exhaustion — blocking payment notification",
        "description": (
            "Service: order-service. "
            "Thread pool utilization at 95%, p99 on POST /v1/orders/confirm at 4200ms. "
            "APM traces show PaymentNotificationService.notifySync executing synchronously "
            "on the request thread — a 3000ms HTTP call to payment-service before returning. "
            "Under load, Tomcat threads queue up waiting for the notification to complete. "
            "Investigation area: OrderService.confirmOrder() calls "
            "paymentNotificationService.notifySync() before returning the response. "
            "Acceptance criteria: POST /v1/orders/confirm p99 below 500ms under 200 rps. "
            "Payment notification must not block the request thread."
        ),
    },
    "apm_evidence": {
        "service": "order-service",
        "endpoint": "POST /v1/orders/confirm",
        "total_duration_ms": 4200.0,
        "db_time_ms": 45.0,
        "trace_viewer_url": "https://app.datadoghq.com/apm/trace/def456synthetic0002",
        "representative_trace_id": "def456synthetic0002",
        "method_names": ["confirmOrder", "notifySync", "findById"],
        "class_names": ["OrderService", "PaymentNotificationService", "OrderRepository"],
        "has_n_plus_one": False,
        "polled_at": "2026-04-06T09:00:00+00:00",
        "slow_spans": [
            {
                "span_name": "PaymentNotificationService.notifySync",
                "resource": "POST https://payment-service/internal/notify",
                "avg_duration_ms": 3100.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "",
            },
            {
                "span_name": "OrderService.confirmOrder",
                "resource": "OrderService.confirmOrder",
                "avg_duration_ms": 4200.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "",
            },
            {
                "span_name": "OrderRepository.findById",
                "resource": "SELECT o.* FROM orders o WHERE o.id = ?",
                "avg_duration_ms": 45.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "SELECT o.id, o.status, o.total_amount FROM orders o WHERE o.id = ?",
            },
        ],
    },
}


# ── Scenario 3: Connection pool + missing index ───────────────────────────────

CONNECTION_POOL = {
    "id": "connection_pool",
    "description": "HikariCP pool exhausted — full table scan on customer_id with no index",
    "jira_ticket_id": "CHECKOUT-3",
    "jira_ticket": {
        "summary": "order-service connection pool exhaustion — missing index on orders.customer_id",
        "description": (
            "Service: order-service. "
            "HikariCP connection pool acquire time up 180% (baseline 1.2ms, current 3.4ms). "
            "MySQL innodb lock wait count up 220% over 24h. "
            "Root cause: GET /v1/orders?customerId=X fires a full table scan on orders "
            "because orders.customer_id has no index. At 200 rps this creates 200 concurrent "
            "full scans, each holding shared locks on 2M rows, starving the pool. "
            "Investigation area: OrderRepository.findByCustomerId() — Hibernate generates "
            "SELECT * FROM orders WHERE customer_id = ? with no index available. "
            "Acceptance criteria: GET /v1/orders?customerId p99 below 50ms. "
            "Connection pool acquire time returns below 2ms baseline. "
            "No schema migration required — additive index only."
        ),
    },
    "apm_evidence": {
        "service": "order-service",
        "endpoint": "GET /v1/orders",
        "total_duration_ms": 3800.0,
        "db_time_ms": 3750.0,
        "trace_viewer_url": "https://app.datadoghq.com/apm/trace/ghi789synthetic0003",
        "representative_trace_id": "ghi789synthetic0003",
        "method_names": ["findByCustomerId", "getOrders"],
        "class_names": ["OrderRepository", "OrderService"],
        "has_n_plus_one": False,
        "polled_at": "2026-04-06T09:00:00+00:00",
        "slow_spans": [
            {
                "span_name": "OrderRepository.findByCustomerId",
                "resource": "SELECT o.* FROM orders o WHERE o.customer_id = ?",
                "avg_duration_ms": 3750.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": (
                    "SELECT o.id, o.customer_id, o.status, o.total_amount, o.created_at "
                    "FROM orders o WHERE o.customer_id = ? ORDER BY o.created_at DESC"
                ),
            },
            {
                "span_name": "OrderService.getOrders",
                "resource": "OrderService.getOrders",
                "avg_duration_ms": 3800.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "",
            },
        ],
    },
}


# ── Scenario 4: JSON bidirectional cycle causing 500s ─────────────────────────

JSON_CYCLE = {
    "id": "json_cycle",
    "description": (
        "OrderItem.getOrder() has no @JsonIgnore — Jackson cycles Order → items"
        " → OrderItem → getOrder() → Order until StackOverflowError. "
        "Every order endpoint returns HTTP 500."
    ),
    "jira_ticket_id": "CHECKOUT-4",
    "jira_ticket": {
        "summary": "order-service 500 errors on all order endpoints — Jackson infinite recursion",
        "description": (
            "Service: order-service. "
            "5xx error rate on GET /v1/orders/{id} and POST /v1/orders has risen to 100% "
            "within seconds of deployment. "
            "APM traces show requests completing in ~45ms and terminating with "
            "com.fasterxml.jackson.databind.exc.InvalidDefinitionException: "
            "Infinite recursion (StackOverflowError) in OrderItem.getOrder(). "
            "The Order entity has a OneToMany(EAGER) relationship to OrderItem. "
            "OrderItem has a ManyToOne back-reference to Order via getOrder() with no @JsonIgnore. "
            "Jackson serialises Order → items (List<OrderItem>) → each item's getOrder() → "
            "the parent Order again → its items again → infinite loop. "
            "Investigation area: OrderItem.getOrder() in com.checkout.order.model. "
            "The bidirectional JPA mapping is missing the Jackson annotation to break the cycle. "
            "Acceptance criteria: GET /v1/orders/{id} and POST /v1/orders return HTTP 200 "
            "with correct JSON. No StackOverflowError in logs. 5xx rate returns to 0."
        ),
    },
    # Pre-seeded into job.apm_evidence.
    # total_duration_ms is short (45ms) — the request fails fast once Jackson hits the cycle.
    # db_time_ms is small — the DB fetch succeeds fine; only serialisation fails.
    # class_names includes both sides of the cycle so tree-sitter retrieves both entity files.
    "apm_evidence": {
        "service": "order-service",
        "endpoint": "GET /v1/orders/{id}",
        "total_duration_ms": 45.0,
        "db_time_ms": 8.0,
        "trace_viewer_url": "https://app.datadoghq.com/apm/trace/jkl012synthetic0004",
        "representative_trace_id": "jkl012synthetic0004",
        "method_names": ["getOrder", "getItems", "getOrdersByStatus"],
        "class_names": ["OrderItem", "Order", "OrderController"],
        "has_n_plus_one": False,
        "polled_at": "2026-04-06T09:00:00+00:00",
        "slow_spans": [
            {
                "span_name": "OrderController.getOrder",
                "resource": "GET /v1/orders/{id}",
                "avg_duration_ms": 45.0,
                "call_count": 847,
                "is_n_plus_one": False,
                # Jackson stack trace is the resource payload APM captures on error
                "example_sql": (
                    "ERROR: com.fasterxml.jackson.databind.exc.InvalidDefinitionException: "
                    "Infinite recursion (StackOverflowError) through reference chain: "
                    "Order[\"items\"] → OrderItem[\"order\"] → Order[\"items\"] → ..."
                ),
            },
            {
                "span_name": "OrderService.getOrder",
                "resource": "OrderRepository.findById",
                "avg_duration_ms": 8.0,
                "call_count": 847,
                "is_n_plus_one": False,
                "example_sql": "SELECT o.* FROM orders o WHERE o.id = ?",
            },
        ],
    },
}


# ── Scenario 5: HikariCP pool exhaustion — dual root cause ────────────────────
#
# Mirrors a real production incident:
#   (1) spring.datasource.hikari.maximum-pool-size=10 (silently misconfigured —
#       settings placed at flat datasource.hikari level, never applied to pool)
#   (2) OrderService.cancelOrder() calls notifyPaymentServiceSync() inside the
#       class-level @Transactional boundary — a blocking RestTemplate HTTP call
#       holds the DB connection open during the full payment service round-trip.
#
# Under load: connections held in idle-in-transaction state → pool exhaustion →
#   CannotCreateTransactionException across ALL endpoints sharing the datasource.
#
# Error seen in logs:
#   HikariPool-1 — Connection is not available, request timed out after 37167ms
#   (total=10, active=10, idle=0, waiting=21)
#
# Evidence in order-service codebase:
#   application.yml line 9  : spring.datasource.hikari.maximum-pool-size: 10
#   OrderService.java line 24: class-level @Transactional
#   OrderService.java line 116: notifyPaymentServiceSync(order) inside cancelOrder()

HIKARI_POOL_EXHAUSTION = {
    "id": "hikari_pool_exhaustion",
    "description": (
        "HikariCP pool exhausted — two-part root cause: "
        "(1) maximum-pool-size=10 silently misconfigured in application.yml, "
        "(2) notifyPaymentServiceSync() called inside @Transactional in cancelOrder(), "
        "holding the DB connection during a blocking HTTP call to the payment service."
    ),
    "jira_ticket_id": "CHECKOUT-5",
    "jira_ticket": {
        "summary": (
            "order-service CannotCreateTransactionException — "
            "HikariCP pool exhausted on cancel order endpoints"
        ),
        "description": (
            "Service: order-service. "
            "CannotCreateTransactionException firing across all endpoints sharing "
            "the primary datasource. "
            "HikariPool-1 — Connection is not available, request timed out after 37167ms "
            "(total=10, active=10, idle=0, waiting=21). "
            "Root cause is two-part: "
            "(1) spring.datasource.hikari settings in application.yml are placed at the flat "
            "spring.datasource.hikari level with maximum-pool-size: 10. "
            "The effective pool size has been 10 since the service was deployed. "
            "(2) OrderService.cancelOrder() is annotated @Transactional at the class level "
            "and calls notifyPaymentServiceSync() before returning — a synchronous "
            "RestTemplate HTTP call to the payment service that blocks the thread for "
            "2000-3500ms while holding an open DB connection from the HikariCP pool. "
            "Under load, connections sit in idle-in-transaction state during the payment "
            "service wait, exhausting the pool of 10 connections within seconds. "
            "Secondary evidence: connection-timeout: 30000ms set but no "
            "leak-detection-threshold configured, so leaked connections are invisible. "
            "Investigation area: "
            "application.yml spring.datasource.hikari section AND "
            "OrderService.cancelOrder() — notifyPaymentServiceSync() call site. "
            "Acceptance criteria: "
            "maximum-pool-size raised to at least 30. "
            "leak-detection-threshold set to 10000ms. "
            "notifyPaymentServiceSync() must not execute inside the @Transactional boundary — "
            "move it after orderRepository.save() returns and the transaction commits, "
            "or replace with an async ApplicationEvent. "
            "CannotCreateTransactionException rate returns to 0 under 200 rps load."
        ),
    },
    # APM evidence mirrors the production incident:
    # cancelOrder spans are long (payment service wait) while holding DB connections.
    # The HikariPool timeout appears as a separate error span on all other endpoints
    # once the pool is saturated — captured here as the top-level pool span.
    "apm_evidence": {
        "service": "order-service",
        "endpoint": "PUT /v1/orders/{id}/cancel",
        "total_duration_ms": 3480.0,
        "db_time_ms": 62.0,
        "trace_viewer_url": "https://app.datadoghq.com/apm/trace/mno345synthetic0005",
        "representative_trace_id": "mno345synthetic0005",
        "method_names": ["cancelOrder", "notifyPaymentServiceSync", "save", "findById"],
        "class_names": ["OrderService", "OrderRepository"],
        "has_n_plus_one": False,
        "polled_at": "2026-04-09T09:00:00+00:00",
        "slow_spans": [
            {
                # The blocking payment notification is the dominant span.
                # It executes inside the @Transactional boundary — DB connection held
                # for the full 3418ms while RestTemplate waits for payment-service.
                "span_name": "OrderService.notifyPaymentServiceSync",
                "resource": "POST https://payment-service/internal/notifications",
                "avg_duration_ms": 3418.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": (
                    "WARN: HikariPool-1 — Connection is not available, request timed out "
                    "after 37167ms (total=10, active=10, idle=0, waiting=21)"
                ),
            },
            {
                # cancelOrder is the transaction root — holds the connection for its
                # full duration including the payment notification wait above.
                "span_name": "OrderService.cancelOrder",
                "resource": "OrderService.cancelOrder",
                "avg_duration_ms": 3480.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "",
            },
            {
                "span_name": "OrderRepository.save",
                "resource": "UPDATE orders SET status = ? WHERE id = ?",
                "avg_duration_ms": 14.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "UPDATE orders SET status = 'CANCELLED', updated_at = ? WHERE id = ?",
            },
            {
                "span_name": "OrderRepository.findById",
                "resource": "SELECT o.* FROM orders o WHERE o.id = ?",
                "avg_duration_ms": 48.0,
                "call_count": 1,
                "is_n_plus_one": False,
                "example_sql": "SELECT o.id, o.status, o.total_amount FROM orders o WHERE o.id = ?",
            },
        ],
    },
}


# ── Scenario registry ─────────────────────────────────────────────────────────

# All scenarios — imported by test_e2e_pipeline.py for parametrize
SCENARIOS: list[dict] = [
    N_PLUS_ONE,
    THREAD_BLOCK,
    CONNECTION_POOL,
    JSON_CYCLE,
    HIKARI_POOL_EXHAUSTION,
]


# Run a single scenario (useful with LLM_CALLS_ENABLED=true to test real intelligence):
#   pytest tests/integration/test_e2e_pipeline.py -k hikari_pool_exhaustion -v -s -m integration \
#     LLM_CALLS_ENABLED=true
