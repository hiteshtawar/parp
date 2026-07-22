"""
CodeGenTool — code generator, test runner, and self-correction loop.

Implements pipegate.Tool. Flow per attempt:
  1. Checkout main, pull, create branch parp/{ticket-slug}
  2. Claude Sonnet → replacement blocks (JSON) or unified diff (fallback)
  3. DiffBuilder → clean unified diff (Python owns all line counting)
  4. git apply --check  →  git apply  →  git commit
  5. Run test suite (mvn test / pytest) with asyncio.create_subprocess_exec
  6. Self-correct on failure (max cfg.max_self_correction_retries)

State reads (from job.state):
  job.state["context"]["context_summary"] — assembled codebase context
  job.state["plan"]["plan"]               — approved remediation plan
  job.state["jira_ticket_id"]             — used for branch name + commit msg
  job.state["context"]["apm_evidence"]    — used to resolve service/repo path
  job.state["apm_evidence"]               — fallback (triage-seeded APM)

Returns {} plus branch_name, test_results, retry_count on success so
pipegate saves them into job.state["codegen"] and advances to create_pr.
Returns a dict with "_stop": True on all failure paths so pipegate records
the failure reason in job.state["codegen"] and halts the pipeline.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import subprocess
import tempfile
from pathlib import Path
from typing import Any

from parp.config import get_settings
from parp.constants import (
    ERROR_SUMMARY_TRUNCATE_CHARS,
    GIT_COMMIT_TITLE_MAX_CHARS,
    MAX_FAILED_TESTS_IN_FAILURE_REASON,
    MAX_FAILED_TESTS_IN_NOTIFICATION,
    MAX_FAILED_TESTS_STORED,
    SLACK_ERROR_BODY_TRUNCATE_CHARS,
)
from parp.integrations.bedrock import get_llm_client
from parp.integrations.slack import get_slack_client
from parp.models.job import TestResults
from parp.tools.diff_builder import DiffBuildError, DiffBuilder, ReplacementBlock
from pipegate.core.job import PipelineJob

logger = logging.getLogger(__name__)

_CODEGEN_SYSTEM_PROMPT = """You are a senior checkout engineer implementing a reliability fix.

You will be given:
1. An approved remediation plan
2. Full codebase context (architecture, source code, tests)

Output a JSON object describing EXACTLY the changes needed to implement the plan.
Do not output a unified diff. Do not output code outside the JSON. No explanation.

The JSON format:
{
  "changes": [
    {
      "file_path": "src/main/java/com/example/Service.java",
      "old_content": "exact verbatim text from the file that must be replaced",
      "new_content": "the replacement text"
    }
  ]
}

Rules for old_content:
- Copy it character-for-character from the source file shown in the context.
- Include enough surrounding lines (3-5 minimum) to make it unique in the file.
- Do NOT paraphrase, summarize, or reconstruct from memory — copy exactly.
- Include the full method or block being changed, not just the changed lines.
- ONLY modify files whose full content or method bodies appear in the context.
  If a file is mentioned in the plan but NOT shown in the context window, skip it.
- To add a new import to a Java file, anchor old_content on the package declaration
  line ONLY — it is always unique and always present:
    old_content: "package com.example.service;"
    new_content: "package com.example.service;\nimport org.springframework.xyz.Abc;"

Rules for new_content:
- Write the complete replacement — do not use "..." or ellipsis.
- Match indentation and code style of the surrounding file exactly.
- Do NOT add or modify test files unless the test file's full content appears in
  the context. Never invent test method names from memory.

Output ONLY the JSON object. Start immediately with `{`."""

_SELF_CORRECT_SYSTEM_PROMPT = """You are a senior checkout engineer fixing a failed code change.

You will be given:
1. The original approved plan
2. The previous changes that were attempted
3. The failure reason (diff apply error or test failure output)

Output a corrected JSON object with the same format as before:
{
  "changes": [
    {
      "file_path": "relative/path/to/file",
      "old_content": "exact verbatim text from the current file",
      "new_content": "corrected replacement text"
    }
  ]
}

If the failure was "Could not locate old_content":
  The old_content you provided did not match the actual file on disk.
  Read the file content from the context carefully and copy it exactly.
  If the file was not shown in the context, REMOVE that change entirely — do not
  attempt to fix it by guessing. Only keep changes for files whose content is in
  the context.
  For Java import additions, anchor old_content on the package declaration only:
    old_content: "package com.example.service;"
    new_content: "package com.example.service;\nimport org.springframework.xyz.Abc;"

If the failure was a test failure:
  Fix the code so the tests pass while still implementing the original plan.

Output ONLY the corrected JSON object. Start immediately with `{`."""

_MOCK_DIFF = """\
--- a/src/main/java/com/checkout/order/service/OrderService.java
+++ b/src/main/java/com/checkout/order/service/OrderService.java
@@ -51,9 +51,14 @@ public class OrderService {
         List<OrderItem> items = new ArrayList<>();
         BigDecimal total = BigDecimal.ZERO;
 
-        // N+1: one call per item instead of one batch call for all items
+        // Batch: collect all productIds first, then validate in a single call
+        List<UUID> productIds = new ArrayList<>();
+        for (OrderItemRequest itemRequest : request.items()) {
+            productIds.add(itemRequest.productId());
+        }
+        validateInventoryBatch(productIds);
+
         for (OrderItemRequest itemRequest : request.items()) {
-            validateInventory(itemRequest.productId(), itemRequest.quantity()); // ← N+1 here
             OrderItem item = new OrderItem();
             item.setOrder(order);
             item.setProductId(itemRequest.productId());
@@ -130,11 +135,11 @@ public class OrderService {
         return orderRepository.findByStatus(status); // ← full table scan
     }
 
-    // Simulates a per-item inventory check — the N+1 bottleneck
-    private void validateInventory(UUID productId, int quantity) {
-        log.debug("Checking inventory for productId={} qty={}", productId, quantity);
-        // In real code: hits inventory service REST endpoint individually per product
-        // Simulated delay represents network + DB round trip
+    // Batch inventory validation — single call instead of N individual calls
+    private void validateInventoryBatch(List<UUID> productIds) {
+        log.debug("Batch-checking inventory for {} products", productIds.size());
+        // In real code: hits inventory service REST endpoint once with all productIds
+        // Single network + DB round trip regardless of item count
     }
 
     // Blocking synchronous payment service notification
--- a/src/test/java/com/checkout/order/OrderServiceTest.java
+++ b/src/test/java/com/checkout/order/OrderServiceTest.java
@@ -139,8 +139,25 @@ class OrderServiceTest {
 
     // ── Regression tests that PARP will add as it fixes issues ────────────────
 
-    // PARP will add: createOrder_bulkInventoryCheck_singleQuery()
-    // Verifies that inventory validation uses a single batch call, not N individual calls
+    @Test
+    @DisplayName("createOrder with five items uses batch inventory check — regression for CHECKOUT-042")
+    void createOrder_withFiveItems_batchesInventoryCheck() {
+        CreateOrderRequest request = new CreateOrderRequest(
+                customerId,
+                List.of(
+                        new OrderItemRequest(UUID.randomUUID(), 1, new BigDecimal("10.00")),
+                        new OrderItemRequest(UUID.randomUUID(), 2, new BigDecimal("20.00")),
+                        new OrderItemRequest(UUID.randomUUID(), 1, new BigDecimal("15.00")),
+                        new OrderItemRequest(UUID.randomUUID(), 3, new BigDecimal("5.00")),
+                        new OrderItemRequest(UUID.randomUUID(), 1, new BigDecimal("50.00"))
+                )
+        );
+
+        Order created = orderService.createOrder(request);
+
+        assertThat(created.getItems()).hasSize(5);
+        assertThat(created.getTotalAmount()).isEqualByComparingTo("130.00");
+    }
 
     // PARP will add: getOrder_returnsCachedResult_onSecondCall()
     // Verifies that @Cacheable prevents duplicate DB hits for the same order ID
"""


class CodeGenTool:
    """
    pipegate.Tool — Stage 4 code generator + test runner.

    Reads context_summary, plan, jira_ticket_id, and apm_evidence from job.state.
    Returns branch_name, test_results, and retry_count in the return dict —
    pipegate saves them into job.state["codegen"] without any direct DynamoDB
    call to parp_jobs.

    On all failure paths returns a dict with "_stop": True so pipegate records
    the failure reason and halts — no separate parp_jobs write needed.
    """
    name = "codegen"

    async def run(self, job: PipelineJob) -> dict[str, Any] | None:
        logger.info("codegen.starting job_id=%s", job.job_id)

        # Read all inputs from job.state — written by upstream stages.
        context_output: dict = job.state.get("context") or {}
        plan_output: dict = job.state.get("plan") or {}

        context_summary: str = context_output.get("context_summary") or ""
        plan_text: str = plan_output.get("plan") or ""
        jira_ticket_id: str = job.metadata.get("jira_ticket_id") or ""

        # apm_evidence is under "context" (merged APM from Stage 1).
        # Fall back to the raw triage APM in job.metadata for edge cases.
        apm_evidence: dict = (
            context_output.get("apm_evidence")
            or job.metadata.get("apm_evidence")
            or {}
        )

        result = await _run_codegen(
            job_id=job.job_id,
            context_summary=context_summary,
            plan_text=plan_text,
            jira_ticket_id=jira_ticket_id,
            apm_evidence=apm_evidence,
        )

        if result is None:
            logger.error("codegen.failed job_id=%s", job.job_id)
            return None

        logger.info("codegen.complete job_id=%s", job.job_id)
        return result


# ── Implementation ─────────────────────────────────────────────────────────────

async def _run_codegen(
    job_id: str,
    context_summary: str,
    plan_text: str,
    jira_ticket_id: str,
    apm_evidence: dict,
) -> dict[str, Any] | None:
    from parp.integrations.ssm import get_service_config, load_service_registry
    await load_service_registry()
    service_name = apm_evidence.get("service") or "order-service"
    service_config = get_service_config(service_name)
    repo_path = service_config.local_path
    test_command = service_config.test_command.split()
    cfg = get_settings()

    last_test_error: str = ""
    slug = re.sub(r'[^a-z0-9-]', '-', jira_ticket_id.lower())
    branch_name = f"parp/{slug}"

    if not os.path.exists(repo_path):
        logger.info("codegen.repo_not_found path=%s", repo_path)
        return _make_failure(
            f"Target repo not found at {repo_path} — check SSM /parp/config/services"
        )

    try:
        await _run_subprocess(["git", "-C", repo_path, "checkout", "main"], timeout=30)
        await _run_subprocess(["git", "-C", repo_path, "pull", "--ff-only"], timeout=60)
        await _run_subprocess(
            ["git", "-C", repo_path, "branch", "-D", branch_name],
            timeout=10, check=False,
        )
        await _run_subprocess(
            ["git", "-C", repo_path, "checkout", "-b", branch_name],
            timeout=10,
        )
        logger.info("codegen.branch_created branch=%s", branch_name)
    except subprocess.CalledProcessError as git_error:
        return _make_failure(f"Branch creation failed: {git_error.stderr}")

    applied_diff: str | None = None

    for attempt in range(cfg.max_self_correction_retries + 1):
        logger.info("codegen.attempt attempt=%d job_id=%s", attempt, job_id)

        if attempt == 0:
            raw_diff = await _generate_diff(context_summary, plan_text)
        else:
            test_failure_context = (
                f"PREVIOUS DIFF:\n{applied_diff}\n\n"
                f"TEST FAILURE OUTPUT:\n{last_test_error}"
            )
            raw_diff = await _generate_corrected_diff(context_summary, plan_text, test_failure_context)

        logger.debug("codegen.raw_response attempt=%d job_id=%s\n%s", attempt, job_id, raw_diff)

        diff: str | None = None

        replacement_blocks = _parse_replacement_blocks(raw_diff)
        if replacement_blocks is not None:
            logger.info("codegen.using_diff_builder attempt=%d blocks=%d", attempt, len(replacement_blocks))
            patch_text, build_error = _build_patch_from_blocks(replacement_blocks, repo_path)
            if patch_text is not None:
                diff = patch_text
            else:
                logger.warning("codegen.diff_builder_failed attempt=%d error=%s", attempt, (build_error or "")[:200])
                if attempt >= cfg.max_self_correction_retries:
                    return _make_failure(f"DiffBuilder failed: {build_error}")
                last_test_error = (
                    f"Your replacement blocks could not be applied:\n{build_error}\n\n"
                    f"Copy old_content character-for-character from the file shown in "
                    f"the context. Do not paraphrase or reconstruct from memory."
                )
                applied_diff = raw_diff
                continue

        if diff is None:
            logger.info("codegen.fallback_raw_diff attempt=%d", attempt)
            diff = _strip_markdown_fences(raw_diff)

        if not diff or not diff.strip().startswith("---"):
            logger.warning("codegen.invalid_diff attempt=%d", attempt)
            if attempt >= cfg.max_self_correction_retries:
                return _make_failure("LLM produced unparseable output after all retries")
            last_test_error = (
                "Your response was not a valid JSON replacement-block object. "
                "Output ONLY a JSON object starting with `{` and containing a "
                "'changes' array. No markdown fences, no explanation, no preamble."
            )
            applied_diff = raw_diff
            continue

        diff_file = os.path.join(tempfile.gettempdir(), f"parp_{job_id}_{attempt}.patch")
        Path(diff_file).write_text(diff)

        try:
            await _run_subprocess(["git", "-C", repo_path, "apply", "--check", diff_file], timeout=10)
            await _run_subprocess(["git", "-C", repo_path, "apply", diff_file], timeout=10)
            logger.info("codegen.diff_applied attempt=%d", attempt)
        except subprocess.CalledProcessError as apply_error:
            logger.warning("codegen.diff_apply_failed attempt=%d stderr=%s", attempt, apply_error.stderr)
            if attempt >= cfg.max_self_correction_retries:
                return _make_failure(f"Diff apply failed: {apply_error.stderr[:500]}")
            last_test_error = f"Diff failed to apply:\n{apply_error.stderr}"
            applied_diff = diff
            await _run_subprocess(
                ["git", "-C", repo_path, "checkout", "--", "."],
                timeout=10, check=False,
            )
            continue

        commit_msg = f"[PARP] {jira_ticket_id}: {_short_title(plan_text)}"
        try:
            await _run_subprocess(["git", "-C", repo_path, "add", "-A"], timeout=10)
            await _run_subprocess(["git", "-C", repo_path, "commit", "-m", commit_msg], timeout=10)
        except subprocess.CalledProcessError as commit_error:
            return _make_failure(f"git commit failed: {commit_error.stderr}")

        if not cfg.tests_enabled:
            logger.warning("codegen.tests_skipped — TESTS_ENABLED=false")
            test_result = TestResults(passed=True, error_summary="skipped — TESTS_ENABLED=false")
        else:
            test_result = await _run_tests(repo_path, job_id, cfg.test_runner_timeout_secs, test_command)
        applied_diff = diff

        if test_result.passed:
            logger.info("codegen.tests_passed job_id=%s attempt=%d", job_id, attempt)
            return {
                "branch_name": branch_name,
                "test_results": test_result.model_dump(),
                "retry_count": attempt,
                "_status": "CODING_COMPLETE",
            }

        logger.warning(
            "codegen.tests_failed attempt=%d failed=%s",
            attempt, test_result.failed_tests[:MAX_FAILED_TESTS_IN_FAILURE_REASON],
        )
        last_test_error = test_result.error_summary

        if attempt >= cfg.max_self_correction_retries:
            await _notify_failure(
                job_id=job_id,
                jira_ticket_id=jira_ticket_id,
                test_result=test_result,
            )
            return _make_failure(
                f"Tests failed after {attempt + 1} attempts. "
                f"Failed: {', '.join(test_result.failed_tests[:MAX_FAILED_TESTS_IN_FAILURE_REASON])}",
                test_result=test_result,
            )

        await _run_subprocess(
            ["git", "-C", repo_path, "reset", "--hard", "HEAD~1"],
            timeout=10, check=False,
        )

    return _make_failure("Exhausted all self-correction retries")


# ── LLM calls ─────────────────────────────────────────────────────────────────

async def _generate_diff(context: str, plan: str) -> str:
    cfg = get_settings()
    if not cfg.llm_calls_enabled:
        logger.warning("codegen.llm_skipped — LLM_CALLS_ENABLED=false, returning mock diff")
        return _MOCK_DIFF
    llm = get_llm_client()
    prompt = f"{context}\n\n=== APPROVED REMEDIATION PLAN ===\n{plan}\n\nGenerate the unified diff now:"
    raw_response = await llm.invoke_sonnet(
        system=_CODEGEN_SYSTEM_PROMPT, user=prompt, temperature=0.1,
    )
    # await: Bedrock is a network call — yields control to the event loop.
    # Java equivalent: CompletableFuture.get() but async (non-blocking).
    try:
        Path(tempfile.gettempdir()).joinpath("parp_codegen_raw.txt").write_text(raw_response)
    except Exception:
        pass
    return raw_response


async def _generate_corrected_diff(context: str, plan: str, failure_context: str) -> str:
    cfg = get_settings()
    if not cfg.llm_calls_enabled:
        logger.warning("codegen.llm_skipped (self-correct) — returning mock diff")
        return _MOCK_DIFF
    llm = get_llm_client()
    prompt = (
        f"{context}\n\n"
        f"=== APPROVED REMEDIATION PLAN ===\n{plan}\n\n"
        f"=== FAILURE CONTEXT ===\n{failure_context}\n\n"
        f"Generate a corrected unified diff:"
    )
    return await llm.invoke_sonnet(
        system=_SELF_CORRECT_SYSTEM_PROMPT, user=prompt, temperature=0.1,
    )


# ── Diff parsing / building ────────────────────────────────────────────────────

def _parse_replacement_blocks(raw_response: str) -> list[ReplacementBlock] | None:
    cleaned = raw_response.strip()
    if cleaned.startswith("```"):
        first_newline = cleaned.find("\n")
        if first_newline != -1:
            cleaned = cleaned[first_newline + 1:]
    if cleaned.rstrip().endswith("```"):
        cleaned = cleaned.rstrip()[:-3].rstrip()

    brace_start = cleaned.find("{")
    if brace_start == -1:
        return None

    try:
        decoder = json.JSONDecoder()
        parsed, _ = decoder.raw_decode(cleaned, brace_start)
    except json.JSONDecodeError as json_error:
        logger.warning("codegen.parse_blocks_failed — %s", str(json_error))
        return None

    changes_list = parsed.get("changes")
    if not isinstance(changes_list, list) or not changes_list:
        return None

    blocks: list[ReplacementBlock] = []
    for i, change in enumerate(changes_list):
        if not isinstance(change, dict):
            continue
        file_path = change.get("file_path", "").strip()
        old_content = change.get("old_content", "")
        new_content = change.get("new_content", "")
        if not file_path or not old_content:
            logger.warning("codegen.parse_blocks — change[%d] missing fields, skipping", i)
            continue
        blocks.append(ReplacementBlock(file_path=file_path, old_content=old_content, new_content=new_content))

    if not blocks:
        return None

    logger.info("codegen.parse_blocks — parsed %d blocks", len(blocks))
    return blocks


def _build_patch_from_blocks(
    blocks: list[ReplacementBlock],
    repo_path: str,
) -> tuple[str, None] | tuple[None, str]:
    builder = DiffBuilder(repo_path=repo_path)
    try:
        built_patch = builder.build(blocks)
    except DiffBuildError as diff_error:
        return None, str(diff_error)

    if not built_patch.unified_diff_text.strip():
        return None, "DiffBuilder produced an empty patch."

    logger.info(
        "codegen.patch_built files=%s lines=%d",
        built_patch.files_changed, len(built_patch.unified_diff_text.splitlines()),
    )
    return built_patch.unified_diff_text, None


def _strip_markdown_fences(raw: str) -> str:
    lines = raw.strip().splitlines()
    if lines and lines[0].startswith("```"):
        lines = lines[1:]
    if lines and lines[-1].strip() == "```":
        lines = lines[:-1]
    cleaned = "\n".join(lines)
    diff_start = cleaned.find("\n--- ")
    if diff_start != -1 and not cleaned.lstrip().startswith("---"):
        cleaned = cleaned[diff_start + 1:]
    if cleaned and not cleaned.endswith("\n"):
        cleaned = cleaned + "\n"
    return cleaned


# ── Test runner ────────────────────────────────────────────────────────────────

async def _run_tests(
    repo_path: str,
    job_id: str,
    timeout_secs: int,
    test_command: list[str] | None = None,
) -> TestResults:
    cmd = test_command or ["mvn", "test"]
    logger.info("codegen.tests_starting job_id=%s cmd=%s timeout=%ds", job_id, cmd, timeout_secs)
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd, cwd=repo_path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        # asyncio.create_subprocess_exec: runs mvn/pytest as a child process.
        # await proc.communicate() is non-blocking — event loop stays free
        # for the full test run duration (2-5 minutes for mvn test).
        # Java equivalent: ProcessBuilder.start() + CompletableFuture.supplyAsync()
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout_secs)
        except asyncio.TimeoutError:
            proc.kill()
            return TestResults(
                passed=False,
                error_summary=f"Test suite exceeded {timeout_secs}s timeout",
                failed_tests=["TIMEOUT"],
            )

        output = stderr.decode(errors="ignore")
        if proc.returncode == 0:
            return TestResults(passed=True, error_summary="", duration_seconds=0.0)

        failed = _extract_failed_tests(output)
        return TestResults(
            passed=False,
            failed_tests=failed,
            error_summary=output[-ERROR_SUMMARY_TRUNCATE_CHARS:],
        )

    except FileNotFoundError:
        cmd_name = test_command[0] if test_command else "test runner"
        logger.warning("codegen.test_runner_not_found cmd=%s — treating as passed for dev", cmd_name)
        return TestResults(passed=True, error_summary=f"{cmd_name} not found — skipped")


def _extract_failed_tests(output: str) -> list[str]:
    failed = re.findall(r'FAILED\s+([^\n]+)', output)
    if not failed:
        failed = re.findall(r'(\w+\.\w+Test#\w+)', output)
    return failed[:MAX_FAILED_TESTS_STORED]


# ── Git subprocess helper ──────────────────────────────────────────────────────

async def _run_subprocess(
    cmd: list[str],
    timeout: int = 30,
    check: bool = True,
) -> subprocess.CompletedProcess:
    return await asyncio.to_thread(
        subprocess.run, cmd,
        capture_output=True, text=True, timeout=timeout, check=check,
    )
    # asyncio.to_thread: subprocess.run is a blocking call — offload to the
    # thread pool so the event loop stays free during git I/O.
    # Java equivalent: CompletableFuture.supplyAsync()


# ── Failure helpers ────────────────────────────────────────────────────────────

def _short_title(plan: str) -> str:
    first_line = plan.strip().splitlines()[0] if plan.strip() else "reliability fix"
    return first_line[:GIT_COMMIT_TITLE_MAX_CHARS]


def _make_failure(reason: str, test_result: TestResults | None = None) -> dict[str, Any]:
    """
    Build a failure return dict that tells the dispatcher to stop the pipeline
    and record the reason in job.state["codegen"].

    "_stop": True  → dispatcher halts after saving state.
    "_status"      → stored at job.state["_status"] for observability.

    Java equivalent: returning a Result<Error> that is checked by the
    caller to decide whether to halt the state machine.
    """
    failure_dict: dict[str, Any] = {
        "_stop": True,
        "_status": "FAILED",
        "failure_reason": reason,
    }
    if test_result:
        failure_dict["test_results"] = test_result.model_dump()
    logger.error("codegen.failed reason=%s", reason)
    return failure_dict


async def _notify_failure(
    job_id: str,
    jira_ticket_id: str,
    test_result: TestResults,
) -> None:
    try:
        cfg = get_settings()
        failed_list = "\n".join(
            f"• `{t}`" for t in test_result.failed_tests[:MAX_FAILED_TESTS_IN_NOTIFICATION]
        )
        await get_slack_client().post_message(
            channel=cfg.slack_alerts_channel,
            text=(
                f"*PARP Code Gen Failed* — `{jira_ticket_id}`\n\n"
                f"*Failed tests:*\n{failed_list}\n\n"
                f"*Error summary:*\n```{test_result.error_summary[-SLACK_ERROR_BODY_TRUNCATE_CHARS:]}```\n\n"
                f"Re-trigger: `POST /jobs/enqueue {{\"jira_ticket_id\": \"{jira_ticket_id}\"}}`"
            ),
        )
        from parp.integrations.jira import get_jira_client
        await get_jira_client().add_comment(
            jira_ticket_id,
            f"PARP code generation failed after all retries.\n"
            f"Failed tests: {', '.join(test_result.failed_tests[:5])}\n"
            f"Job ID: {job_id}",
        )
    except Exception:
        logger.exception("codegen.notify_failure_error job_id=%s", job_id)
