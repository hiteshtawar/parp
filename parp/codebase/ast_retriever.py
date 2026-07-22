"""
Layer 2 — AST structural retrieval, 4-attempt strategy.

Each attempt is tried in order. The first one that returns meaningful code stops the chain.
The whole chain is O(seconds) at worst — Attempt 4 (broad sweep) always returns something,
so the pipeline never fails due to missing context.

Attempt 0: APM span names (PRIMARY)
    APM gave us exact class.method names — no guessing.
    "InventoryRepository.findById × 5" → grep for `findById` in InventoryRepository.java
    Highest precision. Skips all other attempts if successful.

Attempt 1: Endpoint annotation search
    Find @PostMapping("/v1/orders") in controller → walk controller → service → repo.
    Doesn't depend on any method names. Works even with no APM data.

Attempt 2: Class name from Haiku
    Ask Claude Haiku: "Which Java class handles this ticket?"
    Use the answer to grep source tree — finds OrderService, OrderServiceImpl, etc.
    Works for most naming conventions.

Attempt 3: RAG semantic fallback
    Embed ticket text → search FAISS → top-3 matches by meaning.
    Catches what name-based search misses (renamed classes, wrappers, etc.).

Attempt 4: Broad service sweep (guaranteed non-empty)
    Return all public methods in the service layer (src/main/java/**/*Service*.java).
    More tokens but the pipeline never fails for missing context.
"""
from __future__ import annotations

import asyncio
import logging
import os
import re
import subprocess
from pathlib import Path

from parp.config import get_settings
from parp.integrations.apm import APMEvidence

logger = logging.getLogger(__name__)

# Minimum lines of code to consider an attempt "successful"
SUCCESS_THRESHOLD_LINES = 10


async def retrieve_ast_context(
    investigation_area: str,
    apm_evidence: APMEvidence | None = None,
    service_name: str = "order-service",
    ticket_text: str = "",
    repo_path: str | None = None,
) -> str:
    if repo_path is None:
        # Fallback: try SSM, then config
        try:
            from parp.integrations.ssm import get_service_config
            repo_path = get_service_config(service_name).local_path
        except Exception:
            from parp.config import get_settings
            repo_path = get_settings().order_service_repo_path

    if not os.path.exists(repo_path):
        # Repo not cloned yet — clone it now (lazy clone, same pattern as CLAUDE.md spec)
        # asyncio.to_thread: git clone is a blocking subprocess — must offload to thread pool
        # so the event loop stays free during the network call
        # Java equivalent: CompletableFuture.supplyAsync(() -> gitClone(repoUrl, localPath))
        cloned = await _clone_repo(service_name, repo_path)
        if not cloned:
            logger.warning("ast_retriever.repo_not_found path=%s", repo_path)
            return f"(AST context unavailable — repo not found at {repo_path})"

    java_root = _find_java_root(repo_path)

    # ── Attempt 0: APM span names ─────────────────────────────────────────────
    if apm_evidence and apm_evidence.class_names:
        logger.info(
            "ast_retriever.attempt0_apm classes=%s methods=%s",
            apm_evidence.class_names, apm_evidence.method_names,
        )
        result = await _attempt0_apm_spans(java_root, apm_evidence)
        if _is_sufficient(result):
            logger.info("ast_retriever.attempt0_success lines=%d", result.count("\n"))
            return result

    # ── Attempt 1: Endpoint annotation walk ───────────────────────────────────
    endpoint_hint = _extract_endpoint(investigation_area + " " + ticket_text)
    if endpoint_hint:
        logger.info("ast_retriever.attempt1_annotation endpoint=%s", endpoint_hint)
        result = await _attempt1_endpoint_annotation(java_root, endpoint_hint)
        if _is_sufficient(result):
            logger.info("ast_retriever.attempt1_success lines=%d", result.count("\n"))
            return result

    # ── Attempt 2: Haiku class name guess ─────────────────────────────────────
    logger.info("ast_retriever.attempt2_haiku")
    haiku_classes = await _attempt2_haiku_guess(investigation_area, ticket_text)
    if haiku_classes:
        result = await _grep_for_classes(java_root, haiku_classes, include_methods=True)
        if _is_sufficient(result):
            logger.info("ast_retriever.attempt2_success classes=%s", haiku_classes)
            return result

    # ── Attempt 3: RAG semantic fallback ──────────────────────────────────────
    logger.info("ast_retriever.attempt3_rag")
    from parp.codebase.rag_retriever import retrieve_rag_context
    rag_result = await retrieve_rag_context(
        query=f"{investigation_area} {ticket_text}",
        service_name=service_name,
    )
    if _is_sufficient(rag_result) and "not yet implemented" not in rag_result:
        logger.info("ast_retriever.attempt3_success lines=%d", rag_result.count("\n"))
        return rag_result

    # ── Attempt 4: Broad service sweep (always returns something) ─────────────
    logger.info("ast_retriever.attempt4_broad_sweep")
    result = await _attempt4_broad_sweep(java_root)
    logger.info("ast_retriever.attempt4_done lines=%d", result.count("\n"))
    return result


# ── Attempt 0: APM span names → tree-sitter (exact AST) ──────────────────────

async def _attempt0_apm_spans(java_root: str, evidence: APMEvidence) -> str:
    """
    For each class.method from APM spans, use tree-sitter to extract:
    - Exact method body (precise line range, not brace-count guessing)
    - 1-hop call graph (what does this method call?)
    - N+1 detection (repo calls inside for/while loops, flagged at the exact line)

    tree-sitter runs in asyncio.to_thread() — CPU work, keeps event loop free.
    Falls back to regex extraction if tree-sitter is not installed.
    """
    from parp.codebase.treesitter_parser import get_java_parser

    parser = get_java_parser()
    parts: list[str] = []
    touched_files: list[str] = []

    for class_name in evidence.class_names[:6]:
        java_file = _find_class_file(java_root, class_name)
        if not java_file:
            logger.debug("ast_retriever.class_not_found class=%s", class_name)
            continue

        touched_files.append(java_file)

        # Methods that APM directly attributed to this class
        methods_for_class = [
            s.span_name.split(".")[-1]
            for s in evidence.slow_spans
            if s.span_name.startswith(class_name + ".")
        ]
        if not methods_for_class:
            # APM named the class but not the method — use all method_names as candidates
            methods_for_class = evidence.method_names[:3]

        if not methods_for_class:
            # No method names at all — include the class file raw
            content = Path(java_file).read_text(errors="ignore")
            parts.append(f"=== {class_name} [{os.path.basename(java_file)}] ===\n{content[:3000]}")
            continue

        for method_name in methods_for_class[:3]:
            # tree-sitter: exact method body + call graph + N+1 detection
            # Run in thread pool — CPU-intensive parsing
            method_node = await asyncio.to_thread(parser.find_method, java_file, method_name)

            if method_node:
                # Annotate with APM span data
                matching_span = next(
                    (s for s in evidence.slow_spans if method_name in s.span_name),
                    None,
                )
                n1_annotation = ""
                if matching_span and matching_span.is_n_plus_one:
                    n1_annotation = (
                        f"  ← APM: {matching_span.call_count}× calls "
                        f"@ {matching_span.avg_duration_ms:.0f}ms each = N+1"
                    )

                header = (
                    f"=== {class_name}.{method_name}() "
                    f"[{os.path.basename(java_file)}:{method_node.line_range}]"
                    f"{n1_annotation} ==="
                )

                # Include call graph annotation if tree-sitter found callees
                callees = method_node.calls[:10]
                callee_note = f"// Calls: {', '.join(callees)}" if callees else ""

                # N+1 loop annotations (tree-sitter found DB calls inside loops)
                loop_notes = []
                for lc in method_node.loop_calls:
                    loop_notes.append(
                        f"// ⚠️  N+1: {lc.receiver}.{lc.method_name}() "
                        f"inside {lc.loop_type}-loop at line {lc.line}"
                    )

                body = (
                    callee_note + "\n" if callee_note else ""
                ) + "\n".join(loop_notes) + ("\n" if loop_notes else "") + method_node.body_text

                parts.append(f"{header}\n{body}")

            else:
                # tree-sitter couldn't find the method — regex fallback for this one
                content = Path(java_file).read_text(errors="ignore")
                body = _extract_method_body(content, method_name)
                if body:
                    parts.append(
                        f"=== {class_name}.{method_name}() "
                        f"[{os.path.basename(java_file)}] (regex) ===\n{body}"
                    )

    if not parts:
        return ""

    git_log = await _get_git_log_for_files(java_root, touched_files)
    if git_log:
        parts.append(f"=== Recent git log (APM-identified files) ===\n{git_log}")

    return "\n\n".join(parts)


# ── Attempt 1: Endpoint annotation walk ───────────────────────────────────────

async def _attempt1_endpoint_annotation(java_root: str, endpoint: str) -> str:
    """
    Find @PostMapping/@GetMapping/etc. with the endpoint path.
    Walk: controller → service dependency → repository dependency.
    Uses asyncio.create_subprocess_exec so the event loop stays free.
    """
    parts: list[str] = []

    # Step 1: Find controller with this annotation
    controller_file, controller_method = await _find_annotated_handler(java_root, endpoint)
    if not controller_file:
        return ""

    logger.info("ast_retriever.found_controller file=%s method=%s", controller_file, controller_method)
    content = Path(controller_file).read_text(errors="ignore")
    body = _extract_method_body(content, controller_method) if controller_method else content[:2000]
    parts.append(f"=== Controller handler: {controller_method}() [{os.path.basename(controller_file)}] ===\n{body}")

    # Step 2: Find service class injected into this controller
    service_class = _find_injected_service(content)
    if service_class:
        service_file = _find_class_file(java_root, service_class)
        if service_file:
            logger.info("ast_retriever.found_service class=%s", service_class)
            svc_content = Path(service_file).read_text(errors="ignore")
            # Extract method that matches the controller's call
            svc_method = _find_called_method(body, service_class) if body else None
            svc_body = _extract_method_body(svc_content, svc_method) if svc_method else svc_content[:4000]
            parts.append(
                f"=== Service: {service_class}.{svc_method or '?'}() "
                f"[{os.path.basename(service_file)}] ===\n{svc_body}"
            )

            # Step 3: Find repository class injected into the service
            repo_class = _find_injected_service(svc_content, is_repo=True)
            if repo_class:
                repo_file = _find_class_file(java_root, repo_class)
                if repo_file:
                    logger.info("ast_retriever.found_repo class=%s", repo_class)
                    repo_content = Path(repo_file).read_text(errors="ignore")
                    parts.append(
                        f"=== Repository: {repo_class} [{os.path.basename(repo_file)}] ===\n{repo_content[:2000]}"
                    )

    git_log = await _get_git_log_for_files(java_root, [controller_file])
    if git_log:
        parts.append(f"=== Recent git log ===\n{git_log}")

    return "\n\n".join(parts)


# ── Attempt 2: Haiku class name guess ─────────────────────────────────────────

async def _attempt2_haiku_guess(investigation_area: str, ticket_text: str) -> list[str]:
    """
    Ask Claude Haiku which Java class is most likely responsible.
    Returns a list of class name candidates to search for.
    """
    import json
    try:
        from parp.integrations.bedrock import get_llm_client
        llm = get_llm_client()
        prompt = (
            f"Given this reliability investigation area:\n{investigation_area}\n\n"
            f"Ticket context:\n{ticket_text[:500]}\n\n"
            f"Return JSON only: {{\"classes\": [\"ClassName1\", \"ClassName2\"]}} "
            f"(1-3 Java class names most likely to contain the bug, no explanation)"
        )
        raw = await llm.invoke_haiku(
            system="You are a Java/Spring Boot expert. Return only valid JSON, no markdown.",
            user=prompt,
            temperature=0.0,
        )
        cleaned = raw.strip().lstrip("```json").lstrip("```").rstrip("```").strip()
        data = json.loads(cleaned)
        return data.get("classes", [])
    except Exception:
        logger.warning("ast_retriever.haiku_guess_failed", exc_info=True)
        return []


# ── Attempt 4: Broad service sweep ─────────────────────────────────────────────

async def _attempt4_broad_sweep(java_root: str) -> str:
    """
    Return all public method signatures from every *Service*.java file.
    Always returns something. Used as the last-resort context source.
    """
    parts: list[str] = []
    service_files = list(Path(java_root).rglob("*Service*.java"))[:10]

    for java_file in service_files:
        content = java_file.read_text(errors="ignore")
        # Extract all public method signatures (not bodies, to keep token count reasonable)
        sigs = re.findall(
            r'public\s+[\w<>\[\]]+\s+\w+\s*\([^)]*\)\s*(?:throws\s+\w+)?',
            content,
        )
        if sigs:
            parts.append(
                f"=== {java_file.name} (public methods) ===\n"
                + "\n".join(sigs[:30])
            )

    if not parts:
        # Ultimate fallback: list all java files so at minimum the LLM knows structure
        all_files = [str(p) for p in Path(java_root).rglob("*.java")]
        return "=== Java source files ===\n" + "\n".join(all_files[:50])

    return "\n\n".join(parts)


# ── Grep helpers ───────────────────────────────────────────────────────────────

async def _grep_for_classes(java_root: str, class_names: list[str], include_methods: bool = True) -> str:
    parts: list[str] = []
    for class_name in class_names[:4]:
        java_file = _find_class_file(java_root, class_name)
        if java_file:
            content = Path(java_file).read_text(errors="ignore")
            parts.append(f"=== {class_name} [{os.path.basename(java_file)}] ===\n{content[:3000]}")
        else:
            snippet = await _grep_substring(java_root, class_name)
            if snippet:
                parts.append(f"=== Grep: {class_name} ===\n{snippet}")
    return "\n\n".join(parts)


async def _grep_substring(java_root: str, pattern: str) -> str:
    try:
        proc = await asyncio.create_subprocess_exec(
            "grep", "-rn", "--include=*.java", pattern, java_root,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=10)
        return "\n".join(stdout.decode(errors="ignore").splitlines()[:25])
    except Exception:
        return ""


async def _find_annotated_handler(java_root: str, endpoint: str) -> tuple[str, str]:
    """Find the controller method with @{HTTP_METHOD}Mapping('endpoint')."""
    # Normalize: "POST /v1/orders" → "/v1/orders"
    path_part = endpoint.split()[-1] if " " in endpoint else endpoint
    path_escaped = re.escape(path_part)

    patterns = [
        rf'@(Post|Get|Put|Delete|Patch)Mapping\s*\(\s*["\'].*{re.escape(path_part.split("/")[-1])}',
        rf'@RequestMapping.*{re.escape(path_part.split("/")[-1])}',
    ]

    for pattern in patterns:
        try:
            proc = await asyncio.create_subprocess_exec(
                "grep", "-rln", "--include=*.java", "-E", pattern, java_root,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=10)
            files = stdout.decode(errors="ignore").strip().splitlines()
            if files:
                controller_file = files[0].strip()
                method_name = _find_method_near_annotation(Path(controller_file).read_text(errors="ignore"), path_part)
                return controller_file, method_name
        except Exception:
            continue

    return "", ""


async def _clone_repo(service_name: str, repo_path: str) -> bool:
    """
    Lazy clone — only runs the first time a job needs this service's repo.
    Reads repo_url from SSM service config (seeded by seed-localstack.sh).
    asyncio.to_thread: subprocess.run is blocking — offload to thread pool
    so the event loop stays free during the git clone network call.
    Java equivalent: CompletableFuture.supplyAsync(() -> gitClone(repoUrl, localPath))
    """
    try:
        from parp.integrations.ssm import load_service_registry, get_service_config
        await load_service_registry()
        # load_service_registry() must be awaited first — it fetches from SSM/LocalStack
        # and populates the in-memory registry. get_service_config() is then a cheap dict lookup.
        repo_url = get_service_config(service_name).repo_url
    except Exception as error:
        logger.warning("ast_retriever.clone_no_url service=%s err=%s", service_name, error)
        return False

    logger.info("ast_retriever.cloning service=%s url=%s path=%s", service_name, repo_url, repo_path)

    os.makedirs(os.path.dirname(repo_path), exist_ok=True)

    try:
        result = await asyncio.to_thread(
            subprocess.run,
            ["git", "clone", "--depth=1", repo_url, repo_path],
            capture_output=True,
            text=True,
            timeout=120,
        )
        if result.returncode != 0:
            logger.error("ast_retriever.clone_failed service=%s err=%s", service_name, result.stderr)
            return False
        logger.info("ast_retriever.clone_success service=%s path=%s", service_name, repo_path)
        return True
    except Exception as error:
        logger.error("ast_retriever.clone_error service=%s err=%s", service_name, error)
        return False


async def _get_git_log_for_files(repo_root: str, files: list[str]) -> str:
    if not files:
        return ""
    relative = [os.path.relpath(f, repo_root) for f in files if f]
    try:
        proc = await asyncio.create_subprocess_exec(
            "git", "-C", repo_root, "log", "--oneline", "-15", "--", *relative,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=10)
        return stdout.decode(errors="ignore").strip()
    except Exception:
        return ""


# ── Pure Python helpers (no I/O) ───────────────────────────────────────────────

def _find_java_root(repo_path: str) -> str:
    """Walk up to find src/main/java or return repo_path itself."""
    candidate = Path(repo_path) / "src" / "main" / "java"
    return str(candidate) if candidate.exists() else repo_path


def _find_class_file(java_root: str, class_name: str) -> str:
    """Find ClassName.java anywhere in the source tree."""
    matches = list(Path(java_root).rglob(f"{class_name}.java"))
    return str(matches[0]) if matches else ""


def _extract_method_body(content: str, method_name: str) -> str:
    """
    Extract a Java method body by name.
    Finds the opening brace and counts braces to find the closing brace.
    Returns up to 150 lines of the method.
    """
    if not method_name:
        return ""
    # Match method signature: anything returning methodName(
    pattern = re.compile(
        rf'(?:public|protected|private|static|\s)+[\w<>\[\]?,\s]+\s+{re.escape(method_name)}\s*\([^)]*\)\s*(?:throws\s+[\w,\s]+)?\s*\{{',
        re.MULTILINE,
    )
    match = pattern.search(content)
    if not match:
        return ""

    start = match.start()
    lines = content[start:].splitlines()
    body_lines: list[str] = []
    depth = 0
    for line in lines[:150]:
        body_lines.append(line)
        depth += line.count("{") - line.count("}")
        if depth == 0 and len(body_lines) > 1:
            break

    return "\n".join(body_lines)


def _find_injected_service(content: str, is_repo: bool = False) -> str:
    """Find the first @Autowired or constructor-injected field of Service or Repository type."""
    if is_repo:
        pattern = re.compile(r'private\s+(?:final\s+)?(\w+Repository)\s+\w+', re.MULTILINE)
    else:
        pattern = re.compile(r'private\s+(?:final\s+)?(\w+Service)\s+\w+', re.MULTILINE)
    match = pattern.search(content)
    return match.group(1) if match else ""


def _find_called_method(controller_body: str, service_class: str) -> str:
    """Find the first method call on the service from the controller body."""
    var_pattern = re.compile(
        rf'(\w+Service|\w+service)\s*\.\s*(\w+)\s*\(',
        re.MULTILINE,
    )
    match = var_pattern.search(controller_body)
    return match.group(2) if match else ""


def _find_method_near_annotation(content: str, endpoint_path: str) -> str:
    """Find method name directly following an HTTP mapping annotation."""
    path_part = endpoint_path.split("/")[-1]
    escaped = re.escape(path_part)
    pattern = re.compile(
        rf'@\w+Mapping[^{{]*{escaped}[^{{]*\n(?:\s*@\w+[^{{]*\n)*\s*'
        rf'(?:public|protected)\s+\S+\s+(\w+)\s*\(',
        re.MULTILINE,
    )
    match = pattern.search(content)
    if match:
        return match.group(1)
    # Fallback: find next public method after the annotation
    ann_idx = content.find(path_part)
    if ann_idx > 0:
        tail = content[ann_idx:]
        m = re.search(r'(?:public|protected)\s+\S+\s+(\w+)\s*\(', tail)
        if m:
            return m.group(1)
    return ""


def _extract_endpoint(text: str) -> str:
    """Extract HTTP endpoint pattern like '/v1/orders' from free text."""
    match = re.search(r'(/v\d+/[/\w{}]+)', text)
    return match.group(1) if match else ""


def _is_sufficient(text: str) -> bool:
    return bool(text) and text.count("\n") >= SUCCESS_THRESHOLD_LINES
