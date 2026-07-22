"""Layer 1 — Static context always injected into every LLM call."""
from __future__ import annotations

import logging
import os

from parp.config import get_settings

logger = logging.getLogger(__name__)


def load_static_context(service_name: str = "order-service") -> str:
    cfg = get_settings()
    parts: list[str] = []

    # Resolve repo path — prefer SSM service config (has /tmp/parp-repos/order-service),
    # fall back to .env.local order_service_repo_path for local dev without LocalStack
    try:
        from parp.integrations.ssm import get_service_config
        repo_path = get_service_config(service_name).local_path
    except Exception:
        repo_path = cfg.order_service_repo_path

    # ARCHITECTURE.md from the target service repo
    arch_path = os.path.join(repo_path, "ARCHITECTURE.md")
    if os.path.exists(arch_path):
        with open(arch_path) as f:
            content = f.read()
        parts.append(f"=== ARCHITECTURE.md ===\n{content}")
    else:
        logger.warning("static_loader.arch_missing path=%s", arch_path)
        parts.append(f"=== SERVICE: {service_name} ===\nArchitecture documentation not found.")

    # application.yml / application.properties — injected verbatim so the LLM
    # can produce exact old_content strings when modifying config values.
    # Without this, the LLM reconstructs the file from memory and gets
    # surrounding lines wrong, causing DiffBuilder exact-match failures.
    for config_name in ("src/main/resources/application.yml",
                        "src/main/resources/application.yaml",
                        "src/main/resources/application.properties"):
        config_path = os.path.join(repo_path, config_name)
        if os.path.exists(config_path):
            with open(config_path) as f:
                content = f.read()
            parts.append(f"=== {config_name} ===\n{content}")
            break

    # OpenAPI / Swagger spec if present
    for spec_name in ("openapi.json", "openapi.yaml", "swagger.json"):
        spec_path = os.path.join(repo_path, spec_name)
        if os.path.exists(spec_path):
            with open(spec_path) as f:
                content = f.read()[:3000]  # cap at 3k chars
            parts.append(f"=== API SPEC ({spec_name}) ===\n{content}")
            break

    # Contribution guide if present
    for guide_name in ("CONTRIBUTING.md", "DEVELOPMENT.md"):
        guide_path = os.path.join(repo_path, guide_name)
        if os.path.exists(guide_path):
            with open(guide_path) as f:
                content = f.read()[:2000]
            parts.append(f"=== CONTRIBUTION GUIDE ===\n{content}")
            break

    return "\n\n".join(parts) if parts else f"Service: {service_name} (no static context found)"
