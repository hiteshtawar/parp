"""
SSM Parameter Store client — service config registry.

PARP learns where every target service lives from one SSM parameter:
  /parp/config/services → JSON map of service_name → ServiceConfig

Adding a new service = adding one JSON entry to SSM. No code changes.

The config is loaded once at startup and cached for the process lifetime.
Individual stages call get_service_config("order-service") — cheap dict lookup.

Local dev: SSM is emulated by LocalStack. The init-aws.sh script seeds the
parameter with local paths (/tmp/parp-repos/...) and the local test command.

Production: SSM holds real GitHub URLs and test commands. The switch from
local to prod is purely an environment variable (AWS_ENDPOINT_URL unset).
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import Any

import aioboto3

from parp.config import get_settings

logger = logging.getLogger(__name__)

SSM_SERVICES_PARAM = "/parp/config/services"

_session = aioboto3.Session()
_service_registry: dict[str, "ServiceConfig"] | None = None


@dataclass
class ServiceConfig:
    """
    Everything PARP needs to know about one target service.
    Loaded from SSM; never hardcoded in application code.
    """
    name: str
    repo_url: str                   # https://github.com/org/order-service
    local_path: str                 # /tmp/parp-repos/order-service  (on EC2 disk)
    language: str                   # "java" | "python" | "go"
    test_command: str               # "mvn test" | "pytest" | "go test ./..."
    datadog_service_name: str       # as it appears in Datadog APM

    # Optional: precise source paths within the repo
    service_layer_path: str = "src/main/java"
    controller_path: str = "src/main/java"

    # Optional: additional endpoints to monitor beyond the primary one
    endpoints: list[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, name: str, data: dict[str, Any]) -> "ServiceConfig":
        return cls(
            name=name,
            repo_url=data.get("repo_url", ""),
            local_path=data.get("local_path", f"/tmp/parp-repos/{name}"),
            language=data.get("language", "java"),
            test_command=data.get("test_command", "mvn test"),
            datadog_service_name=data.get("datadog_service_name", name),
            service_layer_path=data.get("service_layer_path", "src/main/java"),
            controller_path=data.get("controller_path", "src/main/java"),
            endpoints=data.get("endpoints", []),
        )


async def load_service_registry() -> dict[str, ServiceConfig]:
    """
    Load /parp/config/services from SSM Parameter Store.
    Called once at startup by the FastAPI lifespan or worker init.
    Result is cached in module-level _service_registry.

    Falls back to hardcoded local defaults if SSM is unavailable —
    so local dev works without a running LocalStack.
    """
    global _service_registry
    if _service_registry is not None:
        return _service_registry

    cfg = get_settings()
    try:
        async with _session.client("ssm", **cfg.boto3_kwargs) as ssm:
            response = await ssm.get_parameter(
                Name=SSM_SERVICES_PARAM,
                WithDecryption=False,
            )
        raw = json.loads(response["Parameter"]["Value"])
        _service_registry = {
            name: ServiceConfig.from_dict(name, data)
            for name, data in raw.items()
        }
        logger.info(
            "ssm.service_registry.loaded services=%s",
            list(_service_registry.keys()),
        )
    except Exception as e:
        logger.warning("ssm.load_failed err=%s — using local dev defaults", e)
        _service_registry = _local_defaults()

    return _service_registry


def get_service_config(service_name: str) -> ServiceConfig:
    """
    Synchronous lookup — call after load_service_registry() has been awaited.
    Returns a default config if the service isn't registered, so the pipeline
    never hard-crashes due to a missing SSM entry.
    """
    if _service_registry is None:
        logger.warning("ssm.registry_not_loaded service=%s — using default", service_name)
        return _default_config(service_name)

    config = _service_registry.get(service_name)
    if config is None:
        logger.warning("ssm.service_not_found service=%s — using default", service_name)
        return _default_config(service_name)

    return config


async def put_service_config(service_name: str, config: ServiceConfig) -> None:
    """
    Write or update one service's config in SSM.
    Useful for onboarding a new service via the admin API without touching code.
    """
    registry = await load_service_registry()
    registry[service_name] = config

    cfg = get_settings()
    serialized = json.dumps(
        {name: _config_to_dict(svc) for name, svc in registry.items()},
        indent=2,
    )
    try:
        async with _session.client("ssm", **cfg.boto3_kwargs) as ssm:
            await ssm.put_parameter(
                Name=SSM_SERVICES_PARAM,
                Value=serialized,
                Type="String",
                Overwrite=True,
            )
        logger.info("ssm.service_config.updated service=%s", service_name)
    except Exception:
        logger.exception("ssm.put_failed service=%s", service_name)


def invalidate_cache() -> None:
    """Force reload on next call — useful after put_service_config()."""
    global _service_registry
    _service_registry = None


def _config_to_dict(config: ServiceConfig) -> dict[str, Any]:
    return {
        "repo_url": config.repo_url,
        "local_path": config.local_path,
        "language": config.language,
        "test_command": config.test_command,
        "datadog_service_name": config.datadog_service_name,
        "service_layer_path": config.service_layer_path,
        "controller_path": config.controller_path,
        "endpoints": config.endpoints,
    }


def _local_defaults() -> dict[str, ServiceConfig]:
    """Fallback when SSM/LocalStack isn't running — uses paths from shared config."""
    cfg = get_settings()
    return {
        "order-service": ServiceConfig(
            name="order-service",
            repo_url=f"https://github.com/{cfg.github_org}/{cfg.github_repo_order_service}",
            local_path=cfg.order_service_repo_path,
            language="java",
            test_command="mvn test",
            datadog_service_name="order-service",
            service_layer_path="src/main/java",
            controller_path="src/main/java",
            endpoints=["POST /v1/orders", "GET /v1/orders/{id}"],
        ),
    }


def _default_config(service_name: str) -> ServiceConfig:
    cfg = get_settings()
    return ServiceConfig(
        name=service_name,
        repo_url=f"https://github.com/{cfg.github_org}/{service_name}",
        local_path=f"/tmp/parp-repos/{service_name}",
        language="java",
        test_command="mvn test",
        datadog_service_name=service_name,
    )
