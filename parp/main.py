"""
PARP — Proactive Application Reliability Pipeline
Single entry point for the entire system.

Startup sequence (before event loop starts):
  1. Load all SSM config synchronously with boto3
     → service_config, threshold_config, slack_user_ids into memory
     → no SSM calls inside pipeline jobs
  2. Pre-load FAISS index if available
  3. Start asyncio event loop with two long-running tasks:
       LEFT EAR:  uvicorn — FastAPI HTTP server
                  handles Slack action callbacks, GitHub webhooks, admin API
       RIGHT EAR: SQSConsumer — long-polls parp-queue
                  routes POLL_METRICS → triage
                  routes EXECUTE_TICKET → pipeline
                  routes REINDEX_DELTA → indexer

One process, one event loop, one queue, routes by message type.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os

import boto3
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from parp.api.routes import admin, github, slack
from parp.config import get_settings
from pipegate.contrib.aws import SQSConsumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)

# ── Module-level startup state ─────────────────────────────────────────────────
# Loaded once before asyncio starts. Jobs read from this dict — no SSM calls at runtime.
_startup_config: dict = {}


def load_startup_config() -> dict:
    """
    Synchronous SSM loads using boto3 (sync SDK).
    Called before asyncio.run() — event loop not started yet.
    Falls back gracefully if LocalStack/SSM is unreachable.
    """
    from parp.config import get_settings
    cfg = get_settings()

    ssm_kwargs: dict = {"region_name": cfg.aws_default_region}
    if cfg.aws_endpoint_url:
        ssm_kwargs["endpoint_url"] = cfg.aws_endpoint_url
        ssm_kwargs["aws_access_key_id"] = cfg.aws_access_key_id
        ssm_kwargs["aws_secret_access_key"] = cfg.aws_secret_access_key

    config: dict = {}
    param_names = [
        "/parp/config/services",
        "/parp/config/thresholds",
        "/parp/config/slack-user-ids",
    ]

    try:
        ssm = boto3.client("ssm", **ssm_kwargs)
        response = ssm.get_parameters(Names=param_names, WithDecryption=False)

        for param in response["Parameters"]:
            key = param["Name"].split("/")[-1]      # e.g. "services"
            config[key] = json.loads(param["Value"])

        logger.info("startup.ssm.loaded params=%s", list(config.keys()))
    except Exception as e:
        logger.warning("startup.ssm.failed err=%s — using defaults", e)

    # Seed the ssm module's in-memory registry so get_service_config() works without SSM
    if "services" in config:
        from parp.integrations import ssm as ssm_mod
        from parp.integrations.ssm import ServiceConfig
        ssm_mod._service_registry = {
            name: ServiceConfig.from_dict(name, data)
            for name, data in config["services"].items()
        }
        logger.info("startup.service_registry.seeded services=%s", list(config["services"].keys()))

    _startup_config.update(config)
    return config


def preload_faiss() -> None:
    """
    Load the FAISS index into memory once at startup.
    Expensive to reload per-job. Lives in module memory for the process lifetime.
    Only runs if the index file exists — skips silently in fresh envs.
    """
    from parp.config import get_settings
    cfg = get_settings()
    index_path = os.path.join(cfg.faiss_index_path, "order-service.index")

    if not os.path.exists(index_path):
        logger.info("startup.faiss.not_found path=%s — RAG disabled", index_path)
        return

    try:
        import faiss
        index = faiss.read_index(index_path)
        # Store on the rag_retriever module so all jobs share the loaded index
        from parp.codebase import rag_retriever
        rag_retriever._faiss_index = index
        logger.info("startup.faiss.loaded vectors=%d", index.ntotal)
    except ImportError:
        logger.info("startup.faiss.not_installed — install faiss-cpu for RAG")
    except Exception as e:
        logger.warning("startup.faiss.load_failed err=%s", e)


def create_app() -> FastAPI:
    app = FastAPI(
        title="PARP — Proactive Application Reliability Pipeline",
        description=(
            "Tons of observability data, not enough human attention to act on it systematically. "
            "PARP fixes the basics."
        ),
        version="1.0.0",
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.include_router(admin.router, tags=["Admin"])
    app.include_router(slack.router, tags=["Slack"])
    app.include_router(github.router, tags=["GitHub"])
    return app


async def main() -> None:
    from parp.workers.pipeline_runner import dispatch
    app = create_app()
    cfg = get_settings()
    consumer = SQSConsumer(
        queue_url=cfg.sqs_queue_url,
        dispatch=dispatch,
        endpoint_url=cfg.aws_endpoint_url,
    )

    server = uvicorn.Server(uvicorn.Config(
        app=app,
        host="0.0.0.0",
        port=8000,
        log_level="info",
        access_log=True,
    ))

    logger.info("PARP starting — left ear (uvicorn :8000) + right ear (SQS consumer)")

    # Both run forever on the same event loop.
    # uvicorn handles inbound HTTP (Slack, GitHub, admin).
    # SQSConsumer long-polls parp-queue and routes by message type.
    await asyncio.gather(
        server.serve(),
        consumer.start(),
    )


if __name__ == "__main__":
    # Step 1: Load config before event loop starts (sync boto3, not aioboto3)
    load_startup_config()

    # Step 2: Pre-load FAISS index into memory
    preload_faiss()

    # Step 3: Start the event loop with both ears
    asyncio.run(main())
