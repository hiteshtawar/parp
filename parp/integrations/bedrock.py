"""
LLM backend wrapper.

Routes calls to:
  - Anthropic API  (BEDROCK_MODE=anthropic, local dev)
  - Amazon Bedrock (BEDROCK_MODE=bedrock, production)
  - Ollama         (BEDROCK_MODE=ollama, zero-cost local)

Callers use invoke_haiku() / invoke_sonnet() — never touch the backend directly.
"""
from __future__ import annotations

import json
import logging
from typing import Any

logger = logging.getLogger(__name__)


class LLMClient:
    def __init__(self) -> None:
        from parp.config import get_settings
        self._cfg = get_settings()
        self._mode = self._cfg.bedrock_mode.value

    async def invoke_haiku(self, system: str, user: str, temperature: float = 0.0) -> str:
        return await self._invoke(
            model_key="haiku",
            model_id=self._cfg.llm_haiku_model,
            system=system,
            user=user,
            temperature=temperature,
        )

    async def invoke_sonnet(self, system: str, user: str, temperature: float = 0.2) -> str:
        return await self._invoke(
            model_key="sonnet",
            model_id=self._cfg.llm_sonnet_model,
            system=system,
            user=user,
            temperature=temperature,
        )

    async def _invoke(
        self,
        model_key: str,
        model_id: str,
        system: str,
        user: str,
        temperature: float,
    ) -> str:
        logger.debug("LLM invoke: mode=%s model_key=%s", self._mode, model_key)

        if self._mode == "anthropic":
            return await self._invoke_anthropic(model_id, system, user, temperature)
        elif self._mode == "bedrock":
            return await self._invoke_bedrock(model_id, system, user, temperature)
        elif self._mode == "ollama":
            return await self._invoke_ollama(system, user)
        else:
            raise ValueError(f"Unknown BEDROCK_MODE: {self._mode}")

    async def _invoke_anthropic(
        self, model_id: str, system: str, user: str, temperature: float
    ) -> str:
        import anthropic

        client = anthropic.AsyncAnthropic(api_key=self._cfg.anthropic_api_key)
        message = await client.messages.create(
            model=model_id,
            max_tokens=8192,
            temperature=temperature,
            system=system,
            messages=[{"role": "user", "content": user}],
        )
        return message.content[0].text

    async def _invoke_bedrock(
        self, model_id: str, system: str, user: str, temperature: float
    ) -> str:
        import aioboto3

        from parp.config import get_settings
        cfg = get_settings()
        session = aioboto3.Session()
        async with session.client("bedrock-runtime", **cfg.boto3_kwargs) as client:
            body = json.dumps({
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": 8192,
                "temperature": temperature,
                "system": system,
                "messages": [{"role": "user", "content": user}],
            })
            response = await client.invoke_model(
                modelId=model_id,
                contentType="application/json",
                accept="application/json",
                body=body,
            )
            result = json.loads(await response["body"].read())
            return result["content"][0]["text"]

    async def _invoke_ollama(self, system: str, user: str) -> str:
        import httpx

        payload = {
            "model": self._cfg.ollama_model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "stream": False,
        }
        async with httpx.AsyncClient(timeout=120) as client:
            response = await client.post(
                f"{self._cfg.ollama_base_url}/api/chat",
                json=payload,
            )
            response.raise_for_status()
            return response.json()["message"]["content"]


_client: LLMClient | None = None


def get_llm_client() -> LLMClient:
    global _client
    if _client is None:
        _client = LLMClient()
    return _client
