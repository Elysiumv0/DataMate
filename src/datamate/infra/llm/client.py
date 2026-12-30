"""OpenAI-compatible ModelClient (vLLM Qwen3.5-9B / Qwen4-35B-A3B / Ollama) + deterministic MockModelClient."""

from __future__ import annotations

import datetime as dt
import email.utils
import json
import random
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Protocol, runtime_checkable

import httpx

from datamate.core.config import ModelConfig


def _parse_retry_after_seconds(raw_value: str | None) -> float | None:
    """Parse HTTP Retry-After header (either delta-seconds or HTTP-date)."""
    if not raw_value:
        return None
    s = raw_value.strip()
    if not s:
        return None
    try:
        secs = float(s)
        return max(0.0, secs)
    except ValueError:
        pass
    try:
        target = email.utils.parsedate_to_datetime(s)
        if target.tzinfo is None:
            target = target.replace(tzinfo=dt.timezone.utc)
        now = dt.datetime.now(dt.timezone.utc)
        return max(0.0, (target - now).total_seconds())
    except (TypeError, ValueError):
        return None


@dataclass
class ToolCall:
    id: str
    name: str
    arguments: dict[str, Any]
    extra_content: dict[str, Any] | None = None


@dataclass
class ModelTurn:
    content: str | None = None
    tool_calls: list[ToolCall] = field(default_factory=list)
    tokens_in: int = 0
    tokens_out: int = 0
    cached_tokens: int = 0


@runtime_checkable
class ModelClient(Protocol):
    model_id: str

    def chat(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        *,
        temperature: float = 0.0,
        max_tokens: int = 2048,
        enable_thinking: bool = False,
        tool_choice: str = "auto",
    ) -> ModelTurn: ...


class OpenAICompatibleModelClient:
    """Self-hosted vLLM / Ollama / NIM OpenAI-compatible client with Retry-After + jittered backoff."""

    def __init__(
        self,
        config: ModelConfig,
        *,
        max_retries: int = 5,
        max_retry_wait_seconds: float = 65.0,
    ) -> None:
        self.config = config
        self.model_id = config.model_name
        self.max_retries = max_retries
        self.max_retry_wait_seconds = max_retry_wait_seconds
        self._base = config.base_url.rstrip("/")

    def _compute_retry_delay(self, *, status_code: int, retry_after_header: str | None, attempt: int) -> float:
        ra = _parse_retry_after_seconds(retry_after_header)
        if ra is not None:
            return min(self.max_retry_wait_seconds, ra + random.uniform(0.1, 0.6))
        if status_code == 429:
            # Rate-limit bucket backoff: ~2s, 4s, 8s, 16s, 32s (+ jitter)
            base = 2.0 * (2**attempt)
        else:
            base = 0.5 * (2**attempt)
        return min(self.max_retry_wait_seconds, base + random.uniform(0.05, 0.45))

    def chat(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        *,
        temperature: float = 0.0,
        max_tokens: int = 2048,
        enable_thinking: bool = False,
        tool_choice: str = "auto",
    ) -> ModelTurn:
        is_nim_qwen = (
            "integrate.api.nvidia.com" in self._base
            and self.model_id.lower().startswith("qwen/")
        )
        is_gemini_openai = "generativelanguage.googleapis.com" in self._base
        payload: dict[str, Any] = {
            "model": self.config.model_name,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
            "stream": is_nim_qwen,
        }
        if is_nim_qwen:
            payload["chat_template_kwargs"] = {"enable_thinking": enable_thinking}
            payload["stream_options"] = {"include_usage": True}
        elif is_gemini_openai:
            payload["reasoning_effort"] = "low" if enable_thinking else "none"
        else:
            payload["reasoning_effort"] = "low" if enable_thinking else "none"
            payload["think"] = enable_thinking
        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = tool_choice

        raw_api_key = (
            self.config.api_key.get_secret_value()
            if hasattr(self.config.api_key, "get_secret_value")
            else str(self.config.api_key)
        )
        headers = {
            "Authorization": f"Bearer {raw_api_key}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream" if is_nim_qwen else "application/json",
        }
        url = f"{self._base}/chat/completions"

        last_exc: Exception | None = None
        for attempt in range(self.max_retries):
            try:
                should_retry = False
                retry_delay = 0.0
                with httpx.Client(timeout=self.config.timeout_seconds) as client:
                    if is_nim_qwen:
                        with client.stream("POST", url, headers=headers, json=payload) as resp:
                            should_retry = (
                                resp.status_code in (429, 502, 503, 504)
                                and attempt < self.max_retries - 1
                            )
                            if should_retry:
                                retry_delay = self._compute_retry_delay(
                                    status_code=resp.status_code,
                                    retry_after_header=resp.headers.get("Retry-After"),
                                    attempt=attempt,
                                )
                            else:
                                resp.raise_for_status()
                                return self._parse_stream_response(resp)
                    else:
                        resp = client.post(url, headers=headers, json=payload)
                        should_retry = (
                            resp.status_code in (429, 502, 503, 504)
                            and attempt < self.max_retries - 1
                        )
                        if should_retry:
                            retry_delay = self._compute_retry_delay(
                                status_code=resp.status_code,
                                retry_after_header=resp.headers.get("Retry-After"),
                                attempt=attempt,
                            )
                        else:
                            resp.raise_for_status()
                            return self._parse_response(resp.json())
                if should_retry:
                    time.sleep(retry_delay)
                    continue
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt < self.max_retries - 1:
                    time.sleep(0.5 * (2**attempt))
                    continue
                raise
        raise RuntimeError(f"ModelClient failed after {self.max_retries} retries: {last_exc}")

    @staticmethod
    def _parse_stream_response(resp: httpx.Response) -> ModelTurn:
        """Assemble NVIDIA OpenAI-compatible SSE deltas into a regular ModelTurn."""
        content_parts: list[str] = []
        streamed_tools: dict[int, dict[str, Any]] = {}
        usage: dict[str, Any] = {}

        for line in resp.iter_lines():
            if not line or not line.startswith("data:"):
                continue
            raw_data = line.removeprefix("data:").strip()
            if raw_data == "[DONE]":
                break
            try:
                chunk = json.loads(raw_data)
            except json.JSONDecodeError:
                continue
            if isinstance(chunk.get("usage"), dict):
                usage = chunk["usage"]
            for choice in chunk.get("choices") or []:
                delta = choice.get("delta") or choice.get("message") or {}
                content = delta.get("content")
                if isinstance(content, str):
                    content_parts.append(content)
                for fallback_idx, tc in enumerate(delta.get("tool_calls") or []):
                    idx = int(tc.get("index", fallback_idx))
                    acc = streamed_tools.setdefault(
                        idx,
                        {"id": "", "name": "", "argument_parts": [], "extra_content": None},
                    )
                    acc["id"] = tc.get("id") or acc["id"]
                    if isinstance(tc.get("extra_content"), dict):
                        acc["extra_content"] = tc["extra_content"]
                    fn = tc.get("function") or {}
                    acc["name"] = fn.get("name") or acc["name"]
                    args = fn.get("arguments")
                    if isinstance(args, str):
                        acc["argument_parts"].append(args)
                    elif isinstance(args, dict):
                        acc["argument_parts"].append(json.dumps(args, ensure_ascii=False))

        tool_calls = [
            {
                "id": acc["id"] or f"call_{idx}",
                "function": {
                    "name": acc["name"],
                    "arguments": "".join(acc["argument_parts"]),
                },
                **({"extra_content": acc["extra_content"]} if acc.get("extra_content") else {}),
            }
            for idx, acc in sorted(streamed_tools.items())
        ]
        return OpenAICompatibleModelClient._parse_response(
            {
                "choices": [
                    {
                        "message": {
                            "content": "".join(content_parts) or None,
                            "tool_calls": tool_calls,
                        }
                    }
                ],
                "usage": usage,
            }
        )

    @staticmethod
    def _parse_response(data: dict[str, Any]) -> ModelTurn:
        choice = data["choices"][0]
        msg = choice.get("message", {})
        usage = data.get("usage", {}) or {}
        tool_calls: list[ToolCall] = []
        for idx, tc in enumerate(msg.get("tool_calls") or []):
            fn = tc.get("function", {})
            raw_args = fn.get("arguments", "{}")
            if isinstance(raw_args, str):
                try:
                    parsed_args = json.loads(raw_args) if raw_args.strip() else {}
                except json.JSONDecodeError:
                    parsed_args = {"_raw": raw_args}
            elif isinstance(raw_args, dict):
                parsed_args = raw_args
            else:
                parsed_args = {}
            tool_calls.append(
                ToolCall(
                    id=str(tc.get("id") or f"call_{idx}"),
                    name=str(fn.get("name", "")),
                    arguments=parsed_args,
                    extra_content=tc.get("extra_content") if isinstance(tc.get("extra_content"), dict) else None,
                )
            )
        prompt_details = usage.get("prompt_tokens_details") or {}
        return ModelTurn(
            content=msg.get("content"),
            tool_calls=tool_calls,
            tokens_in=int(usage.get("prompt_tokens", 0)),
            tokens_out=int(usage.get("completion_tokens", 0)),
            cached_tokens=int(prompt_details.get("cached_tokens", 0) or 0),
        )


class MockModelClient:
    """Deterministic scripted ModelClient for 100% offline local CPU testing."""

    def __init__(
        self,
        turns: list[ModelTurn] | Callable[[list[dict[str, Any]], int], ModelTurn],
        *,
        model_id: str = "mock/qwen3.5-9b-cpu",
    ) -> None:
        self.model_id = model_id
        self._turns = turns
        self._idx = 0

    def chat(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        *,
        temperature: float = 0.0,
        max_tokens: int = 2048,
        enable_thinking: bool = False,
        tool_choice: str = "auto",
    ) -> ModelTurn:
        step = self._idx
        self._idx += 1
        if callable(self._turns):
            return self._turns(messages, step)
        if step < len(self._turns):
            return self._turns[step]
        return ModelTurn(content='{"status": "abstained", "reason": "Mock turns exhausted"}')
