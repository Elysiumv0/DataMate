"""OpenAI-compatible client provider adaptations."""

from __future__ import annotations

import json

from datamate.core.config import ModelConfig
from datamate.infra.llm.client import OpenAICompatibleModelClient


def test_nim_qwen_streams_chat_template_thinking_and_tool_deltas(monkeypatch):
    captured: dict = {}
    chunks = [
        {"choices": [{"delta": {"content": "O"}}]},
        {"choices": [{"delta": {"content": "K"}}]},
        {
            "choices": [
                {
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "c1",
                                "function": {"name": "run_duckdb_sql", "arguments": '{"sql":'},
                            }
                        ]
                    }
                }
            ]
        },
        {
            "choices": [
                {
                    "delta": {
                        "tool_calls": [
                            {"index": 0, "function": {"arguments": '"SELECT 1"}'}}
                        ]
                    }
                }
            ]
        },
        {"choices": [], "usage": {"prompt_tokens": 3, "completion_tokens": 2}},
    ]

    class FakeResponse:
        status_code = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def raise_for_status(self):
            return None

        def iter_lines(self):
            yield from [f"data: {json.dumps(chunk)}" for chunk in chunks]
            yield "data: [DONE]"

    class FakeClient:
        def __init__(self, *, timeout):
            captured["timeout"] = timeout

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def stream(self, method, url, *, headers, json):
            captured["method"] = method
            captured["url"] = url
            captured["headers"] = headers
            captured["payload"] = json
            return FakeResponse()

    monkeypatch.setattr("datamate.infra.llm.client.httpx.Client", FakeClient)
    client = OpenAICompatibleModelClient(
        ModelConfig(
            base_url="https://integrate.api.nvidia.com/v1",
            model_name="qwen/qwen4-35b-a3b",
            api_key="test-secret",
        )
    )

    turn = client.chat(
        [{"role": "user", "content": "Return OK"}],
        max_tokens=128,
        enable_thinking=False,
    )

    assert turn.content == "OK"
    assert len(turn.tool_calls) == 1
    assert turn.tool_calls[0].name == "run_duckdb_sql"
    assert turn.tool_calls[0].arguments == {"sql": "SELECT 1"}
    assert (turn.tokens_in, turn.tokens_out) == (3, 2)
    assert captured["payload"]["stream"] is True
    assert captured["payload"]["stream_options"] == {"include_usage": True}
    assert captured["payload"]["chat_template_kwargs"] == {"enable_thinking": False}
    assert "think" not in captured["payload"]
    assert "reasoning_effort" not in captured["payload"]
    assert captured["headers"]["Accept"] == "text/event-stream"
    assert captured["headers"]["Authorization"] == "Bearer test-secret"


def test_tool_choice_none_preserves_tools_prefix(monkeypatch):
    captured: dict = {}

    class FakeResp:
        status_code = 200

        def raise_for_status(self):
            return None

        def json(self):
            return {"choices": [{"message": {"content": "done"}}], "usage": {"prompt_tokens": 5, "completion_tokens": 1}}

    class FakeClient:
        def __init__(self, *, timeout):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def post(self, url, *, headers, json):
            captured["payload"] = json
            return FakeResp()

    monkeypatch.setattr("datamate.infra.llm.client.httpx.Client", FakeClient)
    client = OpenAICompatibleModelClient(ModelConfig(base_url="http://localhost:8000/v1", model_name="local-qwen"))
    dummy_tools = [{"type": "function", "function": {"name": "run_duckdb_sql", "parameters": {}}}]
    turn = client.chat([{"role": "user", "content": "hi"}], tools=dummy_tools, tool_choice="none")
    assert turn.content == "done"
    assert captured["payload"]["tools"] == dummy_tools
    assert captured["payload"]["tool_choice"] == "none"


def test_retry_after_header_and_429_backoff(monkeypatch):
    sleeps: list[float] = []
    calls = {"n": 0}

    class FakeResp:
        def __init__(self, status_code: int, headers: dict[str, str] | None = None):
            self.status_code = status_code
            self.headers = headers or {}

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

        def json(self):
            return {"choices": [{"message": {"content": "ok_after_429"}}], "usage": {"prompt_tokens": 2, "completion_tokens": 1}}

    class FakeClient:
        def __init__(self, *, timeout):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def post(self, url, *, headers, json):
            calls["n"] += 1
            if calls["n"] == 1:
                return FakeResp(429, headers={"Retry-After": "7"})
            if calls["n"] == 2:
                return FakeResp(429, headers={})
            return FakeResp(200)

    monkeypatch.setattr("datamate.infra.llm.client.httpx.Client", FakeClient)
    monkeypatch.setattr("datamate.infra.llm.client.time.sleep", lambda s: sleeps.append(s))

    client = OpenAICompatibleModelClient(
        ModelConfig(base_url="http://localhost:8000/v1", model_name="local-qwen"),
        max_retries=4,
    )
    turn = client.chat([{"role": "user", "content": "hi"}])
    assert turn.content == "ok_after_429"
    assert calls["n"] == 3
    assert len(sleeps) == 2
    assert 7.0 <= sleeps[0] <= 7.7  # honored Retry-After: 7 (+ small jitter)
    assert 4.0 <= sleeps[1] <= 4.6  # 429 exponential backoff on attempt 1: 2.0 * 2^1 + jitter


def test_gemini_openai_endpoint_omits_ollama_think_flag(monkeypatch):
    captured: dict = {}

    class FakeResp:
        status_code = 200
        headers = {}

        def raise_for_status(self):
            return None

        def json(self):
            return {"choices": [{"message": {"content": "OK"}}], "usage": {"prompt_tokens": 4, "completion_tokens": 1}}

    class FakeClient:
        def __init__(self, *, timeout):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def post(self, url, *, headers, json):
            captured["payload"] = json
            return FakeResp()

    monkeypatch.setattr("datamate.infra.llm.client.httpx.Client", FakeClient)
    client = OpenAICompatibleModelClient(
        ModelConfig(
            base_url="https://generativelanguage.googleapis.com/v1beta/openai",
            model_name="gemini-3.5-flash-lite",
            api_key="test-gemini-key",
        )
    )
    turn = client.chat([{"role": "user", "content": "hi"}], enable_thinking=True)
    assert turn.content == "OK"
    assert captured["payload"]["reasoning_effort"] == "low"
    assert "think" not in captured["payload"]


def test_gemini_thought_signature_and_cached_tokens_preserved():
    raw = {
        "choices": [
            {
                "message": {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": "call_123",
                            "type": "function",
                            "extra_content": {"google": {"thought_signature": "sig_abc_123"}},
                            "function": {"name": "run_duckdb_sql", "arguments": '{"sql":"SELECT 1"}'},
                        }
                    ],
                }
            }
        ],
        "usage": {
            "prompt_tokens": 5000,
            "completion_tokens": 120,
            "prompt_tokens_details": {"cached_tokens": 4200},
        },
    }
    turn = OpenAICompatibleModelClient._parse_response(raw)
    assert len(turn.tool_calls) == 1
    assert turn.tool_calls[0].extra_content == {"google": {"thought_signature": "sig_abc_123"}}
    assert turn.cached_tokens == 4200
