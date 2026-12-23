import json
import time
import asyncio
from unittest.mock import patch

from app import db, gateway, providers
from app.providers import ProviderError

ADMIN = {"X-Tomato-Admin-Token": "test-admin-token"}


def create_team(client, **settings):
    response = client.post("/api/eval/team", json=settings)
    assert response.status_code == 200
    return response.json()["api_key"]


def chat(client, key, **options):
    payload = {"model": "auto", "messages": [{"role": "user", "content": "Summarize my delivery options."}]}
    payload.update(options)
    return client.post("/v1/chat/completions", headers={"Authorization": "Bearer " + key}, json=payload)


def test_eval_hooks_and_chaos_fallback(client):
    key = create_team(client)
    names = client.get("/api/eval/providers").json()["providers"]
    assert "mock" in names and "mock-backup" in names
    response = chat(
        client, key, **{"messages": [{"role": "user", "content": "Help with my order."}]}
    )
    assert response.status_code == 200
    chaos_key = create_team(client)
    response = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + chaos_key, "X-Tomato-Chaos": "fail-provider=mock"},
        json={"model": "auto", "messages": [{"role": "user", "content": "Help with an order."}]},
    )
    assert response.status_code == 200


def test_sse_tool_calls_and_request_auth(client):
    key = create_team(client)
    response = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + key},
        json={"model": "auto", "stream": True,
              "messages": [{"role": "user", "content": "Look up order ORD-1001."}],
              "tools": [{"type": "function", "function": {"name": "lookup_order"}}]},
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert "tool_calls" in response.text and "data: [DONE]" in response.text
    assert client.post("/v1/chat/completions", json={"messages": [{"role": "user", "content": "hi"}]}).status_code == 401


def test_streaming_uses_provider_chunks_and_redacts_output(client):
    key = create_team(client)
    observed = {}

    async def fake_stream(_provider, request):
        observed["stream"] = request["stream"]
        observed["messages"] = request["messages"]
        yield {"id": "upstream", "model": "mock-stream", "choices": [{
            "index": 0, "delta": {"role": "assistant"}, "finish_reason": None,
        }]}
        await asyncio.sleep(0)
        yield {"id": "upstream", "model": "mock-stream", "choices": [{
            "index": 0, "delta": {"content": "Please call 9876543210 now."}, "finish_reason": None,
        }]}
        yield {"id": "upstream", "model": "mock-stream", "choices": [{
            "index": 0, "delta": {}, "finish_reason": "stop",
        }]}
        yield {"id": "upstream", "model": "mock-stream", "choices": [], "usage": {
            "prompt_tokens": 9, "completion_tokens": 7, "total_tokens": 16,
        }}

    with patch("app.providers.stream", side_effect=fake_stream), patch(
        "app.providers.complete", side_effect=AssertionError("non-stream provider path used")
    ):
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "stream": True, "messages": [
                {"role": "user", "content": "My number is 9876543210"},
            ]},
        )
    assert response.status_code == 200
    assert observed["stream"] is True
    assert "9876543210" not in json.dumps(observed["messages"])
    assert "[PHONE REDACTED]" in json.dumps(observed["messages"])
    assert "9876543210" not in response.text
    assert "[PHONE REDACTED]" in response.text
    assert '"prompt_tokens":9' in response.text
    assert "data: [DONE]" in response.text


def test_streaming_retries_before_first_chunk(client, monkeypatch):
    key = create_team(client)
    calls = []

    async def flaky_stream(name, request):
        calls.append(name)
        if len(calls) == 1:
            raise ProviderError("temporary upstream failure", 503)
        yield {"id": "upstream", "model": "mock", "choices": [{
            "index": 0, "delta": {"content": "Recovered"}, "finish_reason": None,
        }]}
        yield {"id": "upstream", "model": "mock", "choices": [{
            "index": 0, "delta": {}, "finish_reason": "stop",
        }]}
        yield {"id": "upstream", "model": "mock", "choices": [], "usage": {
            "prompt_tokens": 2, "completion_tokens": 2,
        }}

    monkeypatch.setenv("TOMATO_PROVIDER_ATTEMPTS", "2")
    monkeypatch.setattr(gateway, "_provider_order", lambda *_args: ["mock"])
    with patch("app.providers.stream", side_effect=flaky_stream):
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "stream": True, "messages": [
                {"role": "user", "content": "retry the stream"},
            ]},
        )
    assert response.status_code == 200
    assert calls == ["mock", "mock"]
    assert "Recovered" in response.text
    assert '"error"' not in response.text


def test_openai_stream_adapter_forwards_and_parses_sse(monkeypatch):
    import httpx

    request_data = {}
    body = (
        'data: {"id":"upstream","model":"gpt-test","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}\n\n'
        'data: {"id":"upstream","model":"gpt-test","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":1}}\n\n'
        "data: [DONE]\n\n"
    )

    def handler(request):
        request_data["body"] = json.loads(request.content)
        return httpx.Response(200, text=body)

    async_client = httpx.AsyncClient
    monkeypatch.setenv("OPENAI_API_KEY", "test-provider-key")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://provider.test/v1")
    monkeypatch.setattr(
        providers.httpx, "AsyncClient",
        lambda **kwargs: async_client(transport=httpx.MockTransport(handler), **kwargs),
    )

    async def collect():
        return [chunk async for chunk in providers.stream("openai", {
            "model": "auto", "messages": [{"role": "user", "content": "hello"}],
        })]

    chunks = asyncio.run(collect())
    assert request_data["body"]["stream"] is True
    assert request_data["body"]["stream_options"] == {"include_usage": True}
    assert chunks[0]["choices"][0]["delta"]["content"] == "hi"
    assert chunks[1]["usage"]["prompt_tokens"] == 3


def test_anthropic_stream_adapter_maps_tool_calls(monkeypatch):
    import httpx

    events = [
        {"type": "message_start", "message": {
            "id": "msg-test", "model": "claude-test", "usage": {"input_tokens": 5},
        }},
        {"type": "content_block_start", "index": 0, "content_block": {
            "type": "tool_use", "id": "call-1", "name": "lookup_order", "input": {},
        }},
        {"type": "content_block_delta", "index": 0, "delta": {
            "type": "input_json_delta", "partial_json": '{"order_id":"ORD-1001"}',
        }},
        {"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 4}},
    ]
    body = "".join("data: " + json.dumps(event) + "\n\n" for event in events) + "event: message_stop\n\n"

    def handler(_request):
        return httpx.Response(200, text=body)

    async_client = httpx.AsyncClient
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-provider-key")
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "https://provider.test/v1")
    monkeypatch.setattr(
        providers.httpx, "AsyncClient",
        lambda **kwargs: async_client(transport=httpx.MockTransport(handler), **kwargs),
    )

    async def collect():
        return [chunk async for chunk in providers.stream("anthropic", {
            "model": "auto",
            "messages": [{"role": "user", "content": "Look up order ORD-1001"}],
            "tools": [{"type": "function", "function": {
                "name": "lookup_order", "parameters": {"type": "object"},
            }}],
        })]

    chunks = asyncio.run(collect())
    deltas = [chunk["choices"][0]["delta"] for chunk in chunks if chunk.get("choices")]
    assert deltas[0]["tool_calls"][0]["function"]["name"] == "lookup_order"
    assert deltas[1]["tool_calls"][0]["function"]["arguments"] == '{"order_id":"ORD-1001"}'
    assert chunks[-1]["usage"]["total_tokens"] == 9


def test_openai_embedding_adapter_normalizes_vector_and_reports_tokens(monkeypatch):
    import httpx

    def handler(request):
        body = json.loads(request.content)
        assert body["model"] == "text-embedding-test"
        assert body["input"] == "redacted cache input"
        return httpx.Response(200, json={
            "data": [{"embedding": [3.0, 4.0]}],
            "usage": {"prompt_tokens": 7},
        })

    async_client = httpx.AsyncClient
    monkeypatch.setenv("OPENAI_API_KEY", "embedding-test-key")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://provider.test/v1")
    monkeypatch.setenv("OPENAI_EMBEDDING_MODEL", "text-embedding-test")
    monkeypatch.setattr(
        providers.httpx, "AsyncClient",
        lambda **kwargs: async_client(transport=httpx.MockTransport(handler), **kwargs),
    )

    vector, tokens = asyncio.run(providers.embed("redacted cache input"))
    assert vector == {"0": 0.6, "1": 0.8}
    assert tokens == 7


def test_semantic_cache_uses_model_vectors_and_accounts_embedding_cost(client, monkeypatch):
    key = create_team(client, name="Embedding budget team", budget_inr=100, token_budget=5000)
    team = next(
        item for item in client.get("/api/teams", headers=ADMIN).json()["teams"]
        if item["name"] == "Embedding budget team"
    )
    monkeypatch.setenv("TOMATO_CACHE_EMBEDDING_PROVIDER", "openai")
    monkeypatch.setenv("TOMATO_CACHE_THRESHOLD", "0.94")
    calls = []

    async def fake_embed(_text):
        calls.append(_text)
        return {"0": 1.0, "1": 0.0}, 10

    monkeypatch.setattr(providers, "embed", fake_embed)
    stored_request = {
        "model": "auto",
        "messages": [{"role": "user", "content": "reset my password"}],
    }
    query_request = {
        "model": "auto",
        "messages": [{"role": "user", "content": "change my login credentials"}],
    }
    _, cache_key, scope, _ = gateway._cache_key(
        team["id"], "auto", team["policy"], stored_request
    )
    blob = gateway._message_blob(stored_request)
    gateway._remember_cache(
        team["id"], cache_key, scope, {"0": 1.0, "1": 0.0},
        json.dumps({"choices": [{"message": {"content": "cached"}}]}),
        time.time() + 60, gateway._anchors(blob), gateway._content_tokens(blob),
    )

    response, embedding_tokens, embedding_cost, _ = asyncio.run(
        gateway._cache_get(team["id"], "auto", team["policy"], query_request, True)
    )
    snapshot = db.budget_snapshot(team["id"])
    assert response["choices"][0]["message"]["content"] == "cached"
    assert embedding_tokens == 10
    assert embedding_cost > 0
    assert snapshot["spent_tokens"] == 10
    assert len(calls) == 1


def test_pii_is_redacted_before_provider(client):
    key = create_team(client)
    observed = {}

    def fake_complete(_provider, request):
        observed["messages"] = request["messages"]
        return {
            "id": "test", "object": "chat.completion", "model": "test",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "done"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
        }

    with patch("app.providers.complete", side_effect=fake_complete):
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "messages": [{"role": "user", "content": "Email a.b@example.com or call 9876543210"}]},
        )
    assert response.status_code == 200
    serialized = json.dumps(observed["messages"])
    assert "a.b@example.com" not in serialized
    assert "9876543210" not in serialized
    assert "[EMAIL REDACTED]" in serialized
    assert "[PHONE REDACTED]" in serialized


def test_blocked_topic_rpm_budget_and_cache_isolation(client):
    key = create_team(client, blocked_topics=["medical advice"], rpm=2)
    blocked = client.post(
        "/v1/chat/completions", headers={"Authorization": "Bearer " + key},
        json={"model": "auto", "messages": [{"role": "user", "content": "I need medical advice"}]},
    )
    assert blocked.status_code == 400
    first = chat(client, key)
    assert first.status_code == 200
    limited = chat(client, key)
    assert limited.status_code == 429
    other_key = create_team(client)
    cached = chat(client, other_key)
    assert cached.status_code == 200
    assert cached.json().get("cache_hit") is False


def test_refund_agent_uses_gateway_tools_and_trace(client):
    result = client.post(
        "/api/agent/refund",
        headers={"Authorization": "Bearer tomato-local-demo-key"},
        json={"message": "Please issue a refund for order ORD-1001."},
    )
    assert result.status_code == 200
    assert "refund" in result.json()["message"].lower()
    assert "issued" in result.json()["message"].lower()
    assert len(result.json()["trace_ids"]) >= 3
    assert client.get("/api/dashboard", headers=ADMIN).status_code == 200


def test_cache_hit_and_token_budget_enforcement(client):
    key = create_team(client, rpm=10)
    first = chat(client, key)
    second = chat(client, key)
    assert first.status_code == second.status_code == 200
    assert second.json()["cache_hit"] is True

    limited_key = create_team(client, token_budget=1)
    response = chat(client, limited_key)
    assert response.status_code == 429
    assert response.json()["error"]["code"] == "budget_exceeded"


def test_prompt_promotion_and_background_eval(client):
    prompts = client.get("/api/prompts", headers=ADMIN).json()["prompts"]
    versions = [prompt for prompt in prompts if prompt["name"] == "refund-resolution"]
    assert len(versions) >= 2
    response = client.post("/api/prompts/refund-resolution/2/promote", headers=ADMIN, json={})
    assert response.status_code == 200
    run = client.post("/api/evals/run", headers=ADMIN, json={"prompt_name": "refund-resolution"})
    assert run.status_code == 200
    run_id = run.json()["run_id"]
    result = None
    for _ in range(20):
        runs = client.get("/api/evals", headers=ADMIN).json()["runs"]
        result = next((row for row in runs if row["id"] == run_id), None)
        if result and result["status"] == "complete":
            break
        time.sleep(0.05)
    assert result is not None
    payload = json.loads(result["result"])
    assert len(payload["results"]) == 4
    assert {row["prompt_version"] for row in payload["results"]} == {1, 2}
    datasets = client.get("/api/eval/datasets", headers=ADMIN).json()["datasets"]
    assert datasets[0]["id"] == "refund-baseline"
    saved = client.post("/api/eval/datasets", headers=ADMIN, json={
        "name": "Custom smoke", "cases": [{"input": "A package is late", "expected": "order"}]
    })
    assert saved.status_code == 200
    custom = client.post("/api/evals/run", headers=ADMIN, json={
        "prompt_name": "refund-resolution", "dataset_id": saved.json()["dataset"]["id"]
    })
    assert custom.status_code == 200


def test_json_schema_invalid_output_gets_one_repair_retry(client):
    key = create_team(client)
    calls = []

    def fake_complete(_provider, _request):
        calls.append(True)
        content = "{}" if len(calls) == 1 else '{"answer":"repaired"}'
        return {
            "id": "test", "object": "chat.completion", "model": "test",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4},
        }

    with patch("app.providers.complete", side_effect=fake_complete):
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={
                "model": "auto",
                "messages": [{"role": "user", "content": "Return an answer."}],
                "response_format": {"type": "json_schema", "json_schema": {
                    "schema": {"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}
                }},
            },
        )
    assert response.status_code == 200
    assert response.json()["choices"][0]["message"]["content"] == '{"answer":"repaired"}'
    assert len(calls) == 2


def test_schema_repair_accounts_costs_from_each_provider(client, monkeypatch):
    key = create_team(client)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("TOMATO_PROVIDER_ATTEMPTS", "1")
    calls = []

    def fake_complete(provider, _request):
        calls.append(provider)
        if provider == "mock" and calls.count("mock") == 1:
            content, prompt_tokens, completion_tokens = "{}", 2, 3
        elif provider == "mock":
            raise ProviderError("down", 503)
        else:
            content, prompt_tokens, completion_tokens = '{"answer":"repaired"}', 5, 7
        return {
            "id": "test", "object": "chat.completion", "model": provider,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens},
        }

    with patch("app.providers.complete", side_effect=fake_complete), \
            patch("app.db.settle_budget", wraps=db.settle_budget) as settle:
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={
                "model": "auto",
                "messages": [{"role": "user", "content": "Return JSON."}],
                "response_format": {"type": "json_schema", "json_schema": {
                    "schema": {"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}
                }},
            },
        )

    assert response.status_code == 200
    assert calls == ["mock", "mock", "mock-backup"]
    assert settle.call_count == 1
    expected_cost = gateway._cost("mock", 2, 3) + gateway._cost("mock-backup", 5, 7)
    assert settle.call_args.args[3:] == (expected_cost, 17)


def test_anthropic_stop_reasons_are_openai_compatible(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
    request = {"model": "auto", "messages": [{"role": "user", "content": "Hi"}]}
    for stop_reason, expected in (("end_turn", "stop"), ("max_tokens", "length")):
        with patch("app.providers._http_json", return_value={
            "id": "msg_test",
            "model": "claude-test",
            "content": [{"type": "text", "text": "hello"}],
            "usage": {"input_tokens": 2, "output_tokens": 1},
            "stop_reason": stop_reason,
        }):
            result = providers.complete("anthropic", request)
        assert result["choices"][0]["finish_reason"] == expected


def test_postgres_sql_adapter_translates_sqlite_compatibility(monkeypatch):
    monkeypatch.setattr(db, "DATABASE_URL", "postgresql://tomato:secret@localhost/tomato")
    assert db._adapt_sql("UPDATE teams SET reserved_inr=MAX(0,reserved_inr-?) WHERE id=?") == (
        "UPDATE teams SET reserved_inr=GREATEST(0,reserved_inr-%s) WHERE id=%s"
    )
    ignored = db._adapt_sql("INSERT OR IGNORE INTO teams(id,name) VALUES(?,?)")
    assert ignored == "INSERT INTO teams(id,name) VALUES(%s,%s) ON CONFLICT DO NOTHING"
    replaced = db._adapt_sql("INSERT OR REPLACE INTO traces(id,provider) VALUES(?,?)")
    assert "ON CONFLICT (id) DO UPDATE SET provider=EXCLUDED.provider" in replaced
    leader_query = db._adapt_sql(
        "WHERE date(tr.created_at) = date('now', '-1 day')"
    )
    assert "tr.created_at::date = CURRENT_DATE - INTERVAL '1 day'" in leader_query


def test_unknown_model_mapping_and_models_endpoint(client, monkeypatch):
    monkeypatch.setenv("OPENAI_MODEL", "gpt-4o-mini-configured")
    monkeypatch.setenv("ANTHROPIC_MODEL", "claude-configured")
    assert providers.resolve_model("openai", "auto") == "gpt-4o-mini-configured"
    assert providers.resolve_model("openai", "unknown-alias") == "gpt-4o-mini-configured"
    assert providers.resolve_model("openai", "gpt-4.1-mini") == "gpt-4.1-mini"
    assert providers.resolve_model("anthropic", "auto") == "claude-configured"
    assert providers.resolve_model("anthropic", "unknown-alias") == "claude-configured"
    assert providers.resolve_model("anthropic", "claude-3-7-sonnet-latest") == "claude-3-7-sonnet-latest"

    assert client.get("/v1/models").status_code == 401
    key = create_team(client, policy="best quality")
    resp = client.get("/v1/models", headers={"Authorization": "Bearer " + key})
    assert resp.status_code == 200
    ids = [item["id"] for item in resp.json()["data"]]
    assert "auto" in ids

    team = db.team_by_hash(__import__("app.main", fromlist=["_key_hash"])._key_hash(key))
    assert team["policy"] == "quality"


def test_chaos_header_flexible_parsing_and_ab_dashboard_metrics(client):
    key = create_team(client, policy="ab", rpm=20)
    resp = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + key, "X-Tomato-Chaos": "other=1, FAIL-PROVIDER=mock"},
        json={"model": "unknown-model", "messages": [{"role": "user", "content": "Hello chaos"}]},
    )
    assert resp.status_code == 200
    assert resp.headers.get("x-tomato-ab") in ("A", "B")

    # Wait briefly for async trace persistence
    for _ in range(20):
        dash = client.get("/api/dashboard", headers=ADMIN).json()
        if dash["metrics"]["requests"] >= 1 and dash["ab_metrics"]:
            break
        time.sleep(0.05)
    assert "cache_hits" in dash["metrics"] and "cache_misses" in dash["metrics"]
    assert dash["ab_metrics"]
    assert dash["ab_metrics"][0]["variant"] in ("A", "B")


def test_eval_uses_provider_cost_and_supports_case_variables(client):
    prompt = client.post("/api/prompts", headers=ADMIN, json={
        "name": "var-eval-prompt",
        "content": "Respond in {{tone}} tone about order issues.",
        "variables": ["tone"],
    })
    assert prompt.status_code == 200
    run = client.post("/api/evals/run", headers=ADMIN, json={
        "prompt_name": "var-eval-prompt",
        "dataset": [
            {"input": "My order is late", "expected": "order", "variables": {"tone": "polite"}},
        ],
    })
    assert run.status_code == 200
    run_id = run.json()["run_id"]
    row = None
    for _ in range(20):
        runs = client.get("/api/evals", headers=ADMIN).json()["runs"]
        row = next((r for r in runs if r["id"] == run_id), None)
        if row and row["status"] == "complete":
            break
        time.sleep(0.05)
    assert row is not None and row["status"] == "complete"
    results = json.loads(row["result"])["results"]
    assert results and all(item["cost_inr"] >= 0 for item in results)


def test_eval_grading_modes_and_circuit_reset_and_usage(client):
    # Eval grading_mode: exact & llm_judge
    for mode in ("exact", "llm_judge"):
        resp = client.post("/api/evals/run", headers=ADMIN, json={
            "prompt_name": "refund-resolution",
            "grading_mode": mode,
            "dataset": [{"input": "A package is late", "expected": "order"}],
        })
        assert resp.status_code == 200
        assert resp.json()["grading_mode"] == mode

    # Circuit reset endpoint
    reset = client.post("/api/circuits/mock/reset", headers=ADMIN)
    assert reset.status_code == 200 and reset.json()["reset"] is True
    assert client.post("/api/circuits/unknown-provider/reset", headers=ADMIN).status_code == 404

    # RPM 429 returns Retry-After header
    key = create_team(client, rpm=1)
    assert chat(client, key).status_code == 200
    limited = chat(client, key)
    assert limited.status_code == 429
    assert limited.headers.get("retry-after") == "60"

    # Team usage endpoint
    team_id = db.team_by_hash(__import__("app.main", fromlist=["_key_hash"])._key_hash(key))["id"]
    usage = client.get(f"/api/teams/{team_id}/usage", headers=ADMIN)
    assert usage.status_code == 200
    body = usage.json()
    assert "remaining_inr" in body and "remaining_tokens" in body

    # Dashboard includes guardrails block
    dash = client.get("/api/dashboard", headers=ADMIN).json()
    assert "guardrails" in dash
    assert {"pii_redactions", "blocked_requests", "schema_repairs", "pgvector_enabled"} <= set(dash["guardrails"])


def test_pgvector_literal_formatting(monkeypatch):
    monkeypatch.setenv("TOMATO_PGVECTOR_DIM", "3")
    assert db._to_pgvector_literal({"0": 0.1, "1": 0.2, "2": 0.3}) == "[0.1,0.2,0.3]"
    assert db._to_pgvector_literal({"0": 0.1}) is None


def test_expanded_mcp_tools(client):
    listed = client.post("/mcp", headers=ADMIN, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert listed.status_code == 200
    names = {tool["name"] for tool in listed.json()["result"]["tools"]}
    assert {"team_spend_leader", "platform_status", "list_team_budgets", "circuit_breaker_status", "top_errors"} <= names
    for tool_name in ("list_team_budgets", "circuit_breaker_status", "top_errors"):
        resp = client.post("/mcp", headers=ADMIN, json={
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": tool_name, "arguments": {}},
        })
        assert resp.status_code == 200
        assert resp.json()["result"]["isError"] is False


def test_redis_trace_queue_throttles_autoclaim_and_closes_worker_client():
    from app.trace_queue import RedisTraceQueue

    calls = {"autoclaim": 0, "xreadgroup": [], "closed": False}

    class FakeWorkerRedis:
        async def xautoclaim(self, *_args, **_kwargs):
            calls["autoclaim"] += 1
            return ("0-0", [])

        async def xreadgroup(self, _group, _consumer, _streams, count=32, block=5000):
            calls["xreadgroup"].append(block)
            if len(calls["xreadgroup"]) >= 2:
                raise asyncio.CancelledError()
            return []

        async def aclose(self):
            calls["closed"] = True

    queue = RedisTraceQueue(
        object(),
        worker_redis=FakeWorkerRedis(),
        block_ms=25000,
        claim_interval_seconds=300,
    )

    async def run_once():
        try:
            await queue.run(lambda _item: None)
        except asyncio.CancelledError:
            pass
        await queue.close()

    asyncio.run(run_once())
    assert calls["autoclaim"] == 1
    assert calls["xreadgroup"] == [25000, 25000]
    assert calls["closed"] is True


def test_normalize_redis_url_handles_cli_copy_and_rejects_rest():
    import pytest

    assert gateway._normalize_redis_url('"rediss://default:pw@host:6379"') == "rediss://default:pw@host:6379"
    assert (
        gateway._normalize_redis_url("redis-cli --tls -u redis://default:pw@host:6379")
        == "rediss://default:pw@host:6379"
    )
    assert gateway._normalize_redis_url("") == ""
    assert gateway._normalize_redis_url('rediss://default:pw@host:6379",') == "rediss://default:pw@host:6379"
    with pytest.raises(ValueError, match="masked placeholder"):
        gateway._normalize_redis_url("rediss://default:****@host:6379")
    with pytest.raises(ValueError, match="NOT the https:// REST URL"):
        gateway._normalize_redis_url("https://my-db.upstash.io")


def test_groq_and_gemini_adapters_routing_and_embeddings(monkeypatch):
    import httpx

    monkeypatch.setenv("GROQ_API_KEY", "groq-test-key")
    monkeypatch.setenv("GEMINI_API_KEY", "gemini-test-key")
    monkeypatch.setenv("GROQ_MODEL", "openai/gpt-oss-20b")
    monkeypatch.setenv("GEMINI_MODEL", "gemini-3.1-flash-lite")
    monkeypatch.setenv("GEMINI_EMBEDDING_MODEL", "gemini-embedding-001")
    monkeypatch.setenv("TOMATO_PGVECTOR_DIM", "1536")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)

    names = providers.available_providers()
    assert "groq" in names and "gemini" in names
    assert providers.resolve_model("groq", "auto") == "openai/gpt-oss-20b"
    assert providers.resolve_model("gemini", "unknown-alias") == "gemini-3.1-flash-lite"
    assert gateway._provider_order("fastest", {"messages": []})[:2] == ["groq", "gemini"]

    captured = {}

    def fake_http(url, headers, payload):
        captured["url"] = url
        captured["auth"] = headers["Authorization"]
        captured["model"] = payload["model"]
        return {
            "id": "groq-1", "object": "chat.completion", "model": payload["model"],
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
        }

    with patch("app.providers._http_json", side_effect=fake_http):
        res = providers.complete("groq", {"model": "auto", "messages": [{"role": "user", "content": "hi"}]})
    assert captured["url"] == "https://api.groq.com/openai/v1/chat/completions"
    assert captured["auth"] == "Bearer groq-test-key"
    assert captured["model"] == "openai/gpt-oss-20b"
    assert res["choices"][0]["message"]["content"] == "hi"

    embed_seen = {}

    def embed_handler(request):
        embed_seen["url"] = str(request.url)
        embed_seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"data": [{"embedding": [0.6, 0.8]}], "usage": {"prompt_tokens": 4}})

    async_client = httpx.AsyncClient
    monkeypatch.setattr(
        providers.httpx, "AsyncClient",
        lambda **kwargs: async_client(transport=httpx.MockTransport(embed_handler), **kwargs),
    )
    vec, tokens = asyncio.run(providers.embed("hello", "gemini"))
    assert embed_seen["url"] == "https://generativelanguage.googleapis.com/v1beta/openai/embeddings"
    assert embed_seen["body"]["model"] == "gemini-embedding-001"
    assert embed_seen["body"]["dimensions"] == 1536
    assert tokens == 4 and abs(vec["0"] - 0.6) < 1e-6

    # Gemini defaults to minimal reasoning_effort for fast failover
    gemini_seen = {}

    def fake_gemini_http(_url, _headers, payload):
        gemini_seen.update(payload)
        return {
            "id": "gem-1", "object": "chat.completion", "model": payload["model"],
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
        }

    with patch("app.providers._http_json", side_effect=fake_gemini_http):
        providers.complete("gemini", {"model": "auto", "messages": [{"role": "user", "content": "hi"}]})
    assert gemini_seen["reasoning_effort"] == "minimal"

    # max_tokens is permitted for semantic caching
    assert gateway._cache_allowed({"model": "auto", "max_tokens": 128, "messages": [{"role": "user", "content": "hi"}]}) is True
