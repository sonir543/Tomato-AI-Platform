import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest

from app import db, gateway, main
from app.providers import ProviderError

ADMIN = {"X-Tomato-Admin-Token": "test-admin-token"}


def _completion(provider="mock"):
    return {
        "id": "test", "object": "chat.completion", "model": provider,
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 8, "completion_tokens": 4, "total_tokens": 12},
    }


def create_team(client, **settings):
    response = client.post("/api/eval/team", json=settings)
    assert response.status_code == 200, response.text
    return response.json()["api_key"]


def test_eval_hooks_stay_public_and_admin_plane_is_locked(client):
    assert client.get("/api/eval/providers").status_code == 200
    assert client.post("/api/eval/team", json={}).status_code == 200
    for path in ("/api/teams", "/api/dashboard", "/api/traces", "/api/prompts", "/api/evals", "/api/shadow"):
        response = client.get(path)
        assert response.status_code == 401, path
        assert response.json()["error"]["code"] == "authentication_error"
    assert client.get("/api/dashboard", headers=ADMIN).status_code == 200
    health = client.get("/health")
    assert health.headers["x-content-type-options"] == "nosniff"
    assert health.headers["x-frame-options"] == "DENY"
    assert "frame-ancestors 'none'" in health.headers["content-security-policy"]


def test_pii_patterns_for_indian_ids_and_hindi_digits(client):
    key = create_team(client)
    observed = {}

    def fake_complete(_provider, request):
        observed["messages"] = request["messages"]
        return _completion()

    content = "PAN ABCDE1234F aadhaar 1234 5678 9012 email a@b.co phone ९८७६५४३२१०"
    with patch("app.providers.complete", side_effect=fake_complete):
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "messages": [{"role": "user", "content": content}]},
        )
    assert response.status_code == 200, response.text
    serialized = json.dumps(observed["messages"])
    for secret in ("ABCDE1234F", "1234 5678 9012", "123456789012", "a@b.co", "9876543210", "९८७६५"):
        assert secret not in serialized
    assert "[PAN REDACTED]" in serialized
    assert "[AADHAAR REDACTED]" in serialized
    assert "[EMAIL REDACTED]" in serialized
    assert "[PHONE REDACTED]" in serialized
    body = response.text
    assert "9876543210" not in body
    assert "ABCDE1234F" not in body


def test_hindi_text_pii_redaction_and_non_pii_digits_preserved():
    redacted = gateway.redact(
        "मेरा नाम राहुल शर्मा है और मेरा फोन +91 98765 43210 तथा 09876543210 है। "
        "पता: 221B बेकर स्ट्रीट, दिल्ली। हम २ बजे मिलेंगे।"
    )
    assert "राहुल शर्मा" not in redacted
    assert "[NAME REDACTED]" in redacted
    assert "98765 43210" not in redacted
    assert "09876543210" not in redacted
    assert redacted.count("[PHONE REDACTED]") == 2
    assert "221B" not in redacted
    assert "[ADDRESS REDACTED]" in redacted
    assert "२ बजे" in redacted


def test_upi_and_luhn_card_redaction_with_counts():
    # Valid Luhn test card (4111 1111 1111 1111) + UPI handle; invalid card / order ID must stay intact
    text, count = gateway.redact_with_count(
        "UPI rohit.sharma@okaxis card 4111 1111 1111 1111 non-card 4111 1111 1111 1112 order ORD-1001"
    )
    assert "rohit.sharma@okaxis" not in text
    assert "[UPI REDACTED]" in text
    assert "4111 1111 1111 1111" not in text
    assert "[CARD REDACTED]" in text
    assert "4111 1111 1111 1112" in text
    assert "ORD-1001" in text
    assert count == 2


def test_cache_does_not_cross_order_ids_or_teams(client):
    key = create_team(client)
    first = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + key},
        json={"model": "auto", "messages": [{"role": "user", "content": "Where is order ORD-1001 today?"}]},
    )
    second = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + key},
        json={"model": "auto", "messages": [{"role": "user", "content": "Where is order ORD-1002 today?"}]},
    )
    assert first.status_code == second.status_code == 200
    assert first.json()["cache_hit"] is False
    assert second.json()["cache_hit"] is False
    other = create_team(client)
    isolated = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + other},
        json={"model": "auto", "messages": [{"role": "user", "content": "Where is order ORD-1001 today?"}]},
    )
    assert isolated.json()["cache_hit"] is False


def test_chaos_does_not_open_the_circuit(client):
    key = create_team(client)
    for _ in range(4):
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key, "X-Tomato-Chaos": "fail-provider=mock"},
            json={"model": "auto", "messages": [{"role": "user", "content": "Need a human to check this order."}]},
        )
        assert response.status_code == 200, response.text
        assert response.headers["x-tomato-fallback"] == "1"
    snapshot = gateway.circuit_snapshot()
    assert snapshot.get("mock", {}).get("state", "closed") == "closed"


def test_provider_timeout_status_falls_back(client, monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("TOMATO_PROVIDER_ATTEMPTS", "1")
    key = create_team(client)

    def fake(provider, _request):
        if provider == "mock":
            raise ProviderError("provider timed out", 408)
        return _completion(provider)

    with patch("app.providers.complete", side_effect=fake):
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "messages": [{"role": "user", "content": "Timeout fallback check"}]},
        )
    assert response.status_code == 200
    assert response.headers["x-tomato-fallback"] == "1"


def test_circuit_breaker_opens_and_probes(client, monkeypatch):
    monkeypatch.setenv("TOMATO_CIRCUIT_FAILURES", "2")
    monkeypatch.setenv("TOMATO_CIRCUIT_OPEN_SECONDS", "0.25")
    monkeypatch.setenv("TOMATO_PROVIDER_ATTEMPTS", "1")
    key = create_team(client)
    calls = []

    def fake(provider, _request):
        calls.append(provider)
        if provider == "mock":
            raise ProviderError("down", 503)
        return _completion(provider)

    with patch("app.providers.complete", side_effect=fake):
        assert client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "messages": [{"role": "user", "content": "one"}]},
        ).status_code == 200
        assert client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "messages": [{"role": "user", "content": "two"}]},
        ).status_code == 200
        calls.clear()
        open_response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "messages": [{"role": "user", "content": "three"}]},
        )
        assert open_response.status_code == 200
        assert calls == ["mock-backup"]
        assert gateway.circuit_snapshot()["mock"]["state"] == "open"
        time.sleep(0.3)
        calls.clear()
        probe = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "messages": [{"role": "user", "content": "four"}]},
        )
        assert probe.status_code == 200
        assert calls[0] == "mock"
        assert "mock-backup" in calls


def test_budget_reservation_is_atomic(client):
    key = create_team(client, budget_inr=0.003, token_budget=100000, rpm=50)

    def slow(_provider, _request):
        time.sleep(0.15)
        return _completion()

    def one(index):
        response = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "auto", "max_tokens": 256, "messages": [{"role": "user", "content": "budget race " + str(index)}]},
        )
        return response.status_code

    with patch("app.providers.complete", side_effect=slow):
        with ThreadPoolExecutor(max_workers=6) as pool:
            codes = list(pool.map(one, range(6)))
    assert codes.count(200) == 1, codes
    assert codes.count(429) == 5, codes


def test_refund_auth_and_team_isolation(client):
    denied = client.post("/api/agent/refund", json={"message": "Refund ORD-1001"})
    assert denied.status_code == 401
    key = create_team(client, rpm=10)
    cross = client.post(
        "/api/agent/refund",
        headers={"Authorization": "Bearer " + key},
        json={"team_id": "demo", "message": "Please refund order ORD-1001."},
    )
    assert cross.status_code == 403
    owned = client.post(
        "/api/agent/refund",
        headers=ADMIN,
        json={"team_id": "demo", "message": "Please issue a refund for order ORD-1003."},
    )
    assert owned.status_code == 200, owned.text
    assert "issued" in owned.json()["message"].lower()


def test_team_api_key_rotation_and_revocation(client):
    original_key = create_team(client)
    team_id = db.team_by_hash(main._key_hash(original_key))["id"]
    keys = client.get(f"/api/teams/{team_id}/keys", headers=ADMIN)
    assert keys.status_code == 200
    original_key_id = keys.json()["keys"][0]["id"]

    rotated = client.post(
        f"/api/teams/{team_id}/keys",
        headers=ADMIN,
        json={"name": "rotation smoke"},
    )
    assert rotated.status_code == 200
    new_key = rotated.json()["api_key"]
    request_body = {"model": "auto", "messages": [{"role": "user", "content": "key rotation smoke"}]}
    assert client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + original_key},
        json=request_body,
    ).status_code == 200
    assert client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + new_key},
        json=request_body,
    ).status_code == 200
    revoked = client.post(
        f"/api/teams/{team_id}/keys/{original_key_id}/revoke",
        headers=ADMIN,
    )
    assert revoked.status_code == 200
    revoked_key = next(
        item for item in client.get(f"/api/teams/{team_id}/keys", headers=ADMIN).json()["keys"]
        if item["id"] == original_key_id
    )
    assert revoked_key["revoked_at"] is not None
    assert client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + original_key},
        json=request_body,
    ).status_code == 401
    assert client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + new_key},
        json=request_body,
    ).status_code == 200


def test_database_transaction_rolls_back_partial_team_creation(client):
    team_id = "team_atomicity_test"
    with pytest.raises(sqlite3.IntegrityError):
        db.execute_transaction([
            ("INSERT INTO teams(id,name,key_hash) VALUES(?,?,?)", (team_id, "atomicity", "hash-one")),
            ("INSERT INTO teams(id,name,key_hash) VALUES(?,?,?)", (team_id, "duplicate", "hash-two")),
        ])
    assert db.fetchone("SELECT id FROM teams WHERE id=?", (team_id,)) is None


def test_team_rbac_scopes_keys_settings_and_token_revocation(client):
    api_key = create_team(client, name="RBAC team")
    team_id = db.team_by_hash(main._key_hash(api_key))["id"]
    owner_response = client.post(
        f"/api/teams/{team_id}/members",
        headers=ADMIN,
        json={"name": "team owner", "role": "owner"},
    )
    assert owner_response.status_code == 200
    owner = owner_response.json()
    owner_headers = {"Authorization": "Bearer " + owner["token"]}
    assert client.get(f"/api/teams/{team_id}/keys", headers=owner_headers).status_code == 200

    last_owner = client.post(
        f"/api/teams/{team_id}/members/{owner['member']['id']}/revoke",
        headers=owner_headers,
    )
    assert last_owner.status_code == 409

    viewer_response = client.post(
        f"/api/teams/{team_id}/members",
        headers=owner_headers,
        json={"name": "viewer", "role": "viewer"},
    )
    assert viewer_response.status_code == 200
    viewer = viewer_response.json()
    viewer_headers = {"Authorization": "Bearer " + viewer["token"]}
    assert client.get(f"/api/teams/{team_id}/keys", headers=viewer_headers).status_code == 200
    assert client.post(
        f"/api/teams/{team_id}/keys",
        headers=viewer_headers,
        json={"name": "forbidden"},
    ).status_code == 403
    assert client.patch(
        f"/api/teams/{team_id}",
        headers=viewer_headers,
        json={"policy": "quality"},
    ).status_code == 403

    another_key = create_team(client, name="Other RBAC team")
    another_id = db.team_by_hash(main._key_hash(another_key))["id"]
    assert client.get(f"/api/teams/{another_id}/keys", headers=viewer_headers).status_code == 401

    second_owner = client.post(
        f"/api/teams/{team_id}/members",
        headers=owner_headers,
        json={"name": "second owner", "role": "owner"},
    ).json()
    revoked = client.post(
        f"/api/teams/{team_id}/members/{owner['member']['id']}/revoke",
        headers={"Authorization": "Bearer " + second_owner["token"]},
    )
    assert revoked.status_code == 200
    assert client.get(f"/api/teams/{team_id}/keys", headers=owner_headers).status_code == 401


def test_refund_tool_uses_persistent_idempotent_order_store(client):
    before = main._execute_agent_tool("lookup_order", {"order_id": "ORD-1001"})
    assert before["order"]["refund_eligible"] == 1
    issued = main._execute_agent_tool("issue_refund", {"order_id": "ORD-1001"})
    assert issued == {"status": "refund_issued", "order_id": "ORD-1001", "amount_inr": 2499}
    repeated = main._execute_agent_tool("issue_refund", {"order_id": "ORD-1001"})
    assert repeated["status"] == "already_refunded"
    after = main._execute_agent_tool("lookup_order", {"order_id": "ORD-1001"})
    assert after["order"]["status"] == "refunded"
    assert after["order"]["refund_eligible"] == 0


def test_rejected_inputs(client, monkeypatch):
    with monkeypatch.context() as scoped:
        scoped.setenv("TOMATO_MAX_BODY_BYTES", "20")
        huge = client.post(
            "/api/eval/team",
            content=b'{"name":"this payload is over the tiny test limit"}',
            headers={"content-type": "application/json"},
        )
    assert huge.status_code == 413
    injected = client.patch("/api/teams/demo%27%20OR%201%3D1", headers=ADMIN, json={"policy": "quality"})
    assert injected.status_code == 404
    prompt = client.post("/api/prompts", headers=ADMIN, json={"name": "../etc/passwd", "content": "nope"})
    assert prompt.status_code == 400
    missing = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer does-not-exist"},
        json={"model": "auto", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert missing.status_code == 401


def test_chunked_request_body_limit(client, monkeypatch):
    with monkeypatch.context() as scoped:
        scoped.setenv("TOMATO_MAX_BODY_BYTES", "20")
        response = client.post(
            "/api/eval/team",
            content=iter([b'{"name":', b'"chunked request is too large"}']),
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 413
    assert response.headers["x-content-type-options"] == "nosniff"


def test_shadow_report_and_mcp_spend_tool(client):
    key = create_team(client, rpm=10)
    response = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + key, "X-Tomato-Shadow": "mock-backup"},
        json={"model": "auto", "messages": [{"role": "user", "content": "Compare this answer please."}]},
    )
    assert response.status_code == 200, response.text
    found = None
    for _ in range(30):
        report = client.get("/api/shadow", headers=ADMIN)
        assert report.status_code == 200
        runs = report.json()["runs"]
        found = next((row for row in runs if row["trace_id"] == response.headers["x-tomato-trace-id"]), None)
        if found:
            break
        time.sleep(0.05)
    assert found is not None
    assert found["shadow_provider"] == "mock-backup"
    assert "9876543210" not in json.dumps(found)
    for _ in range(20):
        if not gateway._background_threads:
            break
        time.sleep(0.01)
    assert not gateway._background_threads
    locked = client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert locked.status_code == 401
    listed = client.post("/mcp", headers=ADMIN, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert listed.status_code == 200
    names = [tool["name"] for tool in listed.json()["result"]["tools"]]
    assert "team_spend_leader" in names
    answer = client.post("/mcp", headers=ADMIN, json={
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {"name": "team_spend_leader", "arguments": {"window": "lifetime"}},
    })
    assert answer.status_code == 200
    assert "spent the most" in answer.json()["result"]["content"][0]["text"].lower()


def test_ab_policy_marks_variant(client):
    key = create_team(client, policy="ab", rpm=10)
    response = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer " + key},
        json={"model": "auto", "messages": [{"role": "user", "content": "Route this with the experiment."}]},
    )
    assert response.status_code == 200
    assert response.headers["x-tomato-ab"] in ("A", "B")


def test_production_requires_secrets_and_two_real_providers(monkeypatch):
    monkeypatch.setenv("TOMATO_ENV", "production")
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", "a-unique-admin-secret")
    monkeypatch.setenv("TOMATO_DEMO_KEY", "a-unique-demo-key")
    monkeypatch.setenv("TOMATO_ENABLE_EVAL_HOOKS", "0")
    monkeypatch.setenv("TOMATO_REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-test-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "anthropic-test-key")
    monkeypatch.setattr(db, "DATABASE_URL", "postgresql://tomato:secret@localhost/tomato")
    assert main._production_guard() is None

    monkeypatch.delenv("ANTHROPIC_API_KEY")
    with pytest.raises(RuntimeError, match="At least 2 real provider keys"):
        main._production_guard()

    # Groq + Gemini with Gemini embeddings satisfy production requirements
    monkeypatch.delenv("OPENAI_API_KEY")
    monkeypatch.setenv("GROQ_API_KEY", "groq-test-key")
    monkeypatch.setenv("GEMINI_API_KEY", "gemini-test-key")
    monkeypatch.setenv("TOMATO_CACHE_EMBEDDING_PROVIDER", "gemini")
    assert main._production_guard() is None


def test_production_routing_never_falls_back_to_mock(monkeypatch):
    monkeypatch.setenv("TOMATO_ENV", "production")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-test-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "anthropic-test-key")
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("TOMATO_MOCK_FALLBACK", raising=False)
    ordered = gateway._provider_order("cheapest", {"messages": []})
    assert ordered == ["openai", "anthropic"]
