import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import re
import secrets
import statistics
import threading
import time
import uuid
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from . import db, gateway, mcp_api, providers
from .trace_queue import RedisTraceQueue


logger = logging.getLogger("tomato")
TRACE_QUEUE_SIZE = int(os.getenv("TOMATO_TRACE_QUEUE_SIZE", "10000"))
POLICIES = gateway.POLICIES
PROMPT_NAME = re.compile(r"^[A-Za-z0-9._:-]{1,80}$")
_hook_windows = defaultdict(deque)
_hook_lock = threading.Lock()
def hooks_enabled():
    return os.getenv("TOMATO_ENABLE_EVAL_HOOKS", "1").lower() not in ("0", "false", "no")


def admin_token():
    return os.getenv("TOMATO_ADMIN_TOKEN", "tomato-local-admin")


def _key_hash(key):
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def _token_matches(presented):
    expected = admin_token().encode("utf-8")
    received = (presented or "").encode("utf-8")
    return hmac.compare_digest(hashlib.sha256(received).digest(), hashlib.sha256(expected).digest())


def _production_guard():
    if os.getenv("TOMATO_ENV", "development").lower() != "production":
        if admin_token() == "tomato-local-admin":
            logger.warning("TOMATO_ADMIN_TOKEN is the local default. Replace it before exposing this service.")
        return
    token = os.getenv("TOMATO_ADMIN_TOKEN", "")
    if token in ("", "tomato-local-admin", "changeme", "test-admin-token"):
        raise RuntimeError("TOMATO_ADMIN_TOKEN must be a unique secret when TOMATO_ENV=production")
    if os.getenv("TOMATO_DEMO_KEY", "tomato-local-demo-key") == "tomato-local-demo-key":
        raise RuntimeError("TOMATO_DEMO_KEY must be replaced when TOMATO_ENV=production")
    if not db._is_postgres():
        raise RuntimeError("TOMATO_DATABASE_URL must point to PostgreSQL in production")
    if not os.getenv("TOMATO_REDIS_URL"):
        raise RuntimeError("TOMATO_REDIS_URL is required in production")
    configured_providers = sum(
        bool(os.getenv(name))
        for name in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GROQ_API_KEY", "GEMINI_API_KEY")
    )
    if configured_providers < 2:
        raise RuntimeError(
            "At least 2 real provider keys are required in production "
            "(any pair from OPENAI_API_KEY, ANTHROPIC_API_KEY, GROQ_API_KEY, GEMINI_API_KEY)"
        )
    if gateway._embedding_provider() not in ("openai", "gemini"):
        raise RuntimeError("Production semantic caching requires openai or gemini model embeddings")
    if hooks_enabled() and os.getenv("TOMATO_ALLOW_PUBLIC_EVAL_HOOKS", "0").lower() not in ("1", "true", "yes"):
        raise RuntimeError(
            "Public eval hooks are refused in production. Set TOMATO_ENABLE_EVAL_HOOKS=0, "
            "or TOMATO_ALLOW_PUBLIC_EVAL_HOOKS=1 only on the scored evaluation deployment."
        )


def _ensure_demo_team():
    key = os.getenv("TOMATO_DEMO_KEY", "tomato-local-demo-key")
    key_hash = _key_hash(key)
    db.execute(
        """INSERT OR IGNORE INTO teams(id,name,key_hash,rpm,budget_inr,token_budget,blocked_topics,policy)
        VALUES('demo','Tomato Demo',?,120,100,1000000,'[]','cheapest')""",
        (key_hash,),
    )
    db.execute("UPDATE teams SET key_hash=? WHERE id='demo'", (key_hash,))
    db.execute(
        "UPDATE api_keys SET revoked_at=CURRENT_TIMESTAMP WHERE team_id='demo' AND key_hash<>?",
        (key_hash,),
    )
    db.execute(
        "INSERT OR IGNORE INTO api_keys(id,team_id,key_hash,name) VALUES(?,?,?,?)",
        ("key_demo_" + key_hash[:16], "demo", key_hash, "demo"),
    )
    db.invalidate_teams()
    if not db.fetchone("SELECT id FROM prompts WHERE name='refund-resolution'"):
        db.execute(
            "INSERT INTO prompts(name,version,content,variables,active) VALUES(?,?,?,?,1)",
            ("refund-resolution", 1,
             "You are Tomato's refund support agent. Check order eligibility before discussing or issuing a refund. Never promise a refund unless the issue_refund tool confirms it.",
             "[]"),
        )
        db.execute(
            "INSERT INTO prompts(name,version,content,variables,active) VALUES(?,?,?,?,0)",
            ("refund-resolution", 2,
             "You are Tomato's concise refund-resolution agent. Verify order status and eligibility using tools before deciding. Never claim a refund has been issued without tool confirmation.",
             "[]"),
        )
    if not db.fetchone("SELECT id FROM eval_datasets WHERE id='refund-baseline'"):
        db.execute(
            "INSERT INTO eval_datasets(id,name,cases) VALUES(?,?,?)",
            ("refund-baseline", "Refund baseline", json.dumps([
                {"input": "A package is late. What should support do?", "expected": "order"},
                {"input": "I was charged twice for one order.", "expected": "billing"},
            ])),
        )


async def _trace_worker(queue):
    if isinstance(queue, RedisTraceQueue):
        await queue.run(gateway.dispatch_background)
        return
    while True:
        item = await queue.get()
        try:
            await asyncio.to_thread(gateway.dispatch_background, item)
        except Exception:
            logger.exception("Could not persist asynchronous gateway record")
        finally:
            queue.task_done()


@asynccontextmanager
async def lifespan(app):
    _production_guard()
    logging.basicConfig(level=os.getenv("TOMATO_LOG_LEVEL", "INFO"))
    db.init_db()
    _ensure_demo_team()
    gateway.load_cache_from_db()
    if await gateway.initialize_runtime():
        block_ms = int(os.getenv("TOMATO_TRACE_BLOCK_MS", "5000"))
        claim_interval = float(os.getenv("TOMATO_TRACE_CLAIM_INTERVAL_SECONDS", "60"))
        app.state.trace_queue = RedisTraceQueue(
            gateway.redis_client(),
            maxsize=TRACE_QUEUE_SIZE,
            on_drop=gateway.record_trace_drop,
            worker_redis=gateway.create_worker_redis(block_ms),
            block_ms=block_ms,
            claim_interval_seconds=claim_interval,
        )
        await app.state.trace_queue.initialize()
    else:
        app.state.trace_queue = asyncio.Queue(maxsize=TRACE_QUEUE_SIZE)
    app.state.trace_worker = asyncio.create_task(_trace_worker(app.state.trace_queue))
    app.state.eval_tasks = set()
    yield
    if app.state.eval_tasks:
        await asyncio.gather(*app.state.eval_tasks, return_exceptions=True)
    await gateway.drain_background()
    if isinstance(app.state.trace_queue, RedisTraceQueue):
        await app.state.trace_queue.drain()
    else:
        await app.state.trace_queue.join()
    app.state.trace_worker.cancel()
    try:
        await app.state.trace_worker
    except asyncio.CancelledError:
        pass
    if isinstance(app.state.trace_queue, RedisTraceQueue):
        await app.state.trace_queue.close()
    await gateway.close_runtime()
    await asyncio.to_thread(db.close_pool)


_docs = None if os.getenv("TOMATO_ENV", "development").lower() == "production" else "/docs"
app = FastAPI(title="Tomato AI Platform", version="1.1.0", lifespan=lifespan, docs_url=_docs, redoc_url=None)
app.mount("/static", StaticFiles(directory=str(Path(__file__).parent / "static")), name="static")


def _error_body(message, code, status_code, headers=None):
    return JSONResponse(
        status_code=status_code,
        content={"error": {"message": message, "type": code, "code": code}},
        headers=headers or None,
    )


@app.middleware("http")
async def protect_transport(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; "
        "script-src 'self' 'unsafe-inline'; connect-src 'self'; base-uri 'self'; "
        "form-action 'self'; frame-ancestors 'none'"
    )
    response.headers["Cache-Control"] = response.headers.get("Cache-Control", "no-store")
    return response


class RequestBodyLimitMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        limit = int(os.getenv("TOMATO_MAX_BODY_BYTES", "1048576"))
        headers = dict(scope.get("headers", []))
        content_length = headers.get(b"content-length")
        if content_length:
            try:
                if int(content_length) > limit:
                    await self._reject(send, 413, "Request body is too large", "request_too_large")
                    return
            except ValueError:
                await self._reject(send, 400, "Invalid Content-Length", "invalid_request_error")
                return

        messages = []
        size = 0
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            if message["type"] != "http.request":
                continue
            size += len(message.get("body", b""))
            if size > limit:
                await self._reject(send, 413, "Request body is too large", "request_too_large")
                return
            messages.append(message)
            if not message.get("more_body", False):
                break

        index = 0

        async def replay_receive():
            nonlocal index
            if index < len(messages):
                message = messages[index]
                index += 1
                return message
            return await receive()

        await self.app(scope, replay_receive, send)

    @staticmethod
    async def _reject(send, status, message, code):
        body = json.dumps({"error": {"message": message, "type": code, "code": code}}).encode("utf-8")
        headers = [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode("ascii")),
            (b"x-content-type-options", b"nosniff"),
            (b"x-frame-options", b"DENY"),
            (b"referrer-policy", b"no-referrer"),
            (b"permissions-policy", b"camera=(), microphone=(), geolocation=()"),
            (b"content-security-policy", b"default-src 'self'; frame-ancestors 'none'"),
            (b"cache-control", b"no-store"),
        ]
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body})


app.add_middleware(RequestBodyLimitMiddleware)


@app.exception_handler(gateway.GatewayError)
async def gateway_error_handler(_request, error):
    return _error_body(str(error), error.code, error.status_code, headers=error.headers)


@app.exception_handler(HTTPException)
async def http_error_handler(_request, error):
    if isinstance(error.detail, dict) and "error" in error.detail:
        return JSONResponse(status_code=error.status_code, content=error.detail)
    message = error.detail if isinstance(error.detail, str) else "Request failed"
    code = "authentication_error" if error.status_code in (401, 403) else "invalid_request_error"
    return _error_body(message, code, error.status_code)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(_request, _error):
    return _error_body("Request body is invalid", "invalid_request_error", 400)


@app.exception_handler(Exception)
async def unhandled_error_handler(_request, _error):
    logger.exception("Unhandled request error")
    return _error_body("Internal server error", "internal_error", 500)


def _require_admin(x_tomato_admin_token, authorization):
    presented = x_tomato_admin_token or ""
    if not presented and authorization and authorization.lower().startswith("bearer "):
        candidate = authorization.split(" ", 1)[1].strip()
        if _token_matches(candidate):
            presented = candidate
    if not _token_matches(presented):
        raise HTTPException(401, "Admin token required")


def _require_team_role(team_id, x_tomato_admin_token, authorization, minimum_role="viewer"):
    bearer = ""
    if authorization and authorization.lower().startswith("bearer "):
        bearer = authorization.split(" ", 1)[1].strip()
    if _token_matches(x_tomato_admin_token) or _token_matches(bearer):
        return "platform_admin"
    if not bearer or len(bearer) > 256:
        raise HTTPException(401, "Team-scoped token required")
    member = db.fetchone(
        "SELECT role FROM team_members WHERE team_id=? AND token_hash=? AND revoked_at IS NULL",
        (team_id, _key_hash(bearer)),
    )
    if not member:
        raise HTTPException(401, "Invalid team-scoped token")
    rank = {"viewer": 1, "admin": 2, "owner": 3}
    if rank[member["role"]] < rank[minimum_role]:
        raise HTTPException(403, "Team role does not permit this operation")
    return member["role"]


async def _team_from_bearer(authorization):
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(401, "Bearer API key required")
    key = authorization.split(" ", 1)[1].strip()
    if not key or len(key) > 256:
        raise HTTPException(401, "Bearer API key required")
    team = await asyncio.to_thread(db.team_by_hash, _key_hash(key))
    if not team:
        raise HTTPException(401, "Invalid API key")
    return team


def _require_hooks():
    if not hooks_enabled():
        raise HTTPException(404, "Not found")


def _limit_hook(request):
    host = request.client.host if request.client else "unknown"
    now = time.monotonic()
    with _hook_lock:
        window = _hook_windows[host]
        while window and now - window[0] >= 60:
            window.popleft()
        if len(window) >= int(os.getenv("TOMATO_EVAL_HOOK_RPM", "120")):
            raise HTTPException(429, "Eval hook rate limit exceeded")
        window.append(now)


def _clean_name(value, fallback):
    if value is None:
        return fallback
    if not isinstance(value, str):
        raise HTTPException(400, "name must be a string")
    cleaned = "".join(character for character in value.strip() if character.isprintable())
    if not cleaned or len(cleaned) > 80:
        raise HTTPException(400, "name must be 1-80 printable characters")
    return cleaned


def _timing_headers(trace):
    headers = {
        "X-Tomato-Trace-Id": trace["id"],
        "X-Tomato-Provider": str(trace.get("provider") or ""),
        "X-Tomato-Cache": "hit" if trace.get("cache_hit") else "miss",
        "X-Tomato-Overhead-Ms": str(trace.get("overhead_ms", 0)),
        "X-Tomato-Provider-Ms": str(trace.get("provider_ms", 0)),
    }
    if trace.get("fallback"):
        headers["X-Tomato-Fallback"] = "1"
    if trace.get("ab_variant"):
        headers["X-Tomato-AB"] = trace["ab_variant"]
    return headers


@app.get("/")
async def index():
    return HTMLResponse(Path(__file__).parent.joinpath("static", "index.html").read_text(encoding="utf-8"))


@app.get("/health")
async def health():
    return {"status": "ok", "providers": providers.available_providers()}


def _normalize_policy(value, default="cheapest"):
    if value is None:
        return default
    if not isinstance(value, str):
        return None
    normalized = value.strip().lower().replace("_", " ").replace("-", " ")
    if normalized in ("best quality", "best"):
        return "quality"
    return normalized if normalized in POLICIES else None


def _parse_chaos_provider(header_value):
    if not header_value:
        return None
    for part in str(header_value).split(","):
        item = part.strip()
        if item.lower().startswith("fail-provider="):
            provider = item.split("=", 1)[1].strip()
            if provider:
                return provider
    return None


@app.get("/v1/models")
async def list_models(authorization: str = Header(default=None)):
    await _team_from_bearer(authorization)
    return {"object": "list", "data": providers.available_models()}


@app.post("/v1/chat/completions")
async def chat_completions(
    payload: dict,
    request: Request,
    authorization: str = Header(default=None),
    x_tomato_chaos: str = Header(default=""),
    x_tomato_shadow: str = Header(default=""),
):
    team = await _team_from_bearer(authorization)
    chaos_provider = _parse_chaos_provider(x_tomato_chaos)
    shadow_provider = x_tomato_shadow.strip() or None
    if shadow_provider and shadow_provider not in providers.available_providers():
        raise HTTPException(400, "Unknown shadow provider")
    if payload.get("stream"):
        events = gateway.stream_completion(
            team, payload, request.app.state.trace_queue,
            chaos_provider=chaos_provider, shadow_provider=shadow_provider,
        )
        try:
            first = await events.__anext__()
        except StopAsyncIteration:
            return StreamingResponse(iter(()), media_type="text/event-stream")
        try:
            event = json.loads(first[len("data: "):].strip())
            trace_id = event.get("id", "").removeprefix("chatcmpl-")
        except (json.JSONDecodeError, AttributeError):
            trace_id = ""

        async def event_stream():
            yield first
            async for event_data in events:
                yield event_data

        return StreamingResponse(
            event_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
                "X-Tomato-Trace-Id": trace_id,
                "X-Tomato-Cache": "miss",
            },
        )
    response, trace = await gateway.create_completion(
        team, payload, request.app.state.trace_queue,
        chaos_provider=chaos_provider, shadow_provider=shadow_provider,
    )
    headers = _timing_headers(trace)
    return JSONResponse(response, headers=headers)


@app.get("/api/eval/providers")
async def eval_providers():
    _require_hooks()
    return {"providers": providers.available_providers()}


@app.post("/api/eval/team")
async def create_eval_team(request: Request, payload: dict = None):
    _require_hooks()
    _limit_hook(request)
    payload = payload or {}
    if not isinstance(payload, dict):
        raise HTTPException(400, "JSON object expected")
    api_key = "tomato_" + secrets.token_urlsafe(28)
    team_id = "team_" + uuid.uuid4().hex[:12]
    blocked = payload.get("blocked_topics", [])
    if not isinstance(blocked, list) or not all(isinstance(item, str) and len(item) <= 80 for item in blocked):
        raise HTTPException(400, "blocked_topics must be an array of strings")
    if len(blocked) > 50:
        raise HTTPException(400, "blocked_topics is too large")
    try:
        rpm = max(1, min(100000, int(payload.get("rpm", 60))))
        budget = float(payload.get("budget_inr", 1000))
        token_budget = max(1, int(payload.get("token_budget", 1_000_000)))
    except (ValueError, TypeError):
        raise HTTPException(400, "rpm, budget_inr, and token_budget must be valid numbers")
    if not math.isfinite(budget) or budget < 0 or budget > 1_000_000_000:
        raise HTTPException(400, "budget_inr must be a finite non-negative number")
    policy = _normalize_policy(payload.get("policy", "cheapest")) or "cheapest"
    key_hash = _key_hash(api_key)
    db.execute_transaction([
        (
            """INSERT INTO teams(id,name,key_hash,rpm,budget_inr,token_budget,blocked_topics,policy)
            VALUES(?,?,?,?,?,?,?,?)""",
            (team_id, _clean_name(payload.get("name"), "Eval team"), key_hash, rpm, budget, token_budget,
             json.dumps(blocked), policy),
        ),
        (
            "INSERT INTO api_keys(id,team_id,key_hash,name) VALUES(?,?,?,?)",
            ("key_" + uuid.uuid4().hex[:16], team_id, key_hash, "initial"),
        ),
    ])
    db.invalidate_teams()
    return {"api_key": api_key}


@app.get("/api/teams")
async def list_teams(x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    return {"teams": db.fetchall(
        "SELECT id,name,rpm,budget_inr,spent_inr,token_budget,spent_tokens,blocked_topics,policy,created_at FROM teams ORDER BY created_at"
    )}


@app.patch("/api/teams/{team_id}")
async def update_team(team_id: str, payload: dict, x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_team_role(team_id, x_tomato_admin_token, authorization, "admin")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", team_id):
        raise HTTPException(404, "Team not found")
    team = db.fetchone("SELECT id FROM teams WHERE id=?", (team_id,))
    if not team:
        raise HTTPException(404, "Team not found")
    allowed = {"rpm", "budget_inr", "token_budget", "blocked_topics", "policy"}
    values = {key: payload[key] for key in allowed if key in payload}
    if not values:
        raise HTTPException(400, "No supported team settings supplied")
    try:
        if "rpm" in values:
            values["rpm"] = max(1, min(100000, int(values["rpm"])))
        if "budget_inr" in values:
            values["budget_inr"] = float(values["budget_inr"])
            if not math.isfinite(values["budget_inr"]) or values["budget_inr"] < 0:
                raise ValueError()
        if "token_budget" in values:
            values["token_budget"] = max(1, int(values["token_budget"]))
    except (ValueError, TypeError):
        raise HTTPException(400, "rpm, budget_inr, and token_budget must be valid values")
    if "blocked_topics" in values:
        if not isinstance(values["blocked_topics"], list) or not all(isinstance(item, str) and len(item) <= 80 for item in values["blocked_topics"]):
            raise HTTPException(400, "blocked_topics must be an array of strings")
        values["blocked_topics"] = json.dumps(values["blocked_topics"])
    if "policy" in values:
        normalized_policy = _normalize_policy(values["policy"], default=None)
        if not normalized_policy:
            raise HTTPException(400, "policy must be cheapest, fastest, quality, or ab")
        values["policy"] = normalized_policy
    assignments = ",".join(key + "=?" for key in values)
    db.execute("UPDATE teams SET " + assignments + " WHERE id=?", (*values.values(), team_id))
    db.invalidate_teams()
    return {"team": db.fetchone(
        "SELECT id,name,rpm,budget_inr,spent_inr,token_budget,spent_tokens,blocked_topics,policy FROM teams WHERE id=?",
        (team_id,),
    )}


@app.get("/api/teams/{team_id}/usage")
async def team_usage(
    team_id: str,
    x_tomato_admin_token: str = Header(default=""),
    authorization: str = Header(default=None),
):
    _require_team_role(team_id, x_tomato_admin_token, authorization, "viewer")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", team_id):
        raise HTTPException(404, "Team not found")
    snap = db.budget_snapshot(team_id)
    if not snap:
        raise HTTPException(404, "Team not found")
    stats = db.fetchone(
        """SELECT COUNT(*) AS requests,
        COALESCE(SUM(CASE WHEN error IS NOT NULL THEN 1 ELSE 0 END), 0) AS errors,
        COALESCE(SUM(cache_hit), 0) AS cache_hits,
        COALESCE(SUM(pii_redactions), 0) AS pii_redactions
        FROM traces WHERE team_id=?""",
        (team_id,),
    ) or {"requests": 0, "errors": 0, "cache_hits": 0, "pii_redactions": 0}
    return {
        "team_id": team_id,
        "budget_inr": snap["budget_inr"],
        "spent_inr": round(snap["spent_inr"], 8),
        "reserved_inr": round(snap["reserved_inr"], 8),
        "remaining_inr": round(max(0.0, snap["budget_inr"] - snap["spent_inr"] - snap["reserved_inr"]), 8),
        "token_budget": snap["token_budget"],
        "spent_tokens": snap["spent_tokens"],
        "reserved_tokens": snap["reserved_tokens"],
        "remaining_tokens": max(0, snap["token_budget"] - snap["spent_tokens"] - snap["reserved_tokens"]),
        **stats,
    }


@app.post("/api/circuits/{provider_name}/reset")
async def reset_circuit_endpoint(
    provider_name: str,
    x_tomato_admin_token: str = Header(default=""),
    authorization: str = Header(default=None),
):
    _require_admin(x_tomato_admin_token, authorization)
    if provider_name not in providers.available_providers():
        raise HTTPException(404, "Unknown provider")
    await gateway.reset_circuit(provider_name)
    return {"reset": True, "provider": provider_name, "circuits": await gateway.get_circuit_snapshot()}


@app.get("/api/teams/{team_id}/keys")
async def list_team_keys(
    team_id: str,
    x_tomato_admin_token: str = Header(default=""),
    authorization: str = Header(default=None),
):
    _require_team_role(team_id, x_tomato_admin_token, authorization, "viewer")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", team_id):
        raise HTTPException(404, "Team not found")
    if not db.fetchone("SELECT id FROM teams WHERE id=?", (team_id,)):
        raise HTTPException(404, "Team not found")
    return {"keys": db.fetchall(
        """SELECT id,team_id,name,created_at,revoked_at FROM api_keys
        WHERE team_id=? ORDER BY created_at DESC""",
        (team_id,),
    )}


@app.get("/api/teams/{team_id}/members")
async def list_team_members(
    team_id: str,
    x_tomato_admin_token: str = Header(default=""),
    authorization: str = Header(default=None),
):
    _require_team_role(team_id, x_tomato_admin_token, authorization, "viewer")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", team_id):
        raise HTTPException(404, "Team not found")
    if not db.fetchone("SELECT id FROM teams WHERE id=?", (team_id,)):
        raise HTTPException(404, "Team not found")
    return {"members": db.fetchall(
        """SELECT id,team_id,name,role,created_at,revoked_at FROM team_members
        WHERE team_id=? ORDER BY created_at DESC""",
        (team_id,),
    )}


@app.post("/api/teams/{team_id}/members")
async def create_team_member(
    team_id: str,
    payload: dict = None,
    x_tomato_admin_token: str = Header(default=""),
    authorization: str = Header(default=None),
):
    actor_role = _require_team_role(team_id, x_tomato_admin_token, authorization, "admin")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", team_id):
        raise HTTPException(404, "Team not found")
    if not db.fetchone("SELECT id FROM teams WHERE id=?", (team_id,)):
        raise HTTPException(404, "Team not found")
    payload = payload or {}
    role = payload.get("role", "viewer")
    if role not in ("owner", "admin", "viewer"):
        raise HTTPException(400, "role must be owner, admin, or viewer")
    if actor_role == "admin" and role != "viewer":
        raise HTTPException(403, "Team admins may only issue viewer tokens")
    if actor_role == "viewer":
        raise HTTPException(403, "Team role does not permit this operation")
    name = _clean_name(payload.get("name"), "team member")
    token = "tomato_team_" + secrets.token_urlsafe(32)
    member_id = "member_" + uuid.uuid4().hex[:16]
    db.execute(
        "INSERT INTO team_members(id,team_id,token_hash,name,role) VALUES(?,?,?,?,?)",
        (member_id, team_id, _key_hash(token), name, role),
    )
    return {"member": {"id": member_id, "name": name, "role": role}, "token": token}


@app.post("/api/teams/{team_id}/members/{member_id}/revoke")
async def revoke_team_member(
    team_id: str,
    member_id: str,
    x_tomato_admin_token: str = Header(default=""),
    authorization: str = Header(default=None),
):
    _require_team_role(team_id, x_tomato_admin_token, authorization, "owner")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", team_id) or not re.fullmatch(r"member_[a-f0-9]{16}", member_id):
        raise HTTPException(404, "Team member not found")
    if not db.revoke_team_member(team_id, member_id):
        raise HTTPException(409, "Cannot revoke the last active team owner or member is inactive")
    return {"revoked": True, "member_id": member_id}


@app.post("/api/teams/{team_id}/keys")
async def create_team_key(
    team_id: str,
    payload: dict = None,
    x_tomato_admin_token: str = Header(default=""),
    authorization: str = Header(default=None),
):
    _require_team_role(team_id, x_tomato_admin_token, authorization, "admin")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", team_id):
        raise HTTPException(404, "Team not found")
    if not db.fetchone("SELECT id FROM teams WHERE id=?", (team_id,)):
        raise HTTPException(404, "Team not found")
    payload = payload or {}
    name = _clean_name(payload.get("name"), "rotated")
    api_key = "tomato_" + secrets.token_urlsafe(28)
    key_id = "key_" + uuid.uuid4().hex[:16]
    db.execute(
        "INSERT INTO api_keys(id,team_id,key_hash,name) VALUES(?,?,?,?)",
        (key_id, team_id, _key_hash(api_key), name),
    )
    db.invalidate_teams()
    return {"key": {"id": key_id, "name": name}, "api_key": api_key}


@app.post("/api/teams/{team_id}/keys/{key_id}/revoke")
async def revoke_team_key(
    team_id: str,
    key_id: str,
    x_tomato_admin_token: str = Header(default=""),
    authorization: str = Header(default=None),
):
    _require_team_role(team_id, x_tomato_admin_token, authorization, "admin")
    key = db.fetchone(
        "SELECT id FROM api_keys WHERE id=? AND team_id=? AND revoked_at IS NULL",
        (key_id, team_id),
    )
    if not key:
        raise HTTPException(404, "Active API key not found")
    db.execute(
        "UPDATE api_keys SET revoked_at=CURRENT_TIMESTAMP WHERE id=? AND team_id=?",
        (key_id, team_id),
    )
    db.invalidate_teams()
    return {"revoked": True, "key_id": key_id}


def _percentile(values, fraction):
    if not values:
        return 0
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, int((len(ordered) - 1) * fraction))], 2)


@app.get("/api/dashboard")
async def dashboard(x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    teams = db.fetchall("SELECT id,name,spent_inr,budget_inr,spent_tokens,token_budget FROM teams")
    rows = db.fetchall(
        "SELECT team_id,latency_ms,provider_ms,overhead_ms,cost_inr,error,cache_hit,fallback,ab_variant,pii_redactions,schema_repaired FROM traces ORDER BY created_at DESC LIMIT 2000"
    )
    latencies = [row["latency_ms"] for row in rows]
    provider_times = [row["provider_ms"] for row in rows]
    overheads = [row["overhead_ms"] for row in rows]
    total = len(rows)
    cache_hits = sum(1 for row in rows if row["cache_hit"])
    traced_redactions = sum(int(row.get("pii_redactions") or 0) for row in rows)
    traced_repairs = sum(int(row.get("schema_repaired") or 0) for row in rows)
    grouped = {}
    ab_grouped = {}
    for row in rows:
        bucket = grouped.setdefault(row["team_id"], {"requests": 0, "errors": 0, "cache_hits": 0, "latencies": []})
        bucket["requests"] += 1
        bucket["errors"] += 1 if row["error"] else 0
        bucket["cache_hits"] += 1 if row["cache_hit"] else 0
        bucket["latencies"].append(row["latency_ms"])
        variant = row.get("ab_variant")
        if variant:
            ab_bucket = ab_grouped.setdefault(variant, {"requests": 0, "errors": 0, "latencies": [], "cost_inr": 0.0})
            ab_bucket["requests"] += 1
            ab_bucket["errors"] += 1 if row["error"] else 0
            ab_bucket["latencies"].append(row["latency_ms"])
            ab_bucket["cost_inr"] += float(row["cost_inr"] or 0.0)
    for team in teams:
        bucket = grouped.get(team["id"], {"requests": 0, "errors": 0, "cache_hits": 0, "latencies": []})
        team["requests"] = bucket["requests"]
        team["error_rate"] = round(bucket["errors"] / bucket["requests"], 4) if bucket["requests"] else 0
        team["cache_hit_rate"] = round(bucket["cache_hits"] / bucket["requests"], 4) if bucket["requests"] else 0
        team["p95_latency_ms"] = _percentile(bucket["latencies"], 0.95)
    ab_metrics = [
        {
            "variant": variant,
            "requests": bucket["requests"],
            "error_rate": round(bucket["errors"] / bucket["requests"], 4) if bucket["requests"] else 0,
            "avg_latency_ms": round(statistics.mean(bucket["latencies"]), 2) if bucket["latencies"] else 0,
            "p95_latency_ms": _percentile(bucket["latencies"], 0.95),
            "cost_inr": round(bucket["cost_inr"], 6),
        }
        for variant, bucket in sorted(ab_grouped.items())
    ]
    return {
        "teams": teams,
        "ab_metrics": ab_metrics,
        "metrics": {
            "requests": total,
            "p50_latency_ms": _percentile(latencies, 0.50),
            "p95_latency_ms": _percentile(latencies, 0.95),
            "p50_provider_ms": _percentile(provider_times, 0.50),
            "p95_provider_ms": _percentile(provider_times, 0.95),
            "p50_overhead_ms": _percentile(overheads, 0.50),
            "p95_overhead_ms": _percentile(overheads, 0.95),
            "error_rate": round(sum(1 for row in rows if row["error"]) / total, 4) if total else 0,
            "spend_inr": round(sum(row["spent_inr"] for row in teams), 4),
            "cache_hits": cache_hits,
            "cache_misses": max(0, total - cache_hits),
            "cache_hit_rate": round(cache_hits / total, 4) if total else 0,
            "trace_queue_depth": app.state.trace_queue.qsize(),
            "dropped_traces": gateway.TRACE_DROPS,
        },
        "guardrails": {
            "pii_redactions": max(gateway.PII_REDACTIONS, traced_redactions),
            "blocked_requests": gateway.BLOCKED_REQUESTS,
            "schema_repairs": max(gateway.SCHEMA_REPAIRS, traced_repairs),
            "pgvector_enabled": db.pgvector_enabled(),
        },
        "circuits": await gateway.get_circuit_snapshot(),
        "providers": providers.available_providers(),
        "recent_traces": db.fetchall(
            """SELECT id,team_id,route,provider,model,input_tokens,output_tokens,embedding_tokens,
            embedding_cost_inr,cost_inr,latency_ms,provider_ms,
            overhead_ms,cache_hit,fallback,error,ab_variant,pii_redactions,schema_repaired,created_at FROM traces ORDER BY created_at DESC LIMIT 12"""
        ),
    }


@app.get("/api/traces")
async def list_traces(team_id: str = None, limit: int = 100, x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    limit = max(1, min(500, limit))
    columns = """id,team_id,route,provider,model,input_tokens,output_tokens,embedding_tokens,
    embedding_cost_inr,cost_inr,latency_ms,provider_ms,overhead_ms,cache_hit,fallback,error,ab_variant,pii_redactions,schema_repaired,created_at"""
    if team_id:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", team_id):
            return {"traces": [], "dropped_traces": gateway.TRACE_DROPS}
        traces = db.fetchall(
            "SELECT " + columns + " FROM traces WHERE team_id=? ORDER BY created_at DESC LIMIT ?",
            (team_id, limit),
        )
    else:
        traces = db.fetchall("SELECT " + columns + " FROM traces ORDER BY created_at DESC LIMIT ?", (limit,))
    return {"traces": traces, "dropped_traces": gateway.TRACE_DROPS}


@app.get("/api/shadow")
async def list_shadow(x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    runs = db.fetchall("SELECT * FROM shadow_runs ORDER BY created_at DESC LIMIT 50")
    compared = len(runs)
    return {
        "runs": runs,
        "summary": {
            "compared": compared,
            "agreement_rate": round(sum(row["same_answer"] for row in runs) / compared, 4) if compared else 0,
            "shadow_spend_inr": round(sum(row["shadow_cost"] for row in runs), 6),
        },
    }


@app.get("/api/prompts")
async def list_prompts(x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    return {"prompts": db.fetchall("SELECT * FROM prompts ORDER BY name,version DESC")}


@app.post("/api/prompts")
async def create_prompt(payload: dict, x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    name, content = payload.get("name"), payload.get("content")
    if not isinstance(name, str) or not PROMPT_NAME.fullmatch(name.strip()):
        raise HTTPException(400, "name must be 1-80 characters from letters, numbers, dot, underscore, colon, or hyphen")
    if not isinstance(content, str) or not content or len(content) > 100_000:
        raise HTTPException(400, "content is required and must be under 100000 characters")
    existing = db.fetchone("SELECT COALESCE(MAX(version),0) AS version FROM prompts WHERE name=?", (name.strip(),))
    version = existing["version"] + 1
    variables = payload.get("variables", [])
    if not isinstance(variables, list) or not all(isinstance(item, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,40}", item) for item in variables):
        raise HTTPException(400, "variables must be an array of short names")
    db.execute("INSERT INTO prompts(name,version,content,variables,active) VALUES(?,?,?,?,0)",
               (name.strip(), version, content, json.dumps(variables)))
    return {"prompt": db.fetchone("SELECT * FROM prompts WHERE name=? AND version=?", (name.strip(), version))}


@app.post("/api/prompts/{name}/{version}/promote")
async def promote_prompt(name: str, version: int, x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    if not PROMPT_NAME.fullmatch(name):
        raise HTTPException(404, "Prompt version not found")
    if not db.fetchone("SELECT id FROM prompts WHERE name=? AND version=?", (name, version)):
        raise HTTPException(404, "Prompt version not found")
    db.execute("UPDATE prompts SET active=0 WHERE name=?", (name,))
    db.execute("UPDATE prompts SET active=1 WHERE name=? AND version=?", (name, version))
    return {"promoted": True, "name": name, "version": version}


def _score_eval_case(grading_mode, sample, answer, judge_model):
    expected = str(sample.get("expected", "")).strip()
    if grading_mode == "exact":
        return 1.0 if answer.strip().casefold() == expected.casefold() else 0.0
    if grading_mode == "llm_judge":
        judge_prompt = [
            {"role": "system", "content": 'You are a strict eval grader. Respond with JSON only: {"score": 0 or 1}.'},
            {"role": "user", "content": f"Expected concept: {expected}\nCandidate answer: {answer[:1000]}"},
        ]
        try:
            verdict = providers.complete(judge_model, {"model": "auto", "messages": judge_prompt, "response_format": {"type": "json_object"}})
            raw = (verdict.get("choices") or [{}])[0].get("message", {}).get("content", "")
            parsed = json.loads(raw)
            if "score" in parsed:
                return max(0.0, min(1.0, float(parsed["score"])))
        except Exception:
            pass
        return 1.0 if expected.casefold() in answer.casefold() else 0.0
    return 1.0 if expected.casefold() in answer.casefold() else 0.0


async def _run_eval(run_id, prompt_name, dataset, dataset_name, grading_mode="substring"):
    prompts = db.fetchall("SELECT * FROM prompts WHERE name=? ORDER BY version LIMIT 2", (prompt_name,))
    if len(prompts) < 2:
        prompts = [
            {"version": 1, "content": "You are a helpful Tomato support assistant. Answer clearly."},
            {"version": 2, "content": "You are a concise Tomato support assistant. Explain the next action."},
        ]
    provider_names = providers.available_providers()
    model_names = [name for name in gateway.REAL_PROVIDERS if name in provider_names]
    model_names.extend(name for name in ("mock", "mock-backup") if name in provider_names)
    model_names = model_names[:2]
    judge_model = model_names[0] if model_names else "mock"
    results = []
    for prompt in prompts:
        for model in model_names:
            scores = []
            elapsed = []
            total_cost = 0.0
            for sample in dataset[:40]:
                system_prompt = prompt["content"]
                if isinstance(sample.get("variables"), dict):
                    prompt_vars = json.loads(prompt.get("variables") or "[]") if isinstance(prompt.get("variables"), str) else (prompt.get("variables") or [])
                    system_prompt = _apply_variables(system_prompt, sample["variables"], prompt_vars)
                start = time.perf_counter()
                response = await asyncio.to_thread(
                    providers.complete, model,
                    {"model": "auto", "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": gateway.redact(sample["input"])},
                    ]},
                )
                elapsed.append((time.perf_counter() - start) * 1000)
                answer = gateway.redact(response.get("choices", [{}])[0].get("message", {}).get("content", ""))
                score = await asyncio.to_thread(_score_eval_case, grading_mode, sample, answer, judge_model)
                scores.append(score)
                prompt_tokens, completion_tokens = gateway._usage(response)
                total_cost += gateway._cost(model, prompt_tokens, completion_tokens)
            results.append({
                "prompt_version": prompt["version"], "model": model,
                "accuracy": round(sum(scores) / max(1, len(scores)), 4),
                "latency_ms": round(statistics.mean(elapsed), 2) if elapsed else 0,
                "p95_latency_ms": _percentile(elapsed, 0.95),
                "cost_inr": round(total_cost, 8),
                "grading_mode": grading_mode,
            })
    db.execute("UPDATE eval_runs SET result=?,status='complete' WHERE id=?",
               (json.dumps({"results": results, "dataset_size": min(len(dataset), 40),
                            "dataset_name": dataset_name, "grading_mode": grading_mode}), run_id))


async def _run_eval_safely(run_id, prompt_name, dataset, dataset_name, grading_mode="substring"):
    try:
        await _run_eval(run_id, prompt_name, dataset, dataset_name, grading_mode)
    except Exception:
        logger.exception("Evaluation run %s failed", run_id)
        db.execute(
            "UPDATE eval_runs SET result=?,status='failed' WHERE id=?",
            (json.dumps({"error": "evaluation_failed"}), run_id),
        )


@app.post("/api/evals/run")
async def start_eval(payload: dict = None, x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    params = payload or {}
    prompt_name = params.get("prompt_name", "refund-resolution")
    if not isinstance(prompt_name, str) or not PROMPT_NAME.fullmatch(prompt_name):
        raise HTTPException(400, "prompt_name is invalid")
    grading_mode = str(params.get("grading_mode", "substring")).strip().lower()
    if grading_mode not in ("substring", "exact", "llm_judge"):
        raise HTTPException(400, "grading_mode must be substring, exact, or llm_judge")
    if params.get("dataset") is not None:
        dataset = params["dataset"]
        dataset_name = _clean_name(params.get("dataset_name", "Ad hoc dataset"), "Ad hoc dataset")
        _validate_cases(dataset)
    else:
        dataset_id = params.get("dataset_id", "refund-baseline")
        if not isinstance(dataset_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", dataset_id):
            raise HTTPException(404, "Evaluation dataset not found")
        saved = db.fetchone("SELECT name,cases FROM eval_datasets WHERE id=?", (dataset_id,))
        if not saved:
            raise HTTPException(404, "Evaluation dataset not found")
        dataset = json.loads(saved["cases"])
        dataset_name = saved["name"]
    run_id = "eval_" + uuid.uuid4().hex[:16]
    db.execute(
        "INSERT INTO eval_runs(id,prompt_name,result,status) VALUES(?,?,?,?)",
        (run_id, prompt_name, json.dumps({"status": "running"}), "running"),
    )
    task = asyncio.create_task(_run_eval_safely(run_id, prompt_name, dataset, dataset_name, grading_mode))
    app.state.eval_tasks.add(task)
    task.add_done_callback(app.state.eval_tasks.discard)
    return {"run_id": run_id, "status": "running", "prompt_name": prompt_name, "grading_mode": grading_mode}


@app.get("/api/evals")
async def list_evals(x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    return {"runs": db.fetchall("SELECT * FROM eval_runs ORDER BY created_at DESC LIMIT 50")}


def _validate_cases(cases):
    if not isinstance(cases, list) or not cases or len(cases) > 100:
        raise HTTPException(400, "cases must be an array of 1 to 100 items")
    for case in cases:
        if not isinstance(case, dict) or not isinstance(case.get("input"), str) or not isinstance(case.get("expected"), str):
            raise HTTPException(400, "each case must contain string input and expected fields")
        if len(case["input"]) > 4000 or len(case["expected"]) > 500:
            raise HTTPException(400, "dataset case is too large")


@app.get("/api/eval/datasets")
async def list_eval_datasets(x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    rows = db.fetchall("SELECT * FROM eval_datasets ORDER BY created_at DESC")
    for row in rows:
        row["cases"] = json.loads(row["cases"])
    return {"datasets": rows}


@app.post("/api/eval/datasets")
async def create_eval_dataset(payload: dict, x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    cases = payload.get("cases")
    _validate_cases(cases)
    name = payload.get("name")
    if not isinstance(name, str) or not name.strip():
        raise HTTPException(400, "name is required")
    name = _clean_name(name, "dataset")
    dataset_id = "ds_" + uuid.uuid4().hex[:12]
    db.execute("INSERT INTO eval_datasets(id,name,cases) VALUES(?,?,?)",
               (dataset_id, name, json.dumps(cases)))
    return {"dataset": {"id": dataset_id, "name": name, "cases": cases}}


def _execute_agent_tool(name, arguments):
    if not isinstance(arguments, dict):
        arguments = {}
    if name == "lookup_order":
        order_id = str(arguments.get("order_id", "")).upper().replace(" ", "-")
        order = db.mock_order(order_id)
        if not order:
            return {"error": "Order not found", "available_orders": db.mock_order_ids()}
        return {"order": order}
    if name == "issue_refund":
        order_id = str(arguments.get("order_id", "")).upper().replace(" ", "-")
        return db.issue_mock_refund(order_id)
    return {"error": "Unknown tool"}


def _apply_variables(content, variables, required):
    if not isinstance(variables, dict):
        raise HTTPException(400, "variables must be an object")
    missing = [name for name in required if name not in variables]
    if missing:
        raise HTTPException(422, "Missing prompt variable: " + ", ".join(missing))

    def replace(match):
        name = match.group(1)
        if name not in variables:
            return match.group(0)
        return str(variables[name])[:500]

    return re.sub(r"\{\{\s*([A-Za-z0-9_-]{1,40})\s*\}\}", replace, content)


@app.post("/api/agent/refund")
async def refund_agent(
    payload: dict,
    request: Request,
    authorization: str = Header(default=None),
    x_tomato_admin_token: str = Header(default=""),
):
    if not isinstance(payload, dict):
        raise HTTPException(400, "JSON object expected")
    team_id = payload.get("team_id")
    if _token_matches(x_tomato_admin_token):
        if not isinstance(team_id, str) or not team_id:
            raise HTTPException(400, "team_id is required")
        team = db.team_by_id(team_id)
        if not team:
            raise HTTPException(404, "Team not found")
    else:
        team = await _team_from_bearer(authorization)
        if team_id and team_id != team["id"]:
            raise HTTPException(403, "API key does not belong to the requested team")
    user_message = payload.get("message")
    if not isinstance(user_message, str) or not user_message.strip() or len(user_message) > 8000:
        raise HTTPException(400, "message is required and must be under 8000 characters")
    active_prompt = db.fetchone(
        "SELECT content,variables FROM prompts WHERE name='refund-resolution' AND active=1 ORDER BY version DESC LIMIT 1"
    )
    prompt_content = active_prompt["content"] if active_prompt else (
        "You are Tomato's refund support agent. Check order eligibility before discussing or issuing a refund."
    )
    required_variables = json.loads(active_prompt["variables"]) if active_prompt else []
    prompt_content = _apply_variables(prompt_content, payload.get("variables", {}), required_variables)
    messages = [
        {"role": "system", "content": prompt_content},
        {"role": "user", "content": user_message},
    ]
    tools = [
        {"type": "function", "function": {"name": "lookup_order", "description": "Look up order status and refund eligibility.",
         "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}}},
        {"type": "function", "function": {"name": "issue_refund", "description": "Issue a refund for an eligible order.",
         "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}}},
    ]
    trace_ids = []
    for _ in range(4):
        chat_payload = {"model": "auto", "messages": messages, "tools": tools, "tool_choice": "auto"}
        response, trace = await gateway.create_completion(team, chat_payload, request.app.state.trace_queue)
        trace_ids.append(trace["id"])
        message = response.get("choices", [{}])[0].get("message", {})
        calls = message.get("tool_calls", [])
        if not calls:
            return {"message": gateway.redact(message.get("content", "") or ""), "trace_ids": trace_ids}
        messages.append(message)
        for call in calls:
            try:
                arguments = json.loads(call.get("function", {}).get("arguments", "{}"))
            except json.JSONDecodeError:
                arguments = {}
            output = _execute_agent_tool(call.get("function", {}).get("name"), arguments)
            messages.append({"role": "tool", "tool_call_id": call.get("id"), "content": json.dumps(output)})
    return {"message": "I could not complete this request safely. Please contact support.", "trace_ids": trace_ids}


@app.post("/mcp")
async def mcp_endpoint(payload: dict, x_tomato_admin_token: str = Header(default=""), authorization: str = Header(default=None)):
    _require_admin(x_tomato_admin_token, authorization)
    response = mcp_api.handle_rpc(payload)
    if response is None:
        return JSONResponse(status_code=202, content=None)
    return response
