import asyncio
import hashlib
import json
import logging
import math
import os
import re
import threading
import time
import unicodedata
import uuid
from collections import defaultdict, deque

from jsonschema import Draft202012Validator, SchemaError, ValidationError, validate

from . import db, providers


logger = logging.getLogger("tomato.gateway")
_DIGIT = r"[0-9०-९]"
_MOBILE_START = r"[6-9६-९]"
_CARD_RE = re.compile(r"(?<!\d)(?:\d[ -]?){13,19}(?!\d)")
_UPI_RE = re.compile(
    r"\b[A-Za-z0-9._-]{2,64}@(?:okaxis|oksbi|okicici|okhdfcbank|ybl|ibl|axl|paytm|upi|apl|fbl|kotak|icici|hdfcbank|sbi|freecharge|airtel|jio)\b",
    re.I,
)
_PII_PATTERNS = [
    (re.compile(r"\b[A-Z]{5}[0-9]{4}[A-Z]\b", re.I), "[PAN REDACTED]"),
    (re.compile(rf"(?<!{_DIGIT})(?<!{_DIGIT}[\s-]){_DIGIT}{{4}}[\s-]?{_DIGIT}{{4}}[\s-]?{_DIGIT}{{4}}(?!{_DIGIT})(?![\s-]{_DIGIT})"), "[AADHAAR REDACTED]"),
    (_UPI_RE, "[UPI REDACTED]"),
    (re.compile(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", re.I), "[EMAIL REDACTED]"),
    (re.compile(rf"(?<!{_DIGIT})(?:\+91[\s-]?|0)?{_MOBILE_START}{_DIGIT}{{4}}[\s-]?{_DIGIT}{{5}}(?!{_DIGIT})"), "[PHONE REDACTED]"),
    (re.compile(rf"(?<!{_DIGIT})\+{_DIGIT}{{10,15}}(?!{_DIGIT})"), "[PHONE REDACTED]"),
    (re.compile(r"(मेरा\s+नाम\s+)([^\s।,;.\n]+(?:\s+[^\s।,;.\n]+){0,2})(?=\s+(?:है|हैं|था|थी)(?=\s|$|[।,;.!?])|[।,;.!?]|$)"), r"\1[NAME REDACTED]"),
    (re.compile(r"(मेरा\s+पता\s+)([^।\n]+?)(?=\s+(?:है|हैं)(?=\s|$|[।,;.!?])|[।\n]|$)"), r"\1[ADDRESS REDACTED]"),
    (re.compile(r"(पता\s*[:\-]\s*)([^।\n]{4,100})"), r"\1[ADDRESS REDACTED]"),
]
_STOPWORDS = {
    "a", "an", "the", "of", "to", "for", "and", "or", "my", "your", "is", "was",
    "please", "help", "with", "that", "this", "me", "i", "we", "on", "in", "it",
}
_ANCHOR_RE = re.compile(r"\b(?:ord[-\s]?)?\d{3,}\b", re.I)
_requests_by_key = defaultdict(deque)
_rate_lock = threading.Lock()
_circuit = {}
_circuit_lock = threading.Lock()
_provider_latency_ms = {}
_background_threads = []
_background_lock = threading.Lock()
_cache_background_tasks = set()
_cache_lock = threading.Lock()
_redis = None
_exact_cache = {}
_semantic_cache = defaultdict(list)
_embedding_cache = {}
TRACE_DROPS = 0
PII_REDACTIONS = 0
BLOCKED_REQUESTS = 0
SCHEMA_REPAIRS = 0
POLICIES = ("cheapest", "fastest", "quality", "ab")
REAL_PROVIDERS = ("openai", "anthropic", "groq", "gemini")
PRICES_USD = {
    "openai": (0.15, 0.60),
    "anthropic": (0.80, 4.00),
    "groq": (0.05, 0.10),
    "gemini": (0.075, 0.30),
    "mock": (0.05, 0.10),
    "mock-backup": (0.05, 0.10),
}


class GatewayError(Exception):
    def __init__(self, message, status_code=400, code="invalid_request_error", headers=None):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.headers = headers or {}


class _CircuitOpen(providers.ProviderError):
    pass


def _normalize_redis_url(raw_url):
    url = (raw_url or "").strip().strip('"').strip("'").rstrip(";,")
    if not url:
        return ""
    uses_tls_flag = "--tls" in url
    if "redis://" in url or "rediss://" in url or "unix://" in url:
        for scheme in ("rediss://", "redis://", "unix://"):
            idx = url.find(scheme)
            if idx >= 0:
                url = url[idx:].split()[0].strip('"').strip("'").rstrip(";,")
                break
        if uses_tls_flag and url.startswith("redis://"):
            url = "rediss://" + url[len("redis://"):]
        from urllib.parse import urlsplit

        parsed = urlsplit(url)
        password = parsed.password or ""
        if "****" in password or "..." in password:
            raise ValueError(
                "TOMATO_REDIS_URL contains masked placeholder characters (**** or ...). "
                "Click the Copy icon in Upstash -> Connect -> Python to copy the real URL."
            )
        return url
    raise ValueError(
        "TOMATO_REDIS_URL must start with redis://, rediss://, or unix:// "
        "(in Upstash, copy the Redis URL from Connect -> Python/Node, NOT the https:// REST URL)"
    )


def _describe_redis_target(redis_url):
    from urllib.parse import urlsplit

    parsed = urlsplit(redis_url)
    return (
        f"scheme={parsed.scheme} host={parsed.hostname} port={parsed.port} "
        f"user={parsed.username!r} password_len={len(parsed.password or '')}"
    )


async def initialize_runtime():
    global _redis
    redis_url = _normalize_redis_url(os.getenv("TOMATO_REDIS_URL"))
    if not redis_url:
        return False
    from redis.asyncio import Redis
    from redis.exceptions import AuthenticationError

    _redis = Redis.from_url(
        redis_url,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
        health_check_interval=60,
    )
    try:
        await _redis.ping()
    except AuthenticationError as error:
        target = _describe_redis_target(redis_url)
        await _redis.aclose()
        _redis = None
        raise RuntimeError(
            f"Upstash/Redis rejected TOMATO_REDIS_URL ({target}). "
            "Copy the fresh full rediss://default:<password>@<host>:6379 URL from Upstash -> Connect -> Python "
            "into Render -> Environment -> TOMATO_REDIS_URL (check for typos, old password, or masked ****)."
        ) from error
    return True


def create_worker_redis(block_ms):
    redis_url = _normalize_redis_url(os.getenv("TOMATO_REDIS_URL"))
    if not redis_url:
        return _redis
    from redis.asyncio import Redis

    timeout = max(10.0, (block_ms / 1000.0) + 10.0)
    return Redis.from_url(
        redis_url,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=timeout,
        health_check_interval=60,
    )


async def close_runtime():
    global _redis
    if _redis is not None:
        await _redis.aclose()
        _redis = None


def redis_client():
    if _redis is None:
        raise RuntimeError("Redis runtime is not initialized")
    return _redis


def record_trace_drop():
    global TRACE_DROPS
    TRACE_DROPS += 1


def _luhn_valid(digits):
    total = 0
    reverse = digits[::-1]
    for index, ch in enumerate(reverse):
        num = int(ch)
        if index % 2 == 1:
            num *= 2
            if num > 9:
                num -= 9
        total += num
    return total % 10 == 0


def _redact_card(match):
    raw = match.group(0)
    digits = re.sub(r"\D", "", raw)
    if 13 <= len(digits) <= 19 and _luhn_valid(digits):
        return "[CARD REDACTED]"
    return raw


def redact_with_count(value):
    if isinstance(value, str):
        normalized = unicodedata.normalize("NFKC", value)
        total = 0
        # Run Luhn-checked payment card redaction before Aadhaar so 16-digit cards aren't split.
        def _card_sub(m):
            nonlocal total
            out = _redact_card(m)
            if out != m.group(0):
                total += 1
            return out
        normalized = _CARD_RE.sub(_card_sub, normalized)
        for pattern, replacement in _PII_PATTERNS:
            normalized, count = pattern.subn(replacement, normalized)
            total += count
        return normalized, total
    if isinstance(value, list):
        total = 0
        out = []
        for item in value:
            redacted, count = redact_with_count(item)
            out.append(redacted)
            total += count
        return out, total
    if isinstance(value, dict):
        total = 0
        out = {}
        for key, item in value.items():
            redacted, count = redact_with_count(item)
            out[key] = redacted
            total += count
        return out, total
    return value, 0


def redact(value):
    redacted, _count = redact_with_count(value)
    return redacted


def _content_text(messages):
    parts = []
    for message in messages:
        if not isinstance(message, dict):
            continue
        content = message.get("content", "")
        if isinstance(content, list):
            parts.append(json.dumps(content, ensure_ascii=False))
        else:
            parts.append(str(content))
    return "\n".join(parts)


def _embedding(text):
    tokens = re.findall(r"[a-z0-9]+", text.lower())
    features = defaultdict(float)
    for token in tokens:
        features[token] += 1.0
        for index in range(max(0, len(token) - 2)):
            features["~" + token[index:index + 3]] += 0.25
    norm = math.sqrt(sum(value * value for value in features.values())) or 1.0
    return {key: value / norm for key, value in features.items()}


def _embedding_provider():
    if os.getenv("TOMATO_ENV", "development").lower() == "production":
        default = "gemini" if os.getenv("GEMINI_API_KEY") and not os.getenv("OPENAI_API_KEY") else "openai"
    else:
        default = "local"
    return os.getenv("TOMATO_CACHE_EMBEDDING_PROVIDER", default).strip().lower()


def _embedding_model():
    provider = _embedding_provider()
    if provider == "openai":
        return "openai:" + os.getenv("OPENAI_EMBEDDING_MODEL", "text-embedding-3-small")
    if provider == "gemini":
        return "gemini:" + os.getenv("GEMINI_EMBEDDING_MODEL", "gemini-embedding-001")
    return "local:hash-trigram-v1"


async def _cache_embedding(team_id, text):
    provider = _embedding_provider()
    if provider == "local":
        return _embedding(text), 0, 0.0
    if provider not in ("openai", "gemini"):
        raise GatewayError("Unsupported semantic-cache embedding provider", 503, "embedding_provider_error")

    cache_id = hashlib.sha256(
        (team_id + "\0" + _embedding_model() + "\0" + text).encode("utf-8")
    ).hexdigest()
    now = time.time()
    with _cache_lock:
        cached = _embedding_cache.get(cache_id)
        if cached and cached[0] > now:
            return cached[1], 0, 0.0

    estimated_tokens = max(1, len(text) // 4)
    rate = float(os.getenv("TOMATO_EMBEDDING_PRICE_USD_PER_MILLION", "0.02"))
    estimated_cost = estimated_tokens * rate * _usd_inr() / 1_000_000
    allowed = await asyncio.to_thread(db.reserve_budget, team_id, estimated_cost, estimated_tokens)
    if not allowed:
        raise GatewayError("Team budget would be exceeded by semantic-cache embedding", 429, "budget_exceeded")
    try:
        vector, tokens = await (providers.embed(text) if provider == "openai" else providers.embed(text, provider))
    except providers.ProviderError as error:
        await asyncio.to_thread(db.settle_budget, team_id, estimated_cost, estimated_tokens, 0, 0)
        logger.warning(
            "Semantic-cache embedding unavailable; bypassing semantic lookup (status=%s)",
            error.status_code,
        )
        with _cache_lock:
            _embedding_cache[cache_id] = (now + 5, None)
        return None, 0, 0.0

    cost = tokens * rate * _usd_inr() / 1_000_000
    await asyncio.to_thread(db.settle_budget, team_id, estimated_cost, estimated_tokens, cost, tokens)
    with _cache_lock:
        if len(_embedding_cache) >= 2000:
            _embedding_cache.pop(next(iter(_embedding_cache)))
        _embedding_cache[cache_id] = (now + max(1, int(os.getenv("TOMATO_CACHE_TTL_SECONDS", "300"))), vector)
    return vector, tokens, cost


def _similarity(left, right):
    return sum(value * right.get(key, 0.0) for key, value in left.items())


def _content_tokens(text):
    return [token for token in re.findall(r"[a-z0-9]+", text.lower()) if token not in _STOPWORDS and not token.isdigit()]


def _anchors(text):
    return sorted({match.group(0).replace(" ", "").lower() for match in _ANCHOR_RE.finditer(text)})


def _jaccard(left, right):
    a, b = set(left), set(right)
    if not a and not b:
        return 1.0
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def _cache_key(team_id, model, policy, request):
    stable = {key: request.get(key) for key in ("messages", "model", "temperature", "top_p", "max_tokens")}
    stable["model"] = model
    raw = json.dumps(stable, sort_keys=True, ensure_ascii=False)
    scope = hashlib.sha256(json.dumps([model, policy, _embedding_model()]).encode("utf-8")).hexdigest()[:16]
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return team_id, scope + ":" + digest, scope, raw


def _cache_allowed(request):
    allowed_fields = {"model", "messages", "temperature", "top_p", "max_tokens", "stream"}
    temperature = request.get("temperature", 0)
    return (
        not request.get("stream")
        and not request.get("tools")
        and not request.get("tool_choice")
        and not request.get("response_format")
        and temperature in (0, 0.0, None)
        and set(request).issubset(allowed_fields)
    )


def _message_blob(request):
    return json.dumps(request.get("messages", []), sort_keys=True, ensure_ascii=False)


def load_cache_from_db():
    now = time.time()
    rows = db.fetchall(
        """SELECT team_id, cache_key, embedding, response, expires_at, anchors, tokens
        FROM cache_entries WHERE expires_at > ? ORDER BY id DESC LIMIT 2000""",
        (now,),
    )
    exact = {}
    semantic = defaultdict(list)
    for row in rows:
        identity = (row["team_id"], row["cache_key"])
        if identity in exact:
            continue
        scope = row["cache_key"].split(":", 1)[0]
        item = {
            "team_id": row["team_id"],
            "cache_key": row["cache_key"],
            "scope": scope,
            "embedding": json.loads(row["embedding"]),
            "response": row["response"],
            "expires_at": row["expires_at"],
            "anchors": json.loads(row["anchors"] or "[]"),
            "tokens": json.loads(row["tokens"] or "[]"),
        }
        exact[identity] = item
        bucket = semantic[(row["team_id"], scope)]
        if len(bucket) < 100:
            bucket.append(item)
    with _cache_lock:
        _exact_cache.clear()
        _exact_cache.update(exact)
        _semantic_cache.clear()
        _semantic_cache.update(semantic)


def clear_runtime_state():
    with _rate_lock:
        _requests_by_key.clear()
    with _circuit_lock:
        _circuit.clear()
    with _cache_lock:
        _exact_cache.clear()
        _semantic_cache.clear()
        _embedding_cache.clear()
    _provider_latency_ms.clear()


def _cache_get_local(team_id, model, policy, request, allow_semantic, query_embedding=None):
    if not _cache_allowed(request):
        return None
    team, key, scope, _ = _cache_key(team_id, model, policy, request)
    now = time.time()
    blob = _message_blob(request)
    anchors = _anchors(blob)
    tokens = _content_tokens(blob)
    with _cache_lock:
        exact = _exact_cache.get((team, key))
        if exact and exact["expires_at"] > now:
            return json.loads(exact["response"])
        if not allow_semantic or query_embedding is None:
            return None
        threshold = float(os.getenv("TOMATO_CACHE_THRESHOLD", "0.94"))
        lexical_floor = float(os.getenv("TOMATO_CACHE_JACCARD", "0.82"))
        best = None
        best_score = threshold
        for entry in _semantic_cache.get((team, scope), []):
            if entry["expires_at"] <= now:
                continue
            if entry["anchors"] != anchors:
                continue
            lexical = _jaccard(tokens, entry["tokens"])
            if _embedding_provider() == "local" and lexical < lexical_floor:
                continue
            score = _similarity(query_embedding, entry["embedding"])
            if score >= best_score:
                best = entry
                best_score = score
        if best:
            return json.loads(best["response"])
    return None


def _redis_cache_prefix(team_id, scope):
    team_scope = hashlib.sha256(team_id.encode("utf-8")).hexdigest()
    return "tomato:cache:" + team_scope + ":" + scope


async def _cache_get(team_id, model, policy, request, allow_semantic):
    cached = _cache_get_local(team_id, model, policy, request, False)
    if cached is not None:
        return cached, 0, 0.0, None
    if not allow_semantic or not _cache_allowed(request):
        return None, 0, 0.0, None

    team, key, scope, _ = _cache_key(team_id, model, policy, request)
    prefix = _redis_cache_prefix(team, scope)
    digest = key.split(":", 1)[1]
    if _redis is not None:
        cached = await _redis.get(prefix + ":exact:" + digest)
        if cached:
            return json.loads(cached), 0, 0.0, None

    blob = _message_blob(request)
    try:
        query_embedding, embedding_tokens, embedding_cost = await _cache_embedding(team, blob)
    except GatewayError:
        raise
    if query_embedding is None:
        return None, 0, 0.0, None
    cached = _cache_get_local(team_id, model, policy, request, True, query_embedding)
    if cached is not None:
        return cached, embedding_tokens, embedding_cost, query_embedding
    if db.pgvector_enabled():
        threshold = float(os.getenv("TOMATO_CACHE_THRESHOLD", "0.94"))
        pg_hit = await asyncio.to_thread(
            db.search_cache_pgvector, team, scope, query_embedding, _anchors(blob), threshold, time.time()
        )
        if pg_hit is not None:
            return pg_hit, embedding_tokens, embedding_cost, query_embedding
    if _redis is None:
        return None, embedding_tokens, embedding_cost, query_embedding

    now = time.time()
    anchors = _anchors(blob)
    tokens = _content_tokens(blob)
    threshold = float(os.getenv("TOMATO_CACHE_THRESHOLD", "0.94"))
    lexical_floor = float(os.getenv("TOMATO_CACHE_JACCARD", "0.82"))
    index = prefix + ":semantic"
    entry_keys = await _redis.zrevrange(index, 0, 99)
    if not entry_keys:
        return None, embedding_tokens, embedding_cost, query_embedding
    pipe = _redis.pipeline()
    for entry_key in entry_keys:
        pipe.hgetall(entry_key)
    for entry in await pipe.execute():
        if not entry or float(entry.get("expires_at", "0")) <= now:
            continue
        entry_anchors = json.loads(entry.get("anchors", "[]"))
        if entry_anchors != anchors:
            continue
        entry_tokens = json.loads(entry.get("tokens", "[]"))
        if _embedding_provider() == "local" and _jaccard(tokens, entry_tokens) < lexical_floor:
            continue
        embedding = json.loads(entry.get("embedding", "{}"))
        if _similarity(query_embedding, embedding) >= threshold:
            return json.loads(entry["response"]), embedding_tokens, embedding_cost, query_embedding
    return None, embedding_tokens, embedding_cost, query_embedding


def _remember_cache(team, key, scope, embedding, response_json, expires_at, anchors, tokens):
    item = {
        "team_id": team,
        "cache_key": key,
        "scope": scope,
        "embedding": embedding,
        "response": response_json,
        "expires_at": expires_at,
        "anchors": anchors,
        "tokens": tokens,
    }
    with _cache_lock:
        _exact_cache[(team, key)] = item
        bucket = _semantic_cache[(team, scope)]
        bucket.append(item)
        if len(bucket) > 100:
            del bucket[:-100]


async def _cache_put(
    team_id, model, policy, request, response, allow_semantic, trace_queue, embedding=None
):
    if not allow_semantic or not _cache_allowed(request):
        return
    team, key, scope, _ = _cache_key(team_id, model, policy, request)
    ttl = max(1, int(os.getenv("TOMATO_CACHE_TTL_SECONDS", "300")))
    blob = _message_blob(request)
    if embedding is None:
        embedding, _, _ = await _cache_embedding(team_id, blob)
    if embedding is None:
        return
    anchors = _anchors(blob)
    tokens = _content_tokens(blob)
    response_json = json.dumps(response)
    expires_at = time.time() + ttl
    _remember_cache(team, key, scope, embedding, response_json, expires_at, anchors, tokens)
    job = {
        "kind": "cache_put",
        "team_id": team,
        "cache_key": key,
        "embedding": json.dumps(embedding),
        "response": response_json,
        "expires_at": expires_at,
        "anchors": json.dumps(anchors),
        "tokens": json.dumps(tokens),
    }
    try:
        trace_queue.put_nowait(job)
    except asyncio.QueueFull:
        record_trace_drop()
    if _redis is not None:
        task = asyncio.create_task(_write_redis_cache(team, key, scope, job, ttl))
        _cache_background_tasks.add(task)
        task.add_done_callback(_cache_background_tasks.discard)
        task.add_done_callback(_log_cache_write_error)


async def _write_redis_cache(team_id, cache_key, scope, item, ttl):
    prefix = _redis_cache_prefix(team_id, scope)
    digest = cache_key.split(":", 1)[1]
    exact_key = prefix + ":exact:" + digest
    entry_key = prefix + ":entry:" + digest
    pipe = _redis.pipeline()
    pipe.set(exact_key, item["response"], ex=ttl)
    pipe.hset(entry_key, mapping={
        "embedding": item["embedding"],
        "response": item["response"],
        "expires_at": item["expires_at"],
        "anchors": item["anchors"],
        "tokens": item["tokens"],
    })
    pipe.expire(entry_key, ttl)
    pipe.zadd(prefix + ":semantic", {entry_key: item["expires_at"]})
    pipe.zremrangebyrank(prefix + ":semantic", 0, -101)
    pipe.expire(prefix + ":semantic", ttl * 2)
    await pipe.execute()


def _log_cache_write_error(task):
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logger.error("Could not write shared semantic cache", exc_info=(type(error), error, error.__traceback__))


def _provider_order(policy, request):
    ready = providers.available_providers()
    real = [name for name in ready if name in REAL_PROVIDERS]
    mocks = [name for name in ("mock", "mock-backup") if name in ready]
    if not real:
        ordered = list(mocks)
        if policy == "fastest" and any(name in _provider_latency_ms for name in ordered):
            ordered.sort(key=lambda name: (_provider_latency_ms.get(name, float("inf")), mocks.index(name)))
    else:
        quality_env = [name.strip() for name in os.getenv("TOMATO_QUALITY_ORDER", "anthropic,openai,gemini,groq").split(",") if name.strip()]
        cheapest_order = sorted(
            REAL_PROVIDERS,
            key=lambda name: sum(PRICES_USD.get(name, (1.0, 1.0))),
        )
        defaults = {
            "cheapest": cheapest_order,
            "fastest": ["groq", "gemini", "anthropic", "openai"],
            "quality": quality_env or ["anthropic", "openai", "gemini", "groq"],
            "ab": list(REAL_PROVIDERS),
        }.get(policy, cheapest_order)
        ordered = [name for name in defaults if name in real]
        for fallback_real in real:
            if fallback_real not in ordered:
                ordered.append(fallback_real)
        if policy == "fastest" and any(name in _provider_latency_ms for name in ordered):
            ordered.sort(key=lambda name: (_provider_latency_ms.get(name, float("inf")), defaults.index(name) if name in defaults else 9))
        mock_fallback = os.getenv(
            "TOMATO_MOCK_FALLBACK",
            "0" if os.getenv("TOMATO_ENV", "development").lower() == "production" else "1",
        )
        if mock_fallback.lower() not in ("0", "false", "no"):
            ordered.extend(mocks)
    if policy == "ab" and len(ordered) >= 2:
        raw = json.dumps(request.get("messages", []), sort_keys=True, ensure_ascii=False)
        if hashlib.sha256(raw.encode("utf-8")).digest()[0] % 2:
            ordered = [ordered[1], ordered[0], *ordered[2:]]
    return ordered


async def _request_limit(team):
    key_hash = team["key_hash"]
    if _redis is not None:
        allowed = await _redis.eval(
            """
            local now = tonumber(ARGV[1])
            local cutoff = now - tonumber(ARGV[2])
            redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, cutoff)
            local count = redis.call('ZCARD', KEYS[1])
            if count >= tonumber(ARGV[3]) then return 0 end
            redis.call('ZADD', KEYS[1], now, ARGV[4])
            redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]) + 1000)
            return 1
            """,
            1,
            "tomato:rpm:" + key_hash,
            int(time.time() * 1000),
            60000,
            int(team["rpm"]),
            uuid.uuid4().hex,
        )
        if not allowed:
            raise GatewayError(
                "Per-key requests-per-minute limit exceeded", 429, "rate_limit_error",
                headers={"Retry-After": "60"},
            )
        return
    now = time.monotonic()
    with _rate_lock:
        window = _requests_by_key[key_hash]
        while window and now - window[0] >= 60:
            window.popleft()
        if len(window) >= int(team["rpm"]):
            raise GatewayError(
                "Per-key requests-per-minute limit exceeded", 429, "rate_limit_error",
                headers={"Retry-After": "60"},
            )
        window.append(now)


def _circuit_params():
    failures = max(1, int(os.getenv("TOMATO_CIRCUIT_FAILURES", "3")))
    seconds = max(0.05, float(os.getenv("TOMATO_CIRCUIT_OPEN_SECONDS", "15")))
    return failures, seconds


def circuit_snapshot():
    now = time.monotonic()
    with _circuit_lock:
        view = {}
        for name, state in _circuit.items():
            phase = state["state"]
            if phase == "open" and state["open_until"] <= now:
                phase = "half_open"
            view[name] = {
                "state": phase,
                "consecutive_failures": state["failures"],
                "open_for_ms": max(0, round((state["open_until"] - now) * 1000, 1)) if phase == "open" else 0,
            }
        return view


async def get_circuit_snapshot():
    if _redis is None:
        return circuit_snapshot()
    result = {}
    now = time.time()
    for name in providers.available_providers():
        state = await _redis.hgetall("tomato:circuit:" + name)
        if not state:
            continue
        phase = state.get("state", "closed")
        open_until = float(state.get("open_until", "0"))
        if phase == "open" and open_until <= now:
            phase = "half_open"
        result[name] = {
            "state": phase,
            "consecutive_failures": int(state.get("failures", "0")),
            "open_for_ms": max(0, round((open_until - now) * 1000, 1)) if phase == "open" else 0,
        }
    return result


async def _allow_provider(name):
    threshold, _seconds = _circuit_params()
    if _redis is not None:
        result = await _redis.eval(
            """
            local state = redis.call('HGET', KEYS[1], 'state')
            local now = tonumber(ARGV[1])
            if not state or state == 'closed' then
              redis.call('HSET', KEYS[1], 'state', 'closed', 'failures', 0, 'probe', 0)
              return 'closed'
            end
            if state == 'open' then
              local until_time = tonumber(redis.call('HGET', KEYS[1], 'open_until') or '0')
              if until_time > now then return 'open' end
              redis.call('HSET', KEYS[1], 'state', 'half_open', 'probe', 1)
              return 'probe'
            end
            if redis.call('HGET', KEYS[1], 'probe') == '1' then return 'open' end
            redis.call('HSET', KEYS[1], 'probe', 1)
            return 'probe'
            """,
            1,
            "tomato:circuit:" + name,
            time.time(),
            threshold,
        )
        if result == "open":
            raise _CircuitOpen("Circuit breaker is open", 503)
        return result
    now = time.monotonic()
    with _circuit_lock:
        state = _circuit.setdefault(name, {"state": "closed", "failures": 0, "open_until": 0, "probe": False})
        if state["state"] == "closed":
            return "closed"
        if state["state"] == "open":
            if state["open_until"] > now:
                raise _CircuitOpen("Circuit breaker is open", 503)
            state["state"] = "half_open"
            state["probe"] = True
            return "probe"
        if state["probe"]:
            raise _CircuitOpen("Circuit breaker is half-open", 503)
        state["probe"] = True
        return "probe"


async def reset_circuit(name):
    with _circuit_lock:
        _circuit[name] = {"state": "closed", "failures": 0, "open_until": 0, "probe": False}
    if _redis is not None:
        await _redis.hset("tomato:circuit:" + name, mapping={
            "state": "closed", "failures": 0, "open_until": 0, "probe": 0,
        })


async def _record_success(name, elapsed_ms):
    previous = _provider_latency_ms.get(name)
    _provider_latency_ms[name] = elapsed_ms if previous is None else previous * 0.8 + elapsed_ms * 0.2
    with _circuit_lock:
        _circuit[name] = {"state": "closed", "failures": 0, "open_until": 0, "probe": False}
    if _redis is not None:
        await _redis.hset("tomato:circuit:" + name, mapping={
            "state": "closed", "failures": 0, "open_until": 0, "probe": 0,
        })


async def _release_probe(name):
    if _redis is not None:
        key = "tomato:circuit:" + name
        if await _redis.hget(key, "state") == "half_open":
            await _redis.hset(key, "probe", 0)
        return
    with _circuit_lock:
        state = _circuit.get(name)
        if state and state["state"] == "half_open":
            state["probe"] = False


async def _record_failure(name):
    threshold, seconds = _circuit_params()
    if _redis is not None:
        await _redis.eval(
            """
            local state = redis.call('HGET', KEYS[1], 'state') or 'closed'
            local failures = tonumber(redis.call('HGET', KEYS[1], 'failures') or '0')
            if state == 'half_open' then
              failures = tonumber(ARGV[1])
            else
              failures = failures + 1
            end
            if failures >= tonumber(ARGV[1]) then
              redis.call('HSET', KEYS[1], 'state', 'open', 'failures', failures,
                'open_until', tonumber(ARGV[2]) + tonumber(ARGV[3]), 'probe', 0)
            else
              redis.call('HSET', KEYS[1], 'state', 'closed', 'failures', failures, 'probe', 0)
            end
            return failures
            """,
            1,
            "tomato:circuit:" + name,
            threshold,
            time.time(),
            seconds,
        )
        return
    with _circuit_lock:
        state = _circuit.setdefault(name, {"state": "closed", "failures": 0, "open_until": 0, "probe": False})
        was_probe = state["state"] == "half_open"
        state["probe"] = False
        state["failures"] = threshold if was_probe else state["failures"] + 1
        if state["failures"] >= threshold:
            state["state"] = "open"
            state["open_until"] = time.monotonic() + seconds
        else:
            state["state"] = "closed"


async def _call_provider(provider_name, request, chaos_provider):
    await _allow_provider(provider_name)
    if chaos_provider and chaos_provider == provider_name:
        await _release_probe(provider_name)
        raise providers.ProviderError("Provider failure injected by chaos header", 503)
    attempts = max(1, int(os.getenv("TOMATO_PROVIDER_ATTEMPTS", "2")))
    last_error = None
    for attempt in range(attempts):
        started = time.perf_counter()
        try:
            result = await asyncio.to_thread(providers.complete, provider_name, request)
            elapsed = (time.perf_counter() - started) * 1000
            await _record_success(provider_name, elapsed)
            return result, elapsed
        except _CircuitOpen:
            raise
        except providers.ProviderError as error:
            last_error = error
            retryable = error.status_code in (408, 429) or error.status_code >= 500
            if retryable and attempt + 1 < attempts:
                await asyncio.sleep(min(0.2, 0.02 * (2 ** attempt)))
                continue
            if retryable:
                await _record_failure(provider_name)
            else:
                await _release_probe(provider_name)
            raise
    raise last_error


def _schema_for(request):
    response_format = request.get("response_format")
    if response_format is None:
        return None
    if not isinstance(response_format, dict):
        raise GatewayError("response_format must be an object", 400)
    if response_format.get("type") == "json_schema":
        json_schema = response_format.get("json_schema")
        if not isinstance(json_schema, dict):
            raise GatewayError("response_format.json_schema must be an object", 400)
        schema = json_schema.get("schema")
        if not isinstance(schema, (dict, bool)):
            raise GatewayError("response_format.json_schema.schema must be an object or boolean", 400)
        try:
            Draft202012Validator.check_schema(schema)
        except SchemaError as error:
            raise GatewayError("response_format contains an invalid JSON schema", 400) from error
        return schema
    return None


def _usd_inr():
    return float(os.getenv("TOMATO_USD_INR", "86"))


def _estimate(team, request):
    input_tokens = max(1, len(json.dumps(request, ensure_ascii=False)) // 3)
    output_tokens = min(1_000_000, max(1, int(request.get("max_tokens", 256) or 256)))
    response_format = request.get("response_format")
    if isinstance(response_format, dict) and response_format.get("type") == "json_schema":
        input_tokens *= 2
        output_tokens *= 2
    possible = _provider_order(team["policy"], request)
    rates = [PRICES_USD[name] for name in possible if name in PRICES_USD]
    input_rate, output_rate = max(rates, default=(0.05, 0.10))
    estimated_inr = ((input_tokens * input_rate + output_tokens * output_rate) / 1_000_000) * _usd_inr()
    return estimated_inr, input_tokens + output_tokens


def _cost(provider_name, input_tokens, output_tokens):
    price = PRICES_USD.get(provider_name, (0.05, 0.10))
    return ((input_tokens * price[0] + output_tokens * price[1]) / 1_000_000) * _usd_inr()


async def _reserve_budget(team, request):
    estimated_inr, estimated_tokens = _estimate(team, request)
    allowed = await asyncio.to_thread(db.reserve_budget, team["id"], estimated_inr, estimated_tokens)
    if not allowed:
        snapshot = await asyncio.to_thread(db.budget_snapshot, team["id"]) or {}
        token_left = snapshot.get("token_budget", 0) - snapshot.get("spent_tokens", 0) - snapshot.get("reserved_tokens", 0)
        inr_left = snapshot.get("budget_inr", 0) - snapshot.get("spent_inr", 0) - snapshot.get("reserved_inr", 0)
        if token_left < estimated_tokens:
            raise GatewayError("Team token budget would be exceeded", 429, "budget_exceeded")
        if inr_left < estimated_inr:
            raise GatewayError("Team INR budget would be exceeded", 429, "budget_exceeded")
        raise GatewayError("Team budget would be exceeded", 429, "budget_exceeded")
    return estimated_inr, estimated_tokens


def _usage(result):
    usage = result.get("usage", {}) if isinstance(result, dict) else {}
    input_tokens = int(usage.get("prompt_tokens", usage.get("input_tokens", 0)) or 0)
    output_tokens = int(usage.get("completion_tokens", usage.get("output_tokens", 0)) or 0)
    return input_tokens, output_tokens


def _redact_result(result):
    choices = result.get("choices", [])
    for choice in choices:
        message = choice.get("message")
        if isinstance(message, dict):
            choice["message"] = redact(message)
    return result


async def _complete_with_fallback(team, request, chaos_provider):
    providers_order = _provider_order(team["policy"], request)
    if not providers_order:
        raise GatewayError("No LLM providers are available", 503, "provider_error")
    variant = "A" if team["policy"] == "ab" else None
    if team["policy"] == "ab":
        raw = json.dumps(request.get("messages", []), sort_keys=True, ensure_ascii=False)
        variant = "B" if hashlib.sha256(raw.encode("utf-8")).digest()[0] % 2 else "A"
    failures = []
    provider_ms = 0.0
    for index, name in enumerate(providers_order):
        try:
            result, elapsed = await _call_provider(name, request, chaos_provider)
            return result, name, index > 0, provider_ms + elapsed, variant
        except _CircuitOpen as error:
            failures.append((name, error))
            continue
        except providers.ProviderError as error:
            logger.warning("Provider %s failed (status=%s): %s", name, error.status_code, str(error)[:180])
            failures.append((name, error))
            if error.status_code < 500 and error.status_code not in (408, 429):
                raise GatewayError("Provider rejected the request", error.status_code, "provider_error")
    raise GatewayError("All configured providers failed", 502, "provider_error")


def _assistant_text(result):
    message = (result.get("choices") or [{}])[0].get("message", {})
    content = message.get("content")
    return content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)


async def create_completion(team, payload, trace_queue, chaos_provider=None, shadow_provider=None):
    request_id = "tr_" + uuid.uuid4().hex[:20]
    started = time.perf_counter()
    trace = {
        "id": request_id, "team_id": team["id"], "route": team["policy"],
        "provider": None, "model": payload.get("model", "auto"),
        "input_tokens": 0, "output_tokens": 0, "cost_inr": 0,
        "embedding_tokens": 0, "embedding_cost_inr": 0,
        "latency_ms": 0, "cache_hit": False, "fallback": False, "error": None,
        "provider_ms": 0, "overhead_ms": 0, "ab_variant": None,
        "pii_redactions": 0, "schema_repaired": False,
    }
    reserved = 0.0
    reserved_tokens = 0
    settled = False
    actual_cost = 0.0
    actual_tokens = 0
    try:
        await _request_limit(team)
        messages = payload.get("messages")
        if not isinstance(messages, list) or not messages:
            raise GatewayError("messages must be a non-empty array")
        if len(messages) > 100:
            raise GatewayError("messages exceeds the 100 message limit")
        if any(not isinstance(message, dict) or message.get("role") not in
               ("system", "user", "assistant", "tool", "developer") for message in messages):
            raise GatewayError("each message must have a supported role and object shape")
        if "max_tokens" in payload and (
            not isinstance(payload["max_tokens"], int) or isinstance(payload["max_tokens"], bool)
            or not 1 <= payload["max_tokens"] <= 32000
        ):
            raise GatewayError("max_tokens must be a positive integer up to 32000")
        if "temperature" in payload and (
            isinstance(payload["temperature"], bool)
            or not isinstance(payload["temperature"], (int, float))
            or not 0 <= payload["temperature"] <= 2
        ):
            raise GatewayError("temperature must be between 0 and 2")
        original_text = _content_text(messages)
        if len(original_text) > 200_000:
            raise GatewayError("request content is too large")
        blocked_topics = team["blocked_topics"]
        if isinstance(blocked_topics, str):
            blocked_topics = json.loads(blocked_topics)
        folded = unicodedata.normalize("NFKC", original_text).casefold()
        for blocked in blocked_topics:
            if blocked and str(blocked).casefold() in folded:
                global BLOCKED_REQUESTS
                BLOCKED_REQUESTS += 1
                raise GatewayError("Request blocked by team topic policy", 400, "content_policy_violation")
        sanitized = dict(payload)
        sanitized.pop("tomato_shadow", None)
        cache_bypass = bool(sanitized.pop("_tomato_no_cache", False))
        sanitized["messages"], pii_count = redact_with_count(messages)
        global PII_REDACTIONS
        PII_REDACTIONS += pii_count
        trace["pii_redactions"] = pii_count
        allow_cache = (
            not cache_bypass and pii_count == 0 and sanitized["messages"] == messages
            and chaos_provider is None and shadow_provider is None
        )
        schema = _schema_for(sanitized)
        for field in ("tools", "tool_choice"):
            if field in sanitized:
                sanitized[field], extra_pii = redact_with_count(sanitized[field])
                PII_REDACTIONS += extra_pii
                trace["pii_redactions"] += extra_pii

        model = str(payload.get("model", "auto"))
        selected_model = "auto" if model == "auto" else model
        cache_response, embedding_tokens, embedding_cost, cache_embedding = await _cache_get(
            team["id"], selected_model, team["policy"], sanitized, allow_cache
        )
        trace["embedding_tokens"] = embedding_tokens
        trace["embedding_cost_inr"] = round(embedding_cost, 8)
        trace["cost_inr"] = round(embedding_cost, 8)
        if cache_response:
            trace["cache_hit"] = True
            trace["provider"] = "semantic-cache"
            response = cache_response
            response["id"] = "chatcmpl-" + request_id
            response["cache_hit"] = True
            return response, trace

        reserved, reserved_tokens = await _reserve_budget(team, sanitized)
        result, provider_name, fallback, provider_ms, variant = await _complete_with_fallback(
            team, sanitized, chaos_provider
        )
        trace["provider"], trace["fallback"] = provider_name, fallback
        trace["provider_ms"] = round(provider_ms, 2)
        trace["ab_variant"] = variant
        trace["model"] = result.get("model", model)
        input_tokens, output_tokens = _usage(result)
        actual_tokens = input_tokens + output_tokens
        actual_cost = _cost(provider_name, input_tokens, output_tokens)
        trace["input_tokens"], trace["output_tokens"] = input_tokens, output_tokens
        trace["cost_inr"] = round(actual_cost + embedding_cost, 8)
        if schema:
            content = result.get("choices", [{}])[0].get("message", {}).get("content") or ""
            try:
                parsed = json.loads(content)
                validate(parsed, schema)
            except (ValueError, ValidationError):
                repair = dict(sanitized)
                repair["messages"] = list(sanitized["messages"]) + [
                    {"role": "user", "content": "Repair your previous response so it is valid JSON matching this schema. Return only JSON.\n" + json.dumps(schema)}
                ]
                global SCHEMA_REPAIRS
                SCHEMA_REPAIRS += 1
                trace["schema_repaired"] = True
                result, provider_name, repair_fallback, repair_ms, variant = await _complete_with_fallback(
                    team, repair, chaos_provider
                )
                trace["provider"] = provider_name
                trace["model"] = result.get("model", model)
                trace["fallback"] = trace["fallback"] or repair_fallback
                trace["provider_ms"] = round(trace["provider_ms"] + repair_ms, 2)
                trace["ab_variant"] = variant or trace["ab_variant"]
                extra_in, extra_out = _usage(result)
                input_tokens += extra_in
                output_tokens += extra_out
                actual_tokens += extra_in + extra_out
                actual_cost += _cost(provider_name, extra_in, extra_out)
                trace["input_tokens"], trace["output_tokens"] = input_tokens, output_tokens
                trace["cost_inr"] = round(actual_cost + embedding_cost, 8)
                content = result.get("choices", [{}])[0].get("message", {}).get("content") or ""
                try:
                    validate(json.loads(content), schema)
                except (ValueError, ValidationError) as error:
                    raise GatewayError("Provider returned invalid JSON after repair retry", 502, "invalid_model_output") from error

        result = _redact_result(result)
        trace["input_tokens"], trace["output_tokens"] = input_tokens, output_tokens
        cost_inr = actual_cost
        trace["cost_inr"] = round(cost_inr + embedding_cost, 8)
        await asyncio.to_thread(db.settle_budget, team["id"], reserved, reserved_tokens, cost_inr, actual_tokens)
        settled = True
        result["id"] = "chatcmpl-" + request_id
        result["cache_hit"] = False
        stored = json.loads(json.dumps(result))
        await _cache_put(
            team["id"], selected_model, team["policy"], sanitized, stored, allow_cache, trace_queue,
            cache_embedding,
        )
        if shadow_provider and shadow_provider != provider_name and shadow_provider in providers.available_providers():
            _schedule_shadow(trace_queue, team, sanitized, result, provider_name, shadow_provider, request_id, cost_inr, provider_ms)
        return result, trace
    except GatewayError as error:
        trace["error"] = error.code + ": " + str(error)
        raise
    except Exception:
        trace["error"] = "internal_error"
        raise
    finally:
        if reserved and not settled:
            await asyncio.to_thread(
                db.settle_budget, team["id"], reserved, reserved_tokens, actual_cost, actual_tokens
            )
        trace["latency_ms"] = round((time.perf_counter() - started) * 1000, 2)
        trace["overhead_ms"] = round(max(0.0, trace["latency_ms"] - trace["provider_ms"]), 2)
        try:
            trace_queue.put_nowait(trace.copy())
        except asyncio.QueueFull:
            global TRACE_DROPS
            TRACE_DROPS += 1


async def _open_provider_stream(provider_name, request, chaos_provider):
    await _allow_provider(provider_name)
    if chaos_provider and chaos_provider == provider_name:
        await _release_probe(provider_name)
        raise providers.ProviderError("Provider failure injected by chaos header", 503)
    attempts = max(1, int(os.getenv("TOMATO_PROVIDER_ATTEMPTS", "2")))
    for attempt in range(attempts):
        started = time.perf_counter()
        last_error = None
        try:
            iterator = providers.stream(provider_name, request).__aiter__()
            first = await iterator.__anext__()
            return iterator, first, (time.perf_counter() - started) * 1000
        except StopAsyncIteration:
            last_error = providers.ProviderError("Provider returned an empty stream", 502)
        except _CircuitOpen:
            raise
        except providers.ProviderError as caught:
            last_error = caught
        retryable = last_error.status_code in (408, 429) or last_error.status_code >= 500
        if retryable and attempt + 1 < attempts:
            await asyncio.sleep(min(0.2, 0.02 * (2 ** attempt)))
            continue
        if retryable:
            await _record_failure(provider_name)
        else:
            await _release_probe(provider_name)
        raise last_error
    raise providers.ProviderError("Provider request failed", 502)


async def _open_stream_with_fallback(team, request, chaos_provider):
    order = _provider_order(team["policy"], request)
    if not order:
        raise GatewayError("No LLM providers are available", 503, "provider_error")
    failures = []
    for index, name in enumerate(order):
        try:
            iterator, first, provider_ms = await _open_provider_stream(name, request, chaos_provider)
            raw = json.dumps(request.get("messages", []), sort_keys=True, ensure_ascii=False)
            variant = ("B" if hashlib.sha256(raw.encode("utf-8")).digest()[0] % 2 else "A") if team["policy"] == "ab" else None
            return iterator, first, provider_ms, name, index > 0, variant
        except _CircuitOpen as error:
            failures.append((name, error))
        except providers.ProviderError as error:
            logger.warning("Provider %s failed (status=%s): %s", name, error.status_code, str(error)[:180])
            failures.append((name, error))
            if error.status_code < 500 and error.status_code not in (408, 429):
                raise GatewayError("Provider rejected the request", error.status_code, "provider_error") from error
    raise GatewayError("All configured providers failed", 502, "provider_error")


def _sse(data):
    return "data: " + json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n\n"


async def stream_completion(team, payload, trace_queue, chaos_provider=None, shadow_provider=None):
    request_id = "tr_" + uuid.uuid4().hex[:20]
    started = time.perf_counter()
    trace = {
        "id": request_id, "team_id": team["id"], "route": team["policy"],
        "provider": None, "model": payload.get("model", "auto"),
        "input_tokens": 0, "output_tokens": 0, "cost_inr": 0,
        "latency_ms": 0, "cache_hit": False, "fallback": False, "error": None,
        "provider_ms": 0, "overhead_ms": 0, "ab_variant": None,
        "pii_redactions": 0, "schema_repaired": False,
    }
    reserved = 0.0
    reserved_tokens = 0
    settled = False
    actual_cost = 0.0
    actual_tokens = 0
    owns_trace = True
    sanitized = None
    output_text = ""
    try:
        if "stream" in payload and not isinstance(payload["stream"], bool):
            raise GatewayError("stream must be a boolean")
        if "response_format" in payload:
            buffered_payload = dict(payload)
            buffered_payload.pop("stream", None)
            buffered_payload["_tomato_no_cache"] = True
            result, buffered_trace = await create_completion(
                team, buffered_payload, trace_queue, chaos_provider, shadow_provider
            )
            owns_trace = False
            trace.update(buffered_trace)
            response_id = result.get("id", "chatcmpl-" + request_id)
            common = {
                "id": response_id, "object": "chat.completion.chunk",
                "created": int(time.time()), "model": result.get("model", "auto"),
            }
            choice = result.get("choices", [{}])[0]
            message = choice.get("message", {})
            yield _sse({**common, "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}]})
            content = message.get("content") or ""
            for offset in range(0, len(content), 32):
                yield _sse({**common, "choices": [{"index": 0, "delta": {"content": content[offset:offset + 32]}, "finish_reason": None}]})
            yield _sse({**common, "choices": [{"index": 0, "delta": {}, "finish_reason": choice.get("finish_reason", "stop")}]})
            usage = result.get("usage")
            if usage:
                yield _sse({**common, "choices": [], "usage": usage})
            yield "data: [DONE]\n\n"
            return

        await _request_limit(team)
        messages = payload.get("messages")
        if not isinstance(messages, list) or not messages:
            raise GatewayError("messages must be a non-empty array")
        if len(messages) > 100:
            raise GatewayError("messages exceeds the 100 message limit")
        if any(not isinstance(message, dict) or message.get("role") not in
               ("system", "user", "assistant", "tool", "developer") for message in messages):
            raise GatewayError("each message must have a supported role and object shape")
        if "max_tokens" in payload and (
            not isinstance(payload["max_tokens"], int) or isinstance(payload["max_tokens"], bool)
            or not 1 <= payload["max_tokens"] <= 32000
        ):
            raise GatewayError("max_tokens must be a positive integer up to 32000")
        if "temperature" in payload and (
            isinstance(payload["temperature"], bool)
            or not isinstance(payload["temperature"], (int, float))
            or not 0 <= payload["temperature"] <= 2
        ):
            raise GatewayError("temperature must be between 0 and 2")
        original_text = _content_text(messages)
        if len(original_text) > 200_000:
            raise GatewayError("request content is too large")
        blocked_topics = team["blocked_topics"]
        if isinstance(blocked_topics, str):
            blocked_topics = json.loads(blocked_topics)
        folded = unicodedata.normalize("NFKC", original_text).casefold()
        for blocked in blocked_topics:
            if blocked and str(blocked).casefold() in folded:
                global BLOCKED_REQUESTS
                BLOCKED_REQUESTS += 1
                raise GatewayError("Request blocked by team topic policy", 400, "content_policy_violation")
        sanitized = dict(payload)
        sanitized["messages"], pii_count = redact_with_count(messages)
        global PII_REDACTIONS
        PII_REDACTIONS += pii_count
        trace["pii_redactions"] = pii_count
        sanitized["stream"] = True
        for field in ("tools", "tool_choice"):
            if field in sanitized:
                sanitized[field], extra_pii = redact_with_count(sanitized[field])
                PII_REDACTIONS += extra_pii
                trace["pii_redactions"] += extra_pii

        reserved, reserved_tokens = await _reserve_budget(team, sanitized)
        iterator, first, provider_ms, provider_name, fallback, variant = await _open_stream_with_fallback(
            team, sanitized, chaos_provider
        )
        trace["provider"] = provider_name
        trace["fallback"] = fallback
        trace["ab_variant"] = variant
        common = {
            "id": "chatcmpl-" + request_id, "object": "chat.completion.chunk",
            "created": int(time.time()), "model": first.get("model", sanitized.get("model", "auto")),
        }
        yield _sse({**common, "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}]})
        pending_text = ""
        usage = {}
        tool_calls = {}
        finish_reason = None
        finish_sent = False
        first_chunk = first
        while True:
            chunk = first_chunk
            first_chunk = None
            choices = chunk.get("choices") or []
            if chunk.get("usage"):
                usage.update(chunk["usage"])
                reported_input, reported_output = _usage({"usage": usage})
                if reported_input + reported_output:
                    actual_tokens = reported_input + reported_output
                    actual_cost = _cost(provider_name, reported_input, reported_output)
                    trace.update({
                        "input_tokens": reported_input, "output_tokens": reported_output,
                        "cost_inr": round(actual_cost, 8),
                    })
            for choice in choices:
                delta = choice.get("delta") or {}
                content = delta.get("content")
                if isinstance(content, str) and content:
                    output_text += content
                    pending_text += content
                    words = list(re.finditer(r"\S+\s*", pending_text))
                    if len(words) > 4:
                        boundary = words[-4].start()
                        safe_text = redact(pending_text[:boundary])
                        pending_text = pending_text[boundary:]
                        if safe_text:
                            yield _sse({**common, "choices": [{"index": 0, "delta": {"content": safe_text}, "finish_reason": None}]})
                for tool_delta in delta.get("tool_calls", []):
                    index = tool_delta.get("index", 0)
                    state = tool_calls.setdefault(index, {"id": None, "type": "function", "name": "", "arguments": ""})
                    if tool_delta.get("id"):
                        state["id"] = tool_delta["id"]
                    if tool_delta.get("type"):
                        state["type"] = tool_delta["type"]
                    function = tool_delta.get("function", {})
                    if function.get("name"):
                        state["name"] += function["name"]
                    if function.get("arguments"):
                        state["arguments"] += function["arguments"]
                    metadata = {key: tool_delta[key] for key in ("id", "type") if tool_delta.get(key)}
                    if function.get("name"):
                        metadata["function"] = {"name": function["name"]}
                    if metadata:
                        yield _sse({**common, "choices": [{"index": 0, "delta": {
                            "tool_calls": [{"index": index, **metadata}],
                        }, "finish_reason": None}]})
                if choice.get("finish_reason") is not None:
                    finish_reason = choice["finish_reason"]
            if finish_reason is not None:
                if pending_text:
                    safe_text = redact(pending_text)
                    if safe_text:
                        yield _sse({**common, "choices": [{"index": 0, "delta": {"content": safe_text}, "finish_reason": None}]})
                    pending_text = ""
                for index, tool in tool_calls.items():
                    arguments = tool["arguments"]
                    try:
                        arguments = json.dumps(redact(json.loads(arguments)), ensure_ascii=False)
                    except (TypeError, ValueError):
                        arguments = redact(arguments)
                    yield _sse({**common, "choices": [{"index": 0, "delta": {
                        "tool_calls": [{"index": index, "function": {"arguments": arguments}}],
                    }, "finish_reason": None}]})
                yield _sse({**common, "choices": [{"index": 0, "delta": {}, "finish_reason": finish_reason}]})
                finish_sent = True
                finish_reason = None
            wait_started = time.perf_counter()
            try:
                first_chunk = await iterator.__anext__()
            except StopAsyncIteration:
                break
            finally:
                provider_ms += (time.perf_counter() - wait_started) * 1000

        if not finish_sent:
            yield _sse({**common, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})
        trace["provider_ms"] = round(provider_ms, 2)
        await _record_success(provider_name, provider_ms)
        input_tokens, output_tokens = _usage({"usage": usage})
        if input_tokens + output_tokens == 0:
            input_tokens = max(1, len(json.dumps(sanitized.get("messages", []), ensure_ascii=False)) // 4)
            output_tokens = max(0, len(output_text) // 4)
        actual_tokens = input_tokens + output_tokens
        actual_cost = _cost(provider_name, input_tokens, output_tokens)
        trace.update({
            "model": common["model"], "input_tokens": input_tokens, "output_tokens": output_tokens,
            "cost_inr": round(actual_cost, 8),
        })
        await asyncio.to_thread(db.settle_budget, team["id"], reserved, reserved_tokens, actual_cost, actual_tokens)
        settled = True
        yield _sse({**common, "choices": [], "usage": {
            "prompt_tokens": input_tokens, "completion_tokens": output_tokens,
            "total_tokens": actual_tokens,
        }})
        yield "data: [DONE]\n\n"
    except GatewayError as error:
        trace["error"] = error.code + ": " + str(error)
        raise
    except providers.ProviderError as error:
        trace["error"] = "provider_error: upstream stream failed (status={})".format(error.status_code)
        retryable = error.status_code in (408, 429) or error.status_code >= 500
        if retryable and trace["provider"]:
            await _record_failure(trace["provider"])
        if trace["provider"]:
            trace["provider_ms"] = round(provider_ms, 2)
            if not actual_tokens and sanitized:
                input_tokens = max(1, len(json.dumps(sanitized.get("messages", []), ensure_ascii=False)) // 4)
                output_tokens = max(0, len(output_text) // 4)
                actual_tokens = input_tokens + output_tokens
                actual_cost = _cost(trace["provider"], input_tokens, output_tokens)
                trace.update({
                    "input_tokens": input_tokens, "output_tokens": output_tokens,
                    "cost_inr": round(actual_cost, 8),
                })
        yield _sse({"error": {"message": "Provider stream failed", "type": "server_error", "code": "provider_error"}})
        yield "data: [DONE]\n\n"
    except Exception:
        trace["error"] = "internal_error"
        raise
    finally:
        if reserved and not settled:
            if trace["provider"] and sanitized and not actual_tokens:
                input_tokens = max(1, len(json.dumps(sanitized.get("messages", []), ensure_ascii=False)) // 4)
                output_tokens = max(0, len(output_text) // 4)
                actual_tokens = input_tokens + output_tokens
                actual_cost = _cost(trace["provider"], input_tokens, output_tokens)
                trace.update({
                    "input_tokens": input_tokens, "output_tokens": output_tokens,
                    "cost_inr": round(actual_cost, 8),
                })
            await asyncio.to_thread(
                db.settle_budget, team["id"], reserved, reserved_tokens, actual_cost, actual_tokens
            )
        trace["latency_ms"] = round((time.perf_counter() - started) * 1000, 2)
        trace["overhead_ms"] = round(max(0.0, trace["latency_ms"] - trace["provider_ms"]), 2)
        if owns_trace:
            try:
                trace_queue.put_nowait(trace.copy())
            except asyncio.QueueFull:
                record_trace_drop()


async def drain_background():
    with _background_lock:
        threads = list(_background_threads)
    for thread in threads:
        await asyncio.to_thread(thread.join, 5)
    if _cache_background_tasks:
        await asyncio.gather(*tuple(_cache_background_tasks), return_exceptions=True)


def _schedule_shadow(_trace_queue, team, request, primary_result, primary_provider, shadow_provider, trace_id, primary_cost, primary_ms):
    def _run():
        reserved_inr, reserved_tokens = _estimate(team, request)
        if not db.reserve_budget(team["id"], reserved_inr, reserved_tokens):
            return
        started = time.perf_counter()
        error = None
        output = ""
        cost = 0.0
        try:
            result = _redact_result(providers.complete(shadow_provider, request))
            output = redact(_assistant_text(result))[:2000]
            prompt_tokens, completion_tokens = _usage(result)
            cost = _cost(shadow_provider, prompt_tokens, completion_tokens)
            db.settle_budget(team["id"], reserved_inr, reserved_tokens, cost, prompt_tokens + completion_tokens)
        except Exception as exc:
            db.settle_budget(team["id"], reserved_inr, reserved_tokens, 0, 0)
            error = type(exc).__name__
        primary_output = redact(_assistant_text(primary_result))[:2000]
        job = {
            "kind": "shadow",
            "id": "sh_" + uuid.uuid4().hex[:16],
            "trace_id": trace_id,
            "team_id": team["id"],
            "primary_provider": primary_provider,
            "shadow_provider": shadow_provider,
            "primary_output": primary_output,
            "shadow_output": output,
            "primary_ms": primary_ms,
            "shadow_ms": round((time.perf_counter() - started) * 1000, 2),
            "primary_cost": primary_cost,
            "shadow_cost": round(cost, 8),
            "same_answer": int(primary_output.strip() == output.strip() and not error),
            "error": error,
        }
        try:
            persist_shadow(job)
        except Exception:
            return

    thread = None

    def _run_and_forget():
        try:
            _run()
        finally:
            with _background_lock:
                if thread in _background_threads:
                    _background_threads.remove(thread)

    thread = threading.Thread(target=_run_and_forget, name="tomato-shadow", daemon=True)
    with _background_lock:
        _background_threads.append(thread)
        thread.start()


def persist_trace(trace):
    db.execute(
        """INSERT OR REPLACE INTO traces
        (id,team_id,route,provider,model,input_tokens,output_tokens,cost_inr,latency_ms,cache_hit,fallback,error,
         provider_ms,overhead_ms,ab_variant,embedding_tokens,embedding_cost_inr,pii_redactions,schema_repaired)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (trace["id"], trace["team_id"], trace["route"], trace["provider"], trace["model"],
         trace["input_tokens"], trace["output_tokens"], trace["cost_inr"], trace["latency_ms"],
         int(trace["cache_hit"]), int(trace["fallback"]), trace["error"],
         trace.get("provider_ms", 0), trace.get("overhead_ms", 0), trace.get("ab_variant"),
         trace.get("embedding_tokens", 0), trace.get("embedding_cost_inr", 0),
         int(trace.get("pii_redactions", 0)), int(bool(trace.get("schema_repaired", False)))),
    )


def persist_cache(job):
    if db.pgvector_enabled():
        try:
            vec_literal = db._to_pgvector_literal(json.loads(job["embedding"]))
        except (TypeError, ValueError):
            vec_literal = None
        if vec_literal:
            db.execute(
                """INSERT INTO cache_entries(team_id,cache_key,embedding,embedding_vec,response,expires_at,anchors,tokens)
                VALUES(?,?,?,?::vector,?,?,?,?)""",
                (job["team_id"], job["cache_key"], job["embedding"], vec_literal,
                 job["response"], job["expires_at"], job["anchors"], job["tokens"]),
            )
            return
    db.execute(
        """INSERT INTO cache_entries(team_id,cache_key,embedding,response,expires_at,anchors,tokens)
        VALUES(?,?,?,?,?,?,?)""",
        (job["team_id"], job["cache_key"], job["embedding"], job["response"], job["expires_at"], job["anchors"], job["tokens"]),
    )


def persist_shadow(job):
    db.execute(
        """INSERT OR REPLACE INTO shadow_runs
        (id,trace_id,team_id,primary_provider,shadow_provider,primary_output,shadow_output,primary_ms,shadow_ms,primary_cost,shadow_cost,same_answer,error)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (job["id"], job["trace_id"], job["team_id"], job["primary_provider"], job["shadow_provider"],
         job["primary_output"], job["shadow_output"], job["primary_ms"], job["shadow_ms"],
         job["primary_cost"], job["shadow_cost"], job["same_answer"], job["error"]),
    )


def dispatch_background(item):
    kind = item.get("kind")
    if kind == "cache_put":
        persist_cache(item)
    elif kind == "shadow":
        persist_shadow(item)
    else:
        persist_trace(item)
