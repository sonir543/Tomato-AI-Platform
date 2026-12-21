# Tomato AI Platform — Architecture

## 1. System Diagram

```mermaid
flowchart LR
    Client["Product Teams / OpenAI SDK / Refund Agent"]
    Admin["Operator Console (Admin UI)"]
    MCP["MCP Clients (HTTP /stdio)"]

    subgraph DataAndControl["FastAPI Service (app/main.py + app/gateway.py)"]
        Auth["Auth & RBAC<br/>Bearer API key / Team tokens / Admin token"]
        Guard["Guardrails<br/>Blocked topics + EN/HI/UPI/Card PII redaction"]
        Limits["RPM Limiter & Budget Reservation<br/>(atomic DB hold + settlement)"]
        Cache["Semantic Cache<br/>Exact + Cosine similarity + Anchors"]
        Router["Router, Retries & Circuit Breaker<br/>cheapest / fastest / quality / ab"]
        Schema["JSON Schema Validator<br/>+ 1 repair retry"]
        Queue["Async Queue Producer<br/>put_nowait() (non-blocking)"]
        Eval["Background Eval Runner<br/>v1 vs v2 x 2 models (substring/exact/llm_judge)"]
        Agent["Refund Reference Agent<br/>lookup_order / issue_refund tools"]
    end

    subgraph External["LLM Providers"]
        OpenAI["OpenAI API"]
        Anthropic["Anthropic API"]
        Mock["Local Mock / Mock-Backup"]
    end

    subgraph Infra["State & Async Pipeline"]
        Redis["Redis 7<br/>RPM sliding window · Circuit Lua state<br/>Hot cache · Redis Streams queue"]
        Worker["Async Trace Worker<br/>(consumer group / asyncio worker)"]
        PG["PostgreSQL 16 + pgvector<br/>Control plane · Traces · Budgets<br/>Prompts · Evals · Orders · HNSW vectors"]
    end

    Client -->|"POST /v1/chat/completions<br/>GET /v1/models"| Auth
    Admin -->|"X-Tomato-Admin-Token"| Auth
    MCP -->|"POST /mcp (JSON-RPC 2.0)"| Auth
    Agent -->|"in-process gateway call"| Auth

    Auth --> Limits --> Guard --> Cache
    Cache -->|"hit (0 provider ms)"| Client
    Cache -->|"miss"| Router
    Router --> OpenAI
    Router --> Anthropic
    Router --> Mock
    Router --> Schema --> Client

    Schema -.->|"non-blocking"| Queue
    Queue --> Redis --> Worker --> PG
    Limits --> Redis
    Limits --> PG
    Router --> Redis
    Cache --> Redis
    Cache --> PG
    Eval --> PG
    Auth --> PG
```

**Where the hot path ends:** Immediately after the JSON response is returned (or the final SSE chunk is yielded). Trace persistence, DB cache persistence, and shadow comparisons are handed off asynchronously via `put_nowait()` to Redis Streams (`tomato:trace-jobs` consumer group in Compose, `asyncio.Queue` in local mode) or a daemon thread for shadow runs.

---

## 2. Circuit Breaker State Machine

```mermaid
stateDiagram-v2
    [*] --> Closed
    Closed --> Open: N consecutive retryable failures (408/429/5xx)<br/>Default N=3 (TOMATO_CIRCUIT_FAILURES)
    Open --> HalfOpen: Cooldown elapsed<br/>Default 15s (TOMATO_CIRCUIT_OPEN_SECONDS)
    HalfOpen --> Closed: Single probe succeeds
    HalfOpen --> Open: Single probe fails
    Open --> Closed: Manual reset (POST /api/circuits/{provider}/reset)
    HalfOpen --> Closed: Manual reset
```

- **Chaos header (`X-Tomato-Chaos: fail-provider=<name>`)** injects a synthetic `503` for that single request to force fallback **without** tripping the circuit breaker.
- In multi-worker Redis mode, a Lua script atomically transitions `open → half_open` and grants the probe lock to **exactly one** request so recovery doesn't stampede the upstream provider.

---

## 3. Data Model

All tables run identically on **PostgreSQL 16 + `pgvector`** (production/Compose) and **SQLite WAL** (local dev/tests) via `app/db.py`.

| Table | Key Columns | Purpose |
|---|---|---|
| `teams` | `id`, `name`, `key_hash`, `rpm`, `budget_inr`, `spent_inr`, `reserved_inr`, `token_budget`, `spent_tokens`, `reserved_tokens`, `blocked_topics`, `policy` | Team limits, cumulative budgets with atomic reservation/settlement, guardrails & routing policy. |
| `api_keys` | `id`, `team_id`, `key_hash`, `name`, `created_at`, `revoked_at` | Hashed one-time API keys supporting rotation and revocation. |
| `team_members` | `id`, `team_id`, `token_hash`, `name`, `role` (`owner`/`admin`/`viewer`), `revoked_at` | Team-scoped RBAC tokens; DB check prevents revoking the last active owner. |
| `traces` | `id`, `team_id`, `route`, `provider`, `model`, `input_tokens`, `output_tokens`, `embedding_tokens`, `embedding_cost_inr`, `cost_inr`, `latency_ms`, `provider_ms`, `overhead_ms`, `cache_hit`, `fallback`, `error`, `ab_variant`, `pii_redactions`, `schema_repaired`, `created_at` | Async per-request observability record powering dashboard p50/p95, spend, error rate, A/B metrics, and guardrails counts. |
| `cache_entries` | `id`, `team_id`, `cache_key`, `embedding`, `embedding_vec vector(1536)` *(Postgres+pgvector)*, `response`, `expires_at`, `anchors`, `tokens` | TTL semantic cache with HNSW cosine index (`vector_cosine_ops`) when `pgvector` is available. |
| `prompts` | `id`, `name`, `version`, `content`, `variables`, `active`, `created_at` | Versioned prompt registry with `{{variable}}` templates; active version promoted with zero deploy. |
| `eval_datasets` | `id`, `name`, `cases`, `created_at` | Reusable JSON evaluation case lists (`input`, `expected`, optional `variables`). |
| `eval_runs` | `id`, `prompt_name`, `result`, `status`, `created_at` | Background v1 vs v2 × 2 model comparison results (`accuracy`, `latency_ms`, `p95_latency_ms`, `cost_inr`, `grading_mode`). |
| `shadow_runs` | `id`, `trace_id`, `team_id`, `primary_provider`, `shadow_provider`, `primary_output`, `shadow_output`, `primary_ms`, `shadow_ms`, `primary_cost`, `shadow_cost`, `same_answer`, `error` | Asynchronous shadow comparison records comparing candidate vs primary provider. |
| `mock_orders` | `order_id`, `customer`, `item`, `status`, `amount_inr`, `refund_eligible`, `refund_status`, `updated_at` | Persistent mock order store backing the refund agent's atomic, idempotent `issue_refund` tool. |

---

## 4. Security Boundaries & Cache Safety

- **Control plane vs data plane:** Operator endpoints (`/api/dashboard`, `/api/traces`, `/api/prompts`, `/api/evals`, `/api/shadow`, `/api/circuits/*/reset`, `/mcp`) require `TOMATO_ADMIN_TOKEN`. Data-plane endpoints (`/v1/chat/completions`, `/v1/models`) accept only hashed bearer API keys scoped to a single team.
- **No PII to providers or cache:** Input messages, tool payloads, and assistant outputs pass through `redact_with_count()` (Luhn-checked cards, PAN, Aadhaar, UPI, email, phone including `+91`/`0`/spaced/Devanagari, Hindi `मेरा नाम` / `पता:` patterns). Any prompt with redactions sets `allow_cache = False`.
- **Preventing wrong semantic-cache answers:**
  1. Keyed by `team_id + model + policy + embedding_model`.
  2. Skips streaming, tool calls, `response_format`, non-zero temperature, chaos, and shadow requests.
  3. Requires exact numeric/order-ID anchor match (`ORD-1001` never matches `ORD-1002`).
  4. Cosine similarity threshold (`TOMATO_CACHE_THRESHOLD=0.94`) plus lexical Jaccard floor (`0.82`) in local mode.
- **Production fail-closed guard (`TOMATO_ENV=production`):** Refuses default secrets, requires PostgreSQL, Redis, both `OPENAI_API_KEY` and `ANTHROPIC_API_KEY`, OpenAI embeddings, and disables public eval hooks unless `TOMATO_ALLOW_PUBLIC_EVAL_HOOKS=1` is explicitly set for evaluation.

---

## 5. Key Trade-offs & What Breaks First at 10× Traffic

| Decision | Benefit | Trade-off |
|---|---|---|
| Single FastAPI service for gateway + control plane + UI | Zero-ops local run, fast iteration, low intra-process overhead (`11.8 ms` p95 on 50 concurrent streams). | Data plane and admin queries share one process; split into separate deployments at high scale. |
| Atomic DB budget reservation before provider call | Zero race-condition overspend under concurrent load. | Hot teams serialize on `UPDATE teams ... WHERE id=?` row locks at 10× RPS. |
| Redis Streams + Postgres trace store | Durable async handoff without Kafka/ClickHouse ops overhead. | Analytical queries over millions of traces slow down compared to ClickHouse. |
| Regex + Luhn PII guardrails | Sub-millisecond deterministic redaction with zero external model latency or cost. | Lower recall on unstructured free-text names/addresses than a fine-tuned NER model. |
| Buffered tool-call arguments in SSE | Allows PII redaction over complete JSON arguments before emitting. | Slightly delays final tool-argument chunk versus raw token-by-token passthrough. |
| Dual SQLite / Postgres SQL adapter | Instant local tests without Docker. | Adapter regexes must be kept compatible with both dialects. |

**First bottlenecks at 10× traffic:**
1. **Local mode:** Single-worker uvicorn + SQLite write lock.
2. **Compose/production:** Row-lock contention on `teams` budget updates during bursty requests from one large team, single-process Python CPU overhead for regex PII scanning and SSE buffering, and trace table growth in PostgreSQL.
3. **Mitigations:** Shard/lease budget buckets in Redis with periodic Postgres settlement, scale gateway workers horizontally behind a load balancer, stream traces into ClickHouse/OpenSearch, and keep `pgvector` HNSW indexes tuned with PgBouncer connection pooling.
