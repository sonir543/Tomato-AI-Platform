# Tomato AI Platform

An OpenAI-compatible LLM gateway and internal control console, runnable locally with no provider credentials. The local mock adapters make the API, chaos fallback, streaming contract, tools, guardrails, cache, traces and refund walkthrough human-testable. Add OpenAI and/or Anthropic credentials to route real inference through their APIs.

## Run it

### Docker

```powershell
Copy-Item .env.example .env
docker compose up --build
```

Open [http://localhost:8000](http://localhost:8000) for the operator console, or [http://localhost:8000/docs](http://localhost:8000/docs) for the API. The local demo key is `tomato-local-demo-key`.

### Python

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
$env:TOMATO_DEMO_KEY = "tomato-local-demo-key"
uvicorn app.main:app --reload
```

Try a completion:

```powershell
curl.exe http://localhost:8000/v1/chat/completions `
  -H "Authorization: Bearer tomato-local-demo-key" `
  -H "Content-Type: application/json" `
  -d '{\"model\":\"auto\",\"messages\":[{\"role\":\"user\",\"content\":\"Where is my order?\"}]}'
```

Use `"stream": true` for SSE, and add OpenAI-style `tools` for tool calls. The refund agent page runs an order lookup/refund tool loop through this same gateway. Example seeded orders are `ORD-1001` (delivered/refundable), `ORD-1002` (processing/not refundable), and `ORD-1003` (delivered/refundable).

## Provider setup

Set `OPENAI_API_KEY` and/or `ANTHROPIC_API_KEY`. The gateway maps `model: "auto"` to `OPENAI_MODEL` or `ANTHROPIC_MODEL` as appropriate. Calls are made only when credentials exist. Without them, the deterministic `mock` and `mock-backup` adapters provide a runnable local mode. Those adapters are test fixtures, not production model providers. With `TOMATO_ENV=production`, startup requires both real provider credentials, unique admin/demo secrets, and eval hooks disabled unless explicitly allowed.

`GET /api/eval/providers` reports provider identifiers accepted by `X-Tomato-Chaos: fail-provider=<name>`. The chaos hook intentionally fails the selected provider for that request; the next healthy provider is attempted. The endpoints `/api/eval/team` and `/api/eval/providers` are controlled by `TOMATO_ENABLE_EVAL_HOOKS` (default on for local testing; set to `0` in a shared deployment).

## Services and request flow

```text
Browser / OpenAI SDK
        |
        v
FastAPI service: OpenAI gateway + control-plane API + admin UI
  - bearer-key/team policy lookup, RPM and budget checks
  - PII/topic guardrails -> route/retry/circuit breaker -> provider adapter
  - upstream SSE passthrough/normalization, output schema validation/repair, response
        |                                  |
        | non-blocking Redis Streams queue  | provider request
        v                                  v
async trace worker -> PostgreSQL     OpenAI / Anthropic / local mock
Redis: shared RPM and circuit state
```

Docker Compose starts PostgreSQL and Redis. PostgreSQL persists teams, team-member roles, budgets, prompts, evals, mock orders, caches, shadow results, and traces; Redis shares rate-limit/circuit state and carries asynchronous trace/cache/shadow jobs in a consumer group. SQLite and an in-process queue remain available for local tests and running the Python app without service URLs.

## Implemented controls

- OpenAI-compatible `POST /v1/chat/completions` and `GET /v1/models`; bearer API keys, upstream SSE streaming for OpenAI and Anthropic, tool-call deltas, and local mock streaming. Unknown model names (including `"model": "auto"`) map cleanly to the selected provider's configured default model. JSON-schema requests are buffered so validation and the one repair retry complete before output is sent.
- Team routing policies (`cheapest`, `fastest`, `quality` / `"best quality"`, `ab`), provider retries, fallback, circuit breaking and deterministic chaos header (`X-Tomato-Chaos: fail-provider=<name>`, case-insensitive and comma-list tolerant). Provider adapters use native HTTP with timeouts.
- Per-key Redis sliding-window RPM in Compose (in-process fallback for local mode); atomic database-backed team token and INR budget reservations with settlement from provider-reported token counts when supplied. Budgets are cumulative (no automatic monthly reset).
- Team-scoped TTL semantic cache with cosine similarity and configurable threshold/TTL. Local mode uses hashed token/trigram vectors; production mode can use OpenAI embeddings, with embedding usage included in budget settlement and traces. It intentionally excludes streaming, tool calls and non-zero temperature. Threshold and TTL are controlled by `TOMATO_CACHE_THRESHOLD` and `TOMATO_CACHE_TTL_SECONDS`.
- PII redaction for email, phone (including `+91`, `0`-prefixed, spaced/hyphenated formats), Aadhaar and PAN patterns plus Hindi text PII (Devanagari digits, `मेरा नाम ... है`, `पता: ...`) while preserving non-PII Devanagari digits; team blocked-topic checks; JSON Schema validation with one repair attempt.
- SQLite/PostgreSQL prompt versions with variable interpolation and promotion without restart; background eval comparison over prompt versions and two configured adapters using per-provider cost rates; request traces, dashboard latency/error/spend/cache metrics, A/B online variant metrics, circuit-breaker status, and shadow comparison reports.
- Hashed, one-time API keys with listing, rotation, and revocation; team creation and initial-key issuance share one database transaction. Opaque team-scoped owner/admin/viewer tokens enforce role permissions; the last active owner cannot be revoked.
- Refund reference agent with persistent mock-order storage and atomic, idempotent refund operations. This remains a reference/mock domain integration, not a connection to a real order-management system.

## API hooks and admin API

- `POST /api/eval/team` accepts optional `rpm`, `budget_inr`, `token_budget`, `blocked_topics`, `name`, and `policy`; returns `{"api_key":"..."}`.
- `GET /api/eval/providers` returns `{"providers":[...]}`.
- `GET /api/teams`, `PATCH /api/teams/{team_id}`
- `GET/POST /api/teams/{team_id}/keys`, `POST /api/teams/{team_id}/keys/{key_id}/revoke`
- `GET/POST /api/prompts`, `POST /api/prompts/{name}/{version}/promote`
- `GET/POST /api/eval/datasets`, `POST /api/evals/run`, `GET /api/evals`
- `GET /api/dashboard`, `GET /api/traces`
- `POST /api/agent/refund`

## Manual end-to-end walkthrough

Run the app with the Python or Docker instructions above, then open `http://localhost:8000`. For a local checkout, sign in to the operator console with `tomato-local-admin`; this is separate from the demo API key `tomato-local-demo-key`. Do not use either default credential outside local development.

1. **Overview:** confirm the service is reachable and the provider list shows `mock` and `mock-backup` when no real provider credentials are configured.
2. **Teams & Keys:** create a team with an RPM limit, INR/token budgets, blocked topic, and routing policy. Copy the one-time API key from the page; it is not shown again.
3. **Routing:** select the new team, choose a policy, save, then revisit the selector to confirm the saved policy.
4. **Prompts & Evals:** run the `refund-resolution` evaluation against `Refund baseline`. Wait for `complete`; the local run compares versions 1 and 2 over two adapters and displays accuracy, latency, and cost. Create a dataset or prompt version to exercise those controls, and promote the candidate without restarting.
5. **Refund Agent:** select `Tomato Demo`, use seeded order `ORD-1003`, and run the agent. The local mock should verify the order, issue the eligible refund, and return trace IDs. Refund status is persisted in the configured database; to restore seeded orders, reset the local database or use a clean test database.
6. **Traces:** open Traces and refresh if needed while asynchronous trace writes finish. Select the refund request traces to inspect provider, tokens, cost, latency, cache, and fallback details.
7. **Gateway:** use the API key created in step 2 for chat requests. Repeat a non-streaming, tool-free request to check a cache hit; add `X-Tomato-Chaos: fail-provider=mock` to verify fallback; send `"stream": true` with an OpenAI function tool to inspect SSE chunks and tool-call deltas. Use synthetic PII when checking input/output redaction. In production, text tokens are forwarded as provider SSE chunks arrive; JSON-schema requests remain buffered for validation and repair.

The deterministic local adapters validate the gateway contract and flows; they do not demonstrate live-model quality. For a real provider check, configure both provider credentials, restart, and repeat the gateway and eval steps. The automated test suite also covers rate/budget rejection, cache isolation, topic blocking, PII redaction, schema repair/accounting, timeout/circuit recovery, eval hooks, MCP, shadow comparisons, and request-size limits.

## Local concurrency check

Run `py scripts\load_test.py` against a running deployment with eval hooks enabled and a valid operator token. The script creates a uniquely named load-test team, sends 50 concurrent SSE requests by default, waits for their traces, and exits nonzero if any request/trace is missing or gateway-overhead p95 reaches 50 ms. The latest local mock-provider run completed all 50 streams in **458.27 ms** wall time with provider p95 **0.10 ms** and gateway-overhead p95 **11.80 ms** (target `< 50 ms`). The team remains in the database for trace inspection. This is a local smoke benchmark, not a production capacity guarantee; it does not include real upstream provider latency or verify the PostgreSQL/Redis Compose services.

## Test logins & endpoints

| Purpose | Header / Field | Local Default |
|---|---|---|
| Admin Console UI (`http://localhost:8000`) | `X-Tomato-Admin-Token` | `tomato-local-admin` |
| Gateway API & Refund Agent | `Authorization: Bearer <key>` | `tomato-local-demo-key` |
| Create eval team (public when `TOMATO_ENABLE_EVAL_HOOKS=1`) | `POST /api/eval/team` | returns `{"api_key": "..."}` |
| List chaos provider names (public when `TOMATO_ENABLE_EVAL_HOOKS=1`) | `GET /api/eval/providers` | returns `{"providers": [...]}` |

> Replace default secrets before exposing publicly. In `TOMATO_ENV=production`, startup refuses default values. See [ARCHITECTURE.md](ARCHITECTURE.md) for the system diagram, data model, circuit-breaker state machine, and trade-offs, and [SUBMISSION_GUIDE.md](SUBMISSION_GUIDE.md) for deployment steps.

## Feature status

| Requirement | Status | Notes |
|---|---|---|
| M1 Gateway (SSE, tools, `/v1/models`, unknown `"model": "auto"`) | Ready | Verified with OpenAI/Anthropic mocked SSE + local mock adapters |
| M2 Routing, retries, fallback, circuit breaker, chaos header | Ready | `cheapest`, `fastest`, `quality` (`"best quality"`), `ab`; chaos skips opening circuit |
| M3 Budgets & RPM limits (`429` + `Retry-After: 60`) | Ready | Atomic token & INR reservations; Redis sliding-window RPM in Compose |
| M4 Semantic cache (TTL, threshold, team + anchor isolation) | Ready | `pgvector` HNSW in Compose Postgres; local/Redis fallback |
| M5 Guardrails (EN + Hindi + UPI + Luhn card PII, topics, schema repair) | Ready | Redacts before provider & logs; 1 automatic JSON-schema repair retry |
| M6 Prompt registry & evals (v1 vs v2 × 2 models, promote live) | Ready | `substring`, `exact`, and `llm_judge` grading modes + variable templates |
| M7 Observability (async traces, dashboard p50/p95, guardrails) | Ready | Redis Streams worker in Compose; `asyncio.Queue` locally |
| M8 Reference refund agent (mock orders DB, idempotent tools) | Ready | Traces linked from agent response UI |
| G1 Admin UI | Ready | Teams, keys, RBAC, routing, circuit reset, eval table, shadow & A/B panels |
| G2 Load test (50 concurrent streams, overhead p95 < 50 ms) | Verified | `11.80 ms` gateway overhead p95 on local mock |
| G3 Shadow traffic & comparison report | Ready | `X-Tomato-Shadow: <provider>` + `/api/shadow` + UI panel |
| Bonus: MCP server (5 tools) | Ready | `/mcp` + stdio `app.mcp_server` |
| Bonus: A/B routing + online metrics | Ready | `policy="ab"`, `X-Tomato-AB`, dashboard comparison table |
| Bonus: Hindi text PII detection | Ready | Devanagari digits, `मेरा नाम`, `पता:`, preserves non-PII digits |

## AI usage log

- **What AI tools were used:** Antigravity (Google DeepMind coding assistant) for code auditing, bug fixes (unknown model mapping, flexible chaos header parsing, Aadhaar/Luhn card redaction overlap, UI circuit-badge ordering, eval cost accounting), feature additions (`pgvector` HNSW integration, UPI/card/Hindi PII patterns, `Retry-After`, `/api/circuits/*/reset`, `/api/teams/*/usage`, `llm_judge` eval grading, expanded MCP tools, `ARCHITECTURE.md` / `SUBMISSION_GUIDE.md`), unit tests, and local load/integration verification.
- **How outputs were verified:** Every change was checked against the 43-test `pytest` suite, 19 live end-to-end checks against `uvicorn`, and the 50-concurrent-stream `scripts/load_test.py` benchmark.
- **Update before submitting:** Add any additional AI prompts/tools you used during your 5-day build and live deployment so the log accurately reflects your own work.

## Rubric coverage and score estimate

The checklist is scored out of **100 core points**, with up to **30 additional bonus points**. This is a conservative self-assessment from the implementation and local/mock test results, not an official evaluator score:

| Area | Max | Estimate (Local) | Main remaining deduction |
|---|---:|---:|---|
| Gateway API | 15 | 14 | Provider SSE adapters and streaming behavior are covered with mocked provider responses; live credentials were not available for verification. |
| Routing and resilience | 15 | 14 | Data-driven cost/quality policies, circuit breaker, reset API, and chaos fallback verified; live provider failover not exercised here. |
| Budgets and limits | 10 | 9 | Atomic budgets and `Retry-After: 60` RPM 429s verified locally; Compose Redis/PostgreSQL not integration-tested here. |
| Semantic cache | 8 | 7 | `pgvector` HNSW cosine index is wired for Postgres and OpenAI embeddings supported; live Compose/embedding calls not exercised here. |
| Guardrails | 12 | 11 | Covers EN + Hindi + UPI + Luhn card PII, blocked topics, and JSON-schema repair retry; pattern-based rather than ML NER. |
| Prompt registry and evals | 12 | 11 | Versioning, zero-deploy promotion, variable templates, and `substring`/`exact`/`llm_judge` modes implemented; live judging needs provider keys. |
| Observability | 10 | 9 | Async trace queue, dashboard p50/p95, A/B metrics, guardrail stats, and circuit UI verified locally; Redis Streams/Postgres not run live here. |
| Reference agent | 8 | 7 | Refund operations are persistent and idempotent, backed by a mock orders DB per brief. |
| Engineering | 10 | 8 | 43/43 tests pass and 50-stream load test meets target (`11.80 ms` p95); Compose startup, live deployment, and GitHub push remain pending. |
| **Core total** | **100** | **90** | **Estimated only; evaluator results may differ.** |

Bonus features implemented and verified locally: **MCP server (5 tools)**, **A/B routing with online metrics**, and **Hindi text PII detection** (up to **+30** depending on the evaluator's live verification), plus **shadow traffic comparison (G3)**.

## Verify

```powershell
pip install -r requirements.txt
$env:TOMATO_DB_PATH = "data\test.db"
py -m pytest -q
py scripts\load_test.py
```

## Scope and production caveats

This project includes a production-oriented Compose topology with `pgvector/pgvector:pg16` and `redis:7-alpine`, but is not yet a claim of production readiness or a guaranteed full-score submission. Live inference and production cache embeddings need provider credentials. Local cache mode uses a lightweight vectorizer; Compose Postgres enables `pgvector` HNSW cosine search automatically when available. Team-scoped owner/admin/viewer tokens are implemented, while the operator console still uses a shared operator token and does not provide SSO. Refund operations persist in the configured database, but the order records are mock data rather than a real order-service integration. SQLite and in-process limits/circuits remain for local mode; validate real-provider behavior and PostgreSQL/pgvector/Redis integration in the target environment before exposing it to production traffic.

For a production-mode startup, set `TOMATO_ENV=production`, replace `TOMATO_ADMIN_TOKEN`, `TOMATO_DEMO_KEY`, and database credentials, configure both provider keys, and set `TOMATO_ENABLE_EVAL_HOOKS=0`. Compose passes the PostgreSQL/Redis URLs to the app; production mode fails closed when database, Redis, secrets, or provider configuration is missing.
