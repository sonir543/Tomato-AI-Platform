# Step-by-Step Guide to Final Submission (130 / 130 Target)

This repository already implements **all core requirements (M1–M8)**, **all good-to-have items (G1–G3)**, and **all 3 bonus features** (MCP server, A/B routing with online metrics, Hindi text PII detection). Local verification passes `pytest` and the 50-concurrent-stream load test.

Follow these 6 steps on a machine with **Docker** and **Git** to unlock the final production/live-evaluation points.

---

## Step 1: Create Your Public GitHub Repo

1. On GitHub, create a **new public repository** (created after the brief unlocked), e.g. `tomato-ai-platform`.
2. In PowerShell inside this folder:
   ```powershell
   git init
   git branch -M main
   git add .
   git status   # verify no .env or data/*.db files are staged
   git commit -m "Tomato AI Platform: LLM gateway, control plane, guardrails, evals, tracing, MCP"
   git remote add origin https://github.com/<your-username>/tomato-ai-platform.git
   git push -u origin main
   ```

---

## Step 2: Configure Real LLM Providers & Secrets

Copy `.env.example` to `.env` and fill in **at least 2 real providers** plus unique secrets:

```powershell
Copy-Item .env.example .env
```

Recommended `.env` values for the evaluation deployment:

```env
TOMATO_ENV=production
TOMATO_ADMIN_TOKEN=<generate-a-long-random-secret>
TOMATO_DEMO_KEY=<generate-another-long-random-secret>
POSTGRES_PASSWORD=<generate-a-strong-db-password>
TOMATO_DATABASE_URL=postgresql://tomato:<same-db-password>@postgres:5432/tomato
TOMATO_REDIS_URL=redis://redis:6379/0

# Keep eval hooks ON for the automated evaluator deployment
TOMATO_ENABLE_EVAL_HOOKS=1
TOMATO_ALLOW_PUBLIC_EVAL_HOOKS=1

# Semantic cache with pgvector + OpenAI embeddings
TOMATO_CACHE_EMBEDDING_PROVIDER=openai
TOMATO_PGVECTOR_DIM=1536
TOMATO_CACHE_THRESHOLD=0.94
TOMATO_CACHE_TTL_SECONDS=300

# Real providers (at least 2)
OPENAI_API_KEY=sk-...
OPENAI_MODEL=gpt-4o-mini
ANTHROPIC_API_KEY=sk-ant-...
ANTHROPIC_MODEL=claude-3-5-haiku-latest
```

> Never commit `.env` (already covered by `.gitignore`).

---

## Step 3: Start Full Multi-Service Stack (PostgreSQL + pgvector + Redis + Gateway)

```powershell
docker compose up --build -d
docker compose ps
```

Services started:
- **`postgres`** (`pgvector/pgvector:pg16`): durable control plane, traces, budgets, prompts, evals, mock orders, and HNSW vector index (`cache_entries.embedding_vec`).
- **`redis`** (`redis:7-alpine`): shared sliding-window RPM limits, shared circuit breaker state (Lua scripts), semantic cache hot layer, and **Redis Streams** async trace queue.
- **`tomato`**: FastAPI OpenAI-compatible gateway, control-plane API, admin UI, eval runner, MCP endpoint, and refund reference agent.

Check health & verify `pgvector` is active:
```powershell
curl.exe http://localhost:8000/health
curl.exe http://localhost:8000/api/eval/providers
curl.exe http://localhost:8000/api/dashboard -H "X-Tomato-Admin-Token: <your-admin-token>"
```
Confirm `"providers"` includes `"openai"` and `"anthropic"`, and `"guardrails.pgvector_enabled"` is `true`.

---

## Step 4: Verify Every Rubric Contract Live

1. **Create eval team (exact evaluator hook)**:
   ```powershell
   $team = Invoke-RestMethod -Method Post http://localhost:8000/api/eval/team `
     -ContentType "application/json" `
     -Body '{"rpm":30,"budget_inr":500,"blocked_topics":["crypto"]}'
   $KEY = $team.api_key
   ```
2. **OpenAI-compatible completion with unknown `"model": "auto"`**:
   ```powershell
   curl.exe http://localhost:8000/v1/chat/completions `
     -H "Authorization: Bearer $KEY" `
     -H "Content-Type: application/json" `
     -d '{\"model\":\"auto\",\"messages\":[{\"role\":\"user\",\"content\":\"Where is order ORD-1001?\"}]}'
   ```
3. **Chaos fallback test**:
   ```powershell
   curl.exe -i http://localhost:8000/v1/chat/completions `
     -H "Authorization: Bearer $KEY" `
     -H "X-Tomato-Chaos: fail-provider=openai" `
     -H "Content-Type: application/json" `
     -d '{\"model\":\"auto\",\"messages\":[{\"role\":\"user\",\"content\":\"Say hello.\"}]}'
   ```
   Confirm HTTP `200`, `X-Tomato-Fallback: 1`, and `X-Tomato-Provider: anthropic`.
4. **Streaming SSE + tool calls**: test in curl or via the OpenAI Python SDK pointing `base_url="http://localhost:8000/v1"`.
5. **PII redaction (English + Hindi + UPI + Card)**, **blocked topic (`400`)**, **RPM/budget (`429` with `Retry-After: 60`)**.
6. **Semantic cache hit & isolation**: repeat the exact/paraphrased query (expect `X-Tomato-Cache: hit`), change `ORD-1001` → `ORD-1002` (expect `miss`), and try with a second team's key (expect `miss`).
7. **Prompts & Evals**: open `http://localhost:8000`, sign in with `TOMATO_ADMIN_TOKEN`, go to **Prompts & Evals**, pick `refund-resolution`, select `llm_judge`, run evaluation across both real models, and click **Promote** on the winning version (zero deploy).
8. **Refund agent & Traces**: run order `ORD-1003` on **Refund Agent**, click a returned trace ID to inspect tokens, ₹ cost, latency, PII redaction count, and fallback flags.
9. **Bonus MCP server**:
   ```powershell
   curl.exe http://localhost:8000/mcp `
     -H "X-Tomato-Admin-Token: <your-admin-token>" `
     -H "Content-Type: application/json" `
     -d '{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"team_spend_leader\",\"arguments\":{\"window\":\"yesterday\"}}}'
   ```
   Available MCP tools: `team_spend_leader`, `platform_status`, `list_team_budgets`, `circuit_breaker_status`, `top_errors`.

---

## Step 5: Re-run Load Test Against Compose Stack

```powershell
python scripts/load_test.py --base-url http://localhost:8000 --admin-token <your-admin-token> --concurrency 50 --threshold-ms 50
```

Paste the live Docker Compose numbers into `README.md` alongside the local mock benchmark (`gateway_overhead_p95_ms: 11.8 ms`).

---

## Step 6: Walkthrough Cheat Sheet

Be ready to answer these 4 questions concisely:

1. **Where does the hot path end?**
   Right after the gateway sends the JSON response (or finishes yielding SSE chunks). Trace writes, DB cache writes, and shadow comparisons are handed off non-blocking via `put_nowait()` to Redis Streams (or `asyncio.Queue` locally) / a daemon thread.
2. **How does the circuit breaker open and close?**
   - **Closed → Open**: after `TOMATO_CIRCUIT_FAILURES` (default `3`) consecutive retryable errors (`408`/`429`/`5xx`). Chaos headers intentionally skip incrementing failures.
   - **Open → Half-Open**: after `TOMATO_CIRCUIT_OPEN_SECONDS` (default `15 s`). A Redis Lua script guarantees only **one** probe request passes through across workers.
   - **Half-Open → Closed / Open**: probe success closes & resets failures; probe failure immediately re-opens. Operators can also force reset via `POST /api/circuits/{provider}/reset` or the UI button.
3. **How do you stop the semantic cache from serving a wrong answer?**
   - Isolated strictly per team + model + policy + embedding model scope.
   - Excluded for streaming, tool calls, `response_format`, non-zero temperature, and prompts containing PII.
   - Exact numeric/order-ID anchor match (`ORD-1001` never hits `ORD-1002`).
   - Cosine similarity threshold (`TOMATO_CACHE_THRESHOLD=0.94`, backed by pgvector HNSW in Postgres) plus lexical Jaccard floor in local mode.
4. **What breaks first at 10× traffic?**
   - **Local mode**: single-worker uvicorn + SQLite write serialization.
   - **Production Compose**: row-level lock contention on `teams` budget updates (`UPDATE teams ... WHERE id=?`), single-process Python CPU overhead for regex PII redaction/streaming buffer checks, and Redis stream consumer throughput. Mitigations: shard/buffer budget counters in Redis with periodic DB reconciliation, scale uvicorn workers horizontally, move traces to ClickHouse, and enforce `pgvector` HNSW indexes with connection pooling.
