import json

from . import db, gateway


def tool_definitions():
    return [
        {
            "name": "team_spend_leader",
            "description": "Answer which team spent the most. window=yesterday uses completed trace cost; window=lifetime uses the team ledger.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "window": {"type": "string", "enum": ["yesterday", "lifetime"], "default": "yesterday"}
                },
            },
        },
        {
            "name": "platform_status",
            "description": "Summarize request volume, error rate, cache hit rate, and spend currently visible to the control plane.",
            "inputSchema": {"type": "object", "properties": {}},
        },
        {
            "name": "list_team_budgets",
            "description": "List teams ordered by budget utilization so operators can spot teams nearing INR or token limits.",
            "inputSchema": {
                "type": "object",
                "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 10}},
            },
        },
        {
            "name": "circuit_breaker_status",
            "description": "Report current circuit-breaker state and consecutive failures for LLM providers.",
            "inputSchema": {"type": "object", "properties": {}},
        },
        {
            "name": "top_errors",
            "description": "Show the most frequent recent gateway errors across traces.",
            "inputSchema": {
                "type": "object",
                "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5}},
            },
        },
    ]


def _leader(window):
    if window == "lifetime":
        row = db.fetchone(
            "SELECT id, name, spent_inr FROM teams ORDER BY spent_inr DESC, name ASC LIMIT 1"
        )
        if not row or row["spent_inr"] <= 0:
            return "No team has recorded spend yet."
        return row["name"] + " spent the most over the lifetime ledger: INR " + format(row["spent_inr"], ".6f") + "."
    row = db.fetchone(
        """SELECT t.name AS name, ROUND(SUM(tr.cost_inr), 6) AS spent
        FROM traces tr JOIN teams t ON t.id = tr.team_id
        WHERE date(tr.created_at) = date('now', '-1 day') AND tr.error IS NULL
        GROUP BY t.id ORDER BY spent DESC, t.name ASC LIMIT 1"""
    )
    if not row:
        return "No team spent anything yesterday."
    return row["name"] + " spent the most yesterday: INR " + format(row["spent"] or 0, ".6f") + "."


def _status():
    totals = db.fetchone(
        """SELECT COUNT(*) AS requests,
        COALESCE(SUM(CASE WHEN error IS NOT NULL THEN 1 ELSE 0 END), 0) AS errors,
        COALESCE(SUM(cache_hit), 0) AS hits,
        COALESCE(SUM(cost_inr), 0) AS spend
        FROM traces"""
    ) or {"requests": 0, "errors": 0, "hits": 0, "spend": 0}
    requests = totals["requests"] or 0
    error_rate = (totals["errors"] / requests) if requests else 0
    hit_rate = (totals["hits"] / requests) if requests else 0
    return (
        "Requests " + str(requests)
        + ", error rate " + format(error_rate, ".2%")
        + ", cache hit rate " + format(hit_rate, ".2%")
        + ", traced spend INR " + format(totals["spend"] or 0, ".4f") + "."
    )


def _team_budgets(limit):
    rows = db.fetchall(
        "SELECT name, spent_inr, budget_inr, spent_tokens, token_budget FROM teams ORDER BY spent_inr DESC LIMIT ?",
        (max(1, min(50, int(limit))),),
    )
    if not rows:
        return "No teams are registered."
    lines = []
    for row in rows:
        inr_pct = (row["spent_inr"] / row["budget_inr"] * 100) if row["budget_inr"] else 0.0
        tok_pct = (row["spent_tokens"] / row["token_budget"] * 100) if row["token_budget"] else 0.0
        lines.append(
            f"{row['name']}: INR {row['spent_inr']:.4f}/{row['budget_inr']:.2f} ({inr_pct:.1f}%), "
            f"tokens {row['spent_tokens']}/{row['token_budget']} ({tok_pct:.1f}%)"
        )
    return "\n".join(lines)


def _circuit_status():
    snapshot = gateway.circuit_snapshot()
    if not snapshot:
        return "All providers are closed (healthy) with zero recorded circuit failures."
    return "\n".join(
        f"{name}: state={info['state']}, consecutive_failures={info['consecutive_failures']}, open_for_ms={info['open_for_ms']}"
        for name, info in sorted(snapshot.items())
    )


def _top_errors(limit):
    rows = db.fetchall(
        """SELECT error, COUNT(*) AS count FROM traces
        WHERE error IS NOT NULL GROUP BY error ORDER BY count DESC LIMIT ?""",
        (max(1, min(20, int(limit))),),
    )
    if not rows:
        return "No errors recorded in traces."
    return "\n".join(f"{row['count']}x {row['error']}" for row in rows)


def call_tool(name, arguments):
    arguments = arguments or {}
    if name == "team_spend_leader":
        window = arguments.get("window", "yesterday")
        if window not in ("yesterday", "lifetime"):
            raise ValueError("window must be yesterday or lifetime")
        return _leader(window)
    if name == "platform_status":
        return _status()
    if name == "list_team_budgets":
        return _team_budgets(arguments.get("limit", 10))
    if name == "circuit_breaker_status":
        return _circuit_status()
    if name == "top_errors":
        return _top_errors(arguments.get("limit", 5))
    raise ValueError("Unknown tool")


def handle_rpc(message):
    if not isinstance(message, dict):
        return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid request"}}
    method = message.get("method")
    request_id = message.get("id")
    if method == "notifications/initialized":
        return None
    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "tomato-ai-platform", "version": "1.1.0"},
            },
        }
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": request_id, "result": {"tools": tool_definitions()}}
    if method == "tools/call":
        params = message.get("params") or {}
        try:
            text = call_tool(params.get("name"), params.get("arguments") or {})
            result = {"content": [{"type": "text", "text": text}], "isError": False}
        except ValueError as error:
            result = {"content": [{"type": "text", "text": str(error)}], "isError": True}
        return {"jsonrpc": "2.0", "id": request_id, "result": result}
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32601, "message": "Method not found"}}


def handle_stdio():
    """Line-delimited JSON-RPC for a local MCP client. Admin auth is the process boundary."""
    import sys
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            response = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}
        else:
            response = handle_rpc(message)
        if response is not None:
            sys.stdout.write(json.dumps(response) + "\n")
            sys.stdout.flush()
