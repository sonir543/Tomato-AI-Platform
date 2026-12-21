import os
import re
import sqlite3
import threading
from contextlib import nullcontext
from pathlib import Path


DB_PATH = os.getenv("TOMATO_DB_PATH", "data/tomato.db")
DATABASE_URL = os.getenv("TOMATO_DATABASE_URL", "")
_lock = threading.RLock()
_teams_by_hash = {}
_teams_by_id = {}
_postgres_pool = None
_postgres_pool_lock = threading.Lock()
_sqlite_connection = None
_sqlite_connection_lock = threading.Lock()
_pgvector_enabled = False


def _is_postgres():
    return DATABASE_URL.startswith(("postgres://", "postgresql://"))


def _connection_lock():
    return nullcontext() if _is_postgres() else _lock


def _adapt_sql(query):
    if not _is_postgres():
        return query

    ignored = re.search(r"\bINSERT\s+OR\s+IGNORE\s+INTO\b", query, re.I)
    if ignored:
        query = re.sub(r"\bINSERT\s+OR\s+IGNORE\s+INTO\b", "INSERT INTO", query, flags=re.I)
        query = query.rstrip().rstrip(";") + " ON CONFLICT DO NOTHING"

    replaced = re.match(
        r"\s*INSERT\s+OR\s+REPLACE\s+INTO\s+([A-Za-z0-9_]+)\s*\(([^)]+)\)\s*(VALUES\s*\(.*\))\s*;?\s*$",
        query,
        re.I | re.S,
    )
    if replaced:
        table, columns_text, values = replaced.groups()
        columns = [column.strip() for column in columns_text.split(",")]
        updates = [column for column in columns if column.lower() != "id"]
        query = (
            "INSERT INTO " + table + " (" + columns_text + ") " + values
            + " ON CONFLICT (id) DO UPDATE SET "
            + ", ".join(column + "=EXCLUDED." + column for column in updates)
        )

    query = query.replace("MAX(0,", "GREATEST(0,")
    query = query.replace(
        "date(tr.created_at) = date('now', '-1 day')",
        "tr.created_at::date = CURRENT_DATE - INTERVAL '1 day'",
    )
    return query.replace("?", "%s")


class _PooledPostgresConnection:
    def __init__(self, pool):
        self._pool = pool
        self._connection = pool.getconn()

    def execute(self, query, params=()):
        return self._connection.execute(_adapt_sql(query), params)

    def commit(self):
        self._connection.commit()

    def rollback(self):
        self._connection.rollback()

    def close(self):
        try:
            # Close read-only implicit transactions cleanly before returning to pool.
            info = getattr(self._connection, "info", None)
            if info is not None and getattr(info, "transaction_status", 0) != 0:
                self._connection.rollback()
        finally:
            self._pool.putconn(self._connection)


def _get_postgres_pool():
    global _postgres_pool
    with _postgres_pool_lock:
        if _postgres_pool is None:
            from psycopg.rows import dict_row
            from psycopg_pool import ConnectionPool

            _postgres_pool = ConnectionPool(
                conninfo=DATABASE_URL,
                min_size=int(os.getenv("TOMATO_DB_POOL_MIN", "2")),
                max_size=int(os.getenv("TOMATO_DB_POOL_MAX", "20")),
                max_idle=120,
                check=ConnectionPool.check_connection,
                kwargs={"row_factory": dict_row},
                open=False,
            )
            _postgres_pool.open(wait=True)
        return _postgres_pool


def close_pool():
    global _postgres_pool, _sqlite_connection
    with _postgres_pool_lock:
        if _postgres_pool is not None:
            _postgres_pool.close()
            _postgres_pool = None
    with _sqlite_connection_lock:
        if _sqlite_connection is not None:
            _sqlite_connection.close()
            _sqlite_connection = None


def connect():
    if _is_postgres():
        return _PooledPostgresConnection(_get_postgres_pool())
    global _sqlite_connection
    with _sqlite_connection_lock:
        if _sqlite_connection is None:
            Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
            _sqlite_connection = sqlite3.connect(DB_PATH, timeout=5, check_same_thread=False)
            _sqlite_connection.row_factory = sqlite3.Row
            _sqlite_connection.execute("PRAGMA journal_mode=WAL")
            _sqlite_connection.execute("PRAGMA busy_timeout=5000")
            _sqlite_connection.execute("PRAGMA foreign_keys=ON")
            _sqlite_connection.execute("PRAGMA synchronous=NORMAL")
        return _sqlite_connection


def release_connection(connection):
    if _is_postgres():
        connection.close()


def _remember_team(row):
    if not row:
        return None
    team = dict(row)
    _teams_by_hash[team["key_hash"]] = team
    _teams_by_id[team["id"]] = team
    return dict(team)


def invalidate_teams():
    _teams_by_hash.clear()
    _teams_by_id.clear()


def init_db():
    with _lock:
        db = connect()
        try:
            schema = """
                CREATE TABLE IF NOT EXISTS teams (
                    id TEXT PRIMARY KEY, name TEXT NOT NULL, key_hash TEXT NOT NULL UNIQUE,
                    rpm INTEGER NOT NULL DEFAULT 60, budget_inr REAL NOT NULL DEFAULT 1000,
                    spent_inr REAL NOT NULL DEFAULT 0, reserved_inr REAL NOT NULL DEFAULT 0,
                    token_budget INTEGER NOT NULL DEFAULT 1000000, spent_tokens INTEGER NOT NULL DEFAULT 0,
                    reserved_tokens INTEGER NOT NULL DEFAULT 0,
                    blocked_topics TEXT NOT NULL DEFAULT '[]',
                    policy TEXT NOT NULL DEFAULT 'cheapest', created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS api_keys (
                    id TEXT PRIMARY KEY, team_id TEXT NOT NULL, key_hash TEXT NOT NULL UNIQUE,
                    name TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    revoked_at TEXT, FOREIGN KEY(team_id) REFERENCES teams(id)
                );
                CREATE TABLE IF NOT EXISTS team_members (
                    id TEXT PRIMARY KEY, team_id TEXT NOT NULL, token_hash TEXT NOT NULL UNIQUE,
                    name TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('owner','admin','viewer')),
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, revoked_at TEXT,
                    FOREIGN KEY(team_id) REFERENCES teams(id)
                );
                CREATE TABLE IF NOT EXISTS mock_orders (
                    order_id TEXT PRIMARY KEY, customer TEXT NOT NULL, item TEXT NOT NULL,
                    status TEXT NOT NULL, amount_inr REAL NOT NULL,
                    refund_eligible INTEGER NOT NULL DEFAULT 0,
                    refund_status TEXT NOT NULL DEFAULT 'none',
                    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS traces (
                    id TEXT PRIMARY KEY, team_id TEXT NOT NULL, route TEXT, provider TEXT,
                    model TEXT, input_tokens INTEGER NOT NULL DEFAULT 0, output_tokens INTEGER NOT NULL DEFAULT 0,
                    cost_inr REAL NOT NULL DEFAULT 0, latency_ms REAL NOT NULL DEFAULT 0,
                    cache_hit INTEGER NOT NULL DEFAULT 0, fallback INTEGER NOT NULL DEFAULT 0,
                    error TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    provider_ms REAL NOT NULL DEFAULT 0, overhead_ms REAL NOT NULL DEFAULT 0,
                    ab_variant TEXT, embedding_tokens INTEGER NOT NULL DEFAULT 0,
                    embedding_cost_inr REAL NOT NULL DEFAULT 0,
                    pii_redactions INTEGER NOT NULL DEFAULT 0,
                    schema_repaired INTEGER NOT NULL DEFAULT 0,
                    FOREIGN KEY(team_id) REFERENCES teams(id)
                );
                CREATE INDEX IF NOT EXISTS traces_team_created ON traces(team_id, created_at);
                CREATE INDEX IF NOT EXISTS traces_created ON traces(created_at);
                CREATE TABLE IF NOT EXISTS cache_entries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, team_id TEXT NOT NULL, cache_key TEXT NOT NULL,
                    embedding TEXT NOT NULL, response TEXT NOT NULL, expires_at REAL NOT NULL,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    anchors TEXT NOT NULL DEFAULT '[]', tokens TEXT NOT NULL DEFAULT '[]',
                    FOREIGN KEY(team_id) REFERENCES teams(id)
                );
                CREATE INDEX IF NOT EXISTS cache_team_key ON cache_entries(team_id, cache_key);
                CREATE TABLE IF NOT EXISTS prompts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, version INTEGER NOT NULL,
                    content TEXT NOT NULL, variables TEXT NOT NULL DEFAULT '[]', active INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, UNIQUE(name, version)
                );
                CREATE TABLE IF NOT EXISTS eval_runs (
                    id TEXT PRIMARY KEY, prompt_name TEXT NOT NULL, result TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'complete',
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS eval_datasets (
                    id TEXT PRIMARY KEY, name TEXT NOT NULL, cases TEXT NOT NULL,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shadow_runs (
                    id TEXT PRIMARY KEY, trace_id TEXT NOT NULL, team_id TEXT NOT NULL,
                    primary_provider TEXT, shadow_provider TEXT,
                    primary_output TEXT, shadow_output TEXT,
                    primary_ms REAL NOT NULL DEFAULT 0, shadow_ms REAL NOT NULL DEFAULT 0,
                    primary_cost REAL NOT NULL DEFAULT 0, shadow_cost REAL NOT NULL DEFAULT 0,
                    same_answer INTEGER NOT NULL DEFAULT 0, error TEXT,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                """
            if _is_postgres():
                schema = schema.replace("INTEGER PRIMARY KEY AUTOINCREMENT", "BIGSERIAL PRIMARY KEY")
                schema = schema.replace(" REAL ", " DOUBLE PRECISION ")
                schema = schema.replace(
                    "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP",
                    "TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP::text)",
                )
                for statement in schema.split(";"):
                    if statement.strip():
                        db.execute(statement)
            else:
                db.executescript(schema)
            _add_columns(db, "teams", {
                "reserved_inr": "REAL NOT NULL DEFAULT 0",
                "token_budget": "INTEGER NOT NULL DEFAULT 1000000",
                "spent_tokens": "INTEGER NOT NULL DEFAULT 0",
                "reserved_tokens": "INTEGER NOT NULL DEFAULT 0",
            })
            _add_columns(db, "traces", {
                "provider_ms": "REAL NOT NULL DEFAULT 0",
                "overhead_ms": "REAL NOT NULL DEFAULT 0",
                "ab_variant": "TEXT",
                "embedding_tokens": "INTEGER NOT NULL DEFAULT 0",
                "embedding_cost_inr": "REAL NOT NULL DEFAULT 0",
                "pii_redactions": "INTEGER NOT NULL DEFAULT 0",
                "schema_repaired": "INTEGER NOT NULL DEFAULT 0",
            })
            if _is_postgres():
                _init_pgvector(db)
            _add_columns(db, "cache_entries", {
                "anchors": "TEXT NOT NULL DEFAULT '[]'",
                "tokens": "TEXT NOT NULL DEFAULT '[]'",
            })
            _add_columns(db, "eval_runs", {"status": "TEXT NOT NULL DEFAULT 'complete'"})
            db.execute(
                """INSERT OR IGNORE INTO api_keys(id,team_id,key_hash,name)
                SELECT 'legacy_' || substr(key_hash,1,40),id,key_hash,'legacy'
                FROM teams"""
            )
            for order in (
                ("ORD-1001", "Maya", "Wireless headphones", "delivered", 2499, 1),
                ("ORD-1002", "Arjun", "Coffee maker", "processing", 3999, 0),
                ("ORD-1003", "Isha", "Desk lamp", "delivered", 1299, 1),
            ):
                db.execute(
                    """INSERT OR IGNORE INTO mock_orders
                    (order_id,customer,item,status,amount_inr,refund_eligible)
                    VALUES(?,?,?,?,?,?)""",
                    order,
                )
            if not _is_postgres():
                # SQLite is used as a single-process development store.
                db.execute("UPDATE teams SET reserved_inr=0, reserved_tokens=0")
            db.commit()
            invalidate_teams()
        finally:
            release_connection(db)


def _init_pgvector(db):
    global _pgvector_enabled
    try:
        dim = max(2, int(os.getenv("TOMATO_PGVECTOR_DIM", "1536")))
        db.execute("CREATE EXTENSION IF NOT EXISTS vector")
        db.execute(f"ALTER TABLE cache_entries ADD COLUMN IF NOT EXISTS embedding_vec vector({dim})")
        db.execute(
            "CREATE INDEX IF NOT EXISTS cache_embedding_hnsw "
            "ON cache_entries USING hnsw (embedding_vec vector_cosine_ops)"
        )
        db.commit()
        _pgvector_enabled = True
    except Exception:
        db.rollback()
        _pgvector_enabled = False


def pgvector_enabled():
    return _is_postgres() and _pgvector_enabled


def _to_pgvector_literal(embedding):
    """Format dense numeric-keyed embedding dict as pgvector literal '[0.1,0.2,...]'."""
    if not isinstance(embedding, dict) or not embedding:
        return None
    try:
        dim = max(2, int(os.getenv("TOMATO_PGVECTOR_DIM", "1536")))
        indexed = sorted(((int(k), float(v)) for k, v in embedding.items()), key=lambda pair: pair[0])
    except (TypeError, ValueError):
        return None
    if len(indexed) != dim:
        return None
    return "[" + ",".join(format(value, ".6g") for _, value in indexed) + "]"


def search_cache_pgvector(team_id, scope, query_embedding, anchors, threshold, now_ts, limit=5):
    if not pgvector_enabled():
        return None
    literal = _to_pgvector_literal(query_embedding)
    if not literal:
        return None
    prefix = scope + ":%"
    rows = fetchall(
        """SELECT response, anchors, (1 - (embedding_vec <=> %s::vector)) AS similarity
        FROM cache_entries
        WHERE team_id = %s AND cache_key LIKE %s AND expires_at > %s AND embedding_vec IS NOT NULL
        ORDER BY embedding_vec <=> %s::vector ASC
        LIMIT %s""",
        (literal, team_id, prefix, now_ts, literal, max(1, min(25, limit))),
    )
    import json as _json
    for row in rows:
        if float(row.get("similarity") or 0.0) < threshold:
            break
        entry_anchors = _json.loads(row.get("anchors") or "[]")
        if entry_anchors == anchors:
            return _json.loads(row["response"])
    return None


def _add_columns(db, table, columns):
    if _is_postgres():
        for name, definition in columns.items():
            definition = definition.replace("REAL", "DOUBLE PRECISION")
            db.execute("ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS " + name + " " + definition)
        return
    existing = {row["name"] for row in db.execute("PRAGMA table_info(" + table + ")")}
    for name, definition in columns.items():
        if name not in existing:
            db.execute("ALTER TABLE " + table + " ADD COLUMN " + name + " " + definition)


def fetchone(query, params=()):
    with _connection_lock():
        connection = connect()
        try:
            row = connection.execute(_adapt_sql(query), params).fetchone()
            return dict(row) if row else None
        finally:
            release_connection(connection)


def fetchall(query, params=()):
    with _connection_lock():
        connection = connect()
        try:
            return [dict(row) for row in connection.execute(_adapt_sql(query), params).fetchall()]
        finally:
            release_connection(connection)


def execute(query, params=()):
    with _connection_lock():
        connection = connect()
        try:
            cursor = connection.execute(_adapt_sql(query), params)
            connection.commit()
            return getattr(cursor, "lastrowid", None)
        finally:
            release_connection(connection)


def execute_transaction(statements):
    with _connection_lock():
        connection = connect()
        try:
            for query, params in statements:
                connection.execute(_adapt_sql(query), params)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            release_connection(connection)


def revoke_team_member(team_id, member_id):
    with _connection_lock():
        connection = connect()
        try:
            if _is_postgres():
                connection.execute(
                    _adapt_sql("SELECT id FROM teams WHERE id=? FOR UPDATE"),
                    (team_id,),
                )
            cursor = connection.execute(
                _adapt_sql("""UPDATE team_members SET revoked_at=CURRENT_TIMESTAMP
                WHERE id=? AND team_id=? AND revoked_at IS NULL
                AND (role<>'owner' OR (
                    SELECT COUNT(*) FROM team_members
                    WHERE team_id=? AND role='owner' AND revoked_at IS NULL
                )>1)"""),
                (member_id, team_id, team_id),
            )
            connection.commit()
            return cursor.rowcount == 1
        except BaseException:
            connection.rollback()
            raise
        finally:
            release_connection(connection)


def reset_mock_orders():
    execute_transaction([
        (
            """UPDATE mock_orders SET customer=?,item=?,status=?,amount_inr=?,
            refund_eligible=?,refund_status='none',updated_at=CURRENT_TIMESTAMP WHERE order_id=?""",
            ("Maya", "Wireless headphones", "delivered", 2499, 1, "ORD-1001"),
        ),
        (
            """UPDATE mock_orders SET customer=?,item=?,status=?,amount_inr=?,
            refund_eligible=?,refund_status='none',updated_at=CURRENT_TIMESTAMP WHERE order_id=?""",
            ("Arjun", "Coffee maker", "processing", 3999, 0, "ORD-1002"),
        ),
        (
            """UPDATE mock_orders SET customer=?,item=?,status=?,amount_inr=?,
            refund_eligible=?,refund_status='none',updated_at=CURRENT_TIMESTAMP WHERE order_id=?""",
            ("Isha", "Desk lamp", "delivered", 1299, 1, "ORD-1003"),
        ),
    ])


def mock_order(order_id):
    return fetchone(
        """SELECT order_id,customer,item,status,amount_inr,refund_eligible,refund_status,updated_at
        FROM mock_orders WHERE order_id=?""",
        (order_id,),
    )


def mock_order_ids():
    return [row["order_id"] for row in fetchall("SELECT order_id FROM mock_orders ORDER BY order_id")]


def issue_mock_refund(order_id):
    with _connection_lock():
        connection = connect()
        try:
            cursor = connection.execute(
                _adapt_sql("""UPDATE mock_orders
                SET status='refunded',refund_eligible=0,refund_status='issued',updated_at=CURRENT_TIMESTAMP
                WHERE order_id=? AND status='delivered' AND refund_eligible=1 AND refund_status<>'issued'"""),
                (order_id,),
            )
            if cursor.rowcount == 1:
                row = connection.execute(
                    _adapt_sql("SELECT order_id,amount_inr FROM mock_orders WHERE order_id=?"),
                    (order_id,),
                ).fetchone()
                connection.commit()
                return {"status": "refund_issued", "order_id": row["order_id"], "amount_inr": row["amount_inr"]}
            row = connection.execute(
                _adapt_sql("SELECT order_id,status,amount_inr,refund_status FROM mock_orders WHERE order_id=?"),
                (order_id,),
            ).fetchone()
            connection.commit()
            if not row:
                return {"error": "Order not found"}
            if row["refund_status"] == "issued":
                return {"status": "already_refunded", "order_id": row["order_id"], "amount_inr": row["amount_inr"]}
            return {"error": "Order is not eligible for refund", "status": row["status"]}
        except BaseException:
            connection.rollback()
            raise
        finally:
            release_connection(connection)


def team_by_hash(key_hash):
    cached = None if _is_postgres() else _teams_by_hash.get(key_hash)
    if cached:
        return dict(cached)
    row = fetchone(
        """SELECT t.*, k.key_hash FROM api_keys k
        JOIN teams t ON t.id=k.team_id
        WHERE k.key_hash=? AND k.revoked_at IS NULL""",
        (key_hash,),
    )
    with _lock:
        return _remember_team(row) if row else None


def team_by_id(team_id):
    cached = None if _is_postgres() else _teams_by_id.get(team_id)
    if cached:
        return dict(cached)
    row = fetchone("SELECT * FROM teams WHERE id=?", (team_id,))
    with _lock:
        return _remember_team(row) if row else None


def reserve_budget(team_id, estimated_inr, estimated_tokens):
    """Atomically hold budget. Returns False when the team cannot afford the estimate."""
    with _connection_lock():
        connection = connect()
        try:
            cursor = connection.execute(
                _adapt_sql("""UPDATE teams SET reserved_inr=reserved_inr+?, reserved_tokens=reserved_tokens+?
                WHERE id=? AND spent_inr+reserved_inr+? <= budget_inr
                AND spent_tokens+reserved_tokens+? <= token_budget"""),
                (estimated_inr, estimated_tokens, team_id, estimated_inr, estimated_tokens),
            )
            connection.commit()
            allowed = cursor.rowcount == 1
            if allowed:
                cached = _teams_by_id.get(team_id)
                if cached:
                    cached["reserved_inr"] = cached.get("reserved_inr", 0) + estimated_inr
                    cached["reserved_tokens"] = cached.get("reserved_tokens", 0) + estimated_tokens
            return allowed
        finally:
            release_connection(connection)


def settle_budget(team_id, reserved_inr, reserved_tokens, actual_cost, actual_tokens):
    with _connection_lock():
        connection = connect()
        try:
            connection.execute(
                _adapt_sql("""UPDATE teams SET reserved_inr=MAX(0, reserved_inr-?),
                reserved_tokens=MAX(0, reserved_tokens-?), spent_inr=spent_inr+?,
                spent_tokens=spent_tokens+? WHERE id=?"""),
                (reserved_inr, reserved_tokens, actual_cost, actual_tokens, team_id),
            )
            connection.commit()
            cached = _teams_by_id.get(team_id)
            if cached:
                cached["reserved_inr"] = max(0, cached.get("reserved_inr", 0) - reserved_inr)
                cached["reserved_tokens"] = max(0, cached.get("reserved_tokens", 0) - reserved_tokens)
                cached["spent_inr"] = cached.get("spent_inr", 0) + actual_cost
                cached["spent_tokens"] = cached.get("spent_tokens", 0) + actual_tokens
        finally:
            release_connection(connection)


def budget_snapshot(team_id):
    row = fetchone(
        "SELECT budget_inr, spent_inr, reserved_inr, token_budget, spent_tokens, reserved_tokens FROM teams WHERE id=?",
        (team_id,),
    )
    return row
