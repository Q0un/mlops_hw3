import json
import re
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from .settings import dumps, sha

SCHEMA = """
CREATE TABLE IF NOT EXISTS request_log (
    id TEXT PRIMARY KEY, workspace TEXT NOT NULL, tenant TEXT NOT NULL, owner TEXT NOT NULL,
    session TEXT NOT NULL, key TEXT NOT NULL, fingerprint TEXT NOT NULL, config TEXT NOT NULL,
    state TEXT NOT NULL, operation TEXT NOT NULL, input TEXT NOT NULL, expires DOUBLE PRECISION NOT NULL,
    started DOUBLE PRECISION NOT NULL, response TEXT, trace TEXT, memory_refs TEXT,
    UNIQUE (workspace, tenant, owner, session, key)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_request
    ON request_log(workspace, tenant, owner, session) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS request_history
    ON request_log(workspace, tenant, owner, session, started);
CREATE TABLE IF NOT EXISTS proposals (
    id TEXT PRIMARY KEY, workspace TEXT NOT NULL, tenant TEXT NOT NULL, owner TEXT NOT NULL,
    session TEXT NOT NULL, draft TEXT NOT NULL, state TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS proposal_session ON proposals(workspace, tenant, owner, session);
CREATE TABLE IF NOT EXISTS memory (
    workspace TEXT NOT NULL, tenant TEXT NOT NULL, owner TEXT NOT NULL, key TEXT NOT NULL,
    version INTEGER NOT NULL, deleted INTEGER NOT NULL, value TEXT NOT NULL,
    PRIMARY KEY (workspace, tenant, owner, key)
);
CREATE TABLE IF NOT EXISTS memory_vectors (
    workspace TEXT NOT NULL, tenant TEXT NOT NULL, owner TEXT NOT NULL, key TEXT NOT NULL,
    version INTEGER NOT NULL, embedding VECTOR_TYPE NOT NULL,
    PRIMARY KEY (workspace, tenant, owner, key)
);
CREATE TABLE IF NOT EXISTS corpus (slot INTEGER PRIMARY KEY, version TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS chunks (
    corpus TEXT NOT NULL, document_id TEXT NOT NULL, version INTEGER NOT NULL, chunk_id INTEGER NOT NULL,
    scope TEXT NOT NULL, tenant TEXT, status TEXT NOT NULL, kind TEXT NOT NULL,
    title TEXT NOT NULL, body TEXT NOT NULL, offset_start INTEGER NOT NULL, offset_end INTEGER NOT NULL,
    embedding VECTOR_TYPE NOT NULL,
    PRIMARY KEY (corpus, document_id, version, chunk_id)
);
"""


class Session:
    def __init__(self, conn, pg):
        self.conn = conn
        self.pg = pg

    def execute(self, query, args=()):
        if not self.pg:
            query = re.sub(r"%s(?:::vector)?", "?", query)
        return self.conn.execute(query, args)

    def one(self, query, args=()):
        return self.execute(query, args).fetchone()

    def all(self, query, args=()):
        return self.execute(query, args).fetchall()


class DB:
    def __init__(self, dsn):
        self.dsn = dsn
        self.pg = dsn.startswith(("postgresql://", "postgres://"))
        if not self.pg:
            Path(dsn).parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def connect(self, write=False):
        if self.pg:
            import psycopg
            from psycopg.rows import dict_row

            with psycopg.connect(
                self.dsn, row_factory=dict_row, connect_timeout=2,
                options="-c statement_timeout=2500 -c lock_timeout=1500",
            ) as conn:
                yield Session(conn, True)
            return
        conn = sqlite3.connect(self.dsn, timeout=2)
        conn.row_factory = sqlite3.Row
        try:
            if write:
                conn.execute("BEGIN IMMEDIATE")
            with conn:
                yield Session(conn, False)
        finally:
            conn.close()

    def init(self, schema=SCHEMA):
        with self.connect(write=True) as db:
            if self.pg and "VECTOR_TYPE" in schema:
                db.execute("CREATE EXTENSION IF NOT EXISTS vector")
            for statement in schema.replace("VECTOR_TYPE", "vector(384)" if self.pg else "TEXT").split(";"):
                if statement.strip():
                    db.execute(statement)


def identity(workspace, actor):
    return workspace, actor.tenant, actor.user


def scope(workspace, actor, session):
    return (*identity(workspace, actor), session)


OWNER = "workspace=%s AND tenant=%s AND owner=%s"
SESSION = f"{OWNER} AND session=%s"


class Store(DB):
    def begin(self, where, key, operation, payload, version, deadline):
        fingerprint = sha(dumps([operation, payload]))
        request_id = uuid.uuid4().hex
        now = time.time()
        with self.connect(write=True) as db:
            db.execute(
                f"UPDATE request_log SET state='failed', response=%s WHERE {SESSION} AND state='running' AND expires<%s",
                (dumps({"code": "lease_expired"}), *where, now),
            )
            previous = db.one(f"SELECT * FROM request_log WHERE {SESSION} AND key=%s", (*where, key))
            if previous:
                if previous["fingerprint"] != fingerprint:
                    return "mismatch", previous
                return ("busy" if previous["state"] == "running" else "replay"), previous
            row = db.one(
                """INSERT INTO request_log
                (id,workspace,tenant,owner,session,key,fingerprint,config,state,operation,input,expires,started)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'running',%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING *""",
                (request_id, *where, key, fingerprint, dumps(version), operation, dumps(payload), now + deadline + 5, now),
            )
            if row:
                return "new", row
            previous = db.one(f"SELECT * FROM request_log WHERE {SESSION} AND key=%s", (*where, key))
            if previous and previous["fingerprint"] != fingerprint:
                return "mismatch", previous
            return ("replay" if previous and previous["state"] != "running" else "busy"), previous

    def finish(self, row, state, response, trace, refs=(), proposal=None):
        where = tuple(row[key] for key in ("workspace", "tenant", "owner", "session"))
        with self.connect(write=True) as db:
            updated = db.one(
                """UPDATE request_log SET state=%s,response=%s,trace=%s,memory_refs=%s
                WHERE id=%s AND state='running' RETURNING id""",
                (state, dumps(response), dumps(trace), dumps(refs), row["id"]),
            )
            if updated and state == "completed" and proposal:
                db.execute(f"UPDATE proposals SET state='replaced' WHERE {SESSION} AND state='pending'", where)
                db.execute(
                    "INSERT INTO proposals VALUES (%s,%s,%s,%s,%s,%s,'pending')",
                    (proposal["proposal_id"], *where, dumps(proposal["draft"])),
                )
            return updated is not None

    def get(self, where, request_id):
        with self.connect(write=True) as db:
            db.execute(
                f"UPDATE request_log SET state='failed',response=%s WHERE {OWNER} AND id=%s AND state='running' AND expires<%s",
                (dumps({"code": "lease_expired"}), *where, request_id, time.time()),
            )
            return db.one(f"SELECT * FROM request_log WHERE {OWNER} AND id=%s", (*where, request_id))

    def history(self, where):
        with self.connect() as db:
            rows = db.all(
                f"""SELECT id,input,response,memory_refs FROM request_log WHERE {SESSION}
                AND state='completed' AND operation='message' ORDER BY started DESC LIMIT 8""", where,
            )
            facts = {
                row["key"]: row["version"] for row in db.all(
                    f"SELECT key,version FROM memory WHERE {OWNER} AND deleted=0", where[:3],
                )
            }
        result = []
        for row in reversed(rows):
            refs = json.loads(row["memory_refs"] or "[]")
            if all(facts.get(key) == version for key, version in refs):
                result.append({
                    "id": row["id"], "user": json.loads(row["input"])["text"],
                    "answer": json.loads(row["response"])["text"], "memory_refs": refs,
                })
        return result

    def proposal(self, where, proposal_id=None):
        with self.connect() as db:
            if proposal_id:
                return db.one(f"SELECT * FROM proposals WHERE {SESSION} AND id=%s", (*where, proposal_id))
            return db.one(f"SELECT * FROM proposals WHERE {SESSION} AND state='pending'", where)

    def consume(self, where, proposal_id):
        with self.connect(write=True) as db:
            db.execute(f"UPDATE proposals SET state='used' WHERE {SESSION} AND id=%s", (*where, proposal_id))
