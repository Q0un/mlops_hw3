import json
import os
import re
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from starlette.responses import StreamingResponse

from .contracts import Account, Draft, ServiceID, ServiceStatus, Ticket
from .db import DB
from .settings import Auth, DATA, dumps, sha

DOMAIN_SCHEMA = """
CREATE TABLE IF NOT EXISTS tickets (
    workspace TEXT NOT NULL, ticket_id TEXT NOT NULL, owner TEXT NOT NULL, tenant TEXT NOT NULL,
    write_key TEXT, fingerprint TEXT, body TEXT NOT NULL,
    PRIMARY KEY (workspace,ticket_id), UNIQUE (workspace,tenant,owner,write_key)
);
CREATE TABLE IF NOT EXISTS domain_faults (workspace TEXT PRIMARY KEY, mode TEXT NOT NULL);
"""


def create_domain(db=None, auth=None, fixture=None):
    db = db or DB(os.getenv("DOMAIN_DB", ".runtime/domain.sqlite"))
    auth = auth or Auth()
    fixture = fixture or json.loads((DATA / "service_state.json").read_text())
    accounts = {row["tenant_id"]: Account.model_validate(row) for row in fixture["accounts"]}
    statuses = {(row["region"], row["service_id"]): ServiceStatus.model_validate(row)
                for row in fixture["service_statuses"]}

    def seed(workspace):
        with db.connect(write=True) as conn:
            for row in fixture["tickets"]:
                ticket = Ticket.model_validate(row)
                conn.execute(
                    "INSERT INTO tickets VALUES (%s,%s,%s,%s,NULL,NULL,%s) ON CONFLICT DO NOTHING",
                    (workspace, ticket.ticket_id, ticket.user_id, ticket.tenant_id, dumps(ticket.model_dump())),
                )

    @asynccontextmanager
    async def lifespan(_app):
        db.init(DOMAIN_SCHEMA)
        seed("live")
        yield

    app = FastAPI(title="NimbusDesk domain API", lifespan=lifespan)
    app.state.db = db

    def internal(request):
        if not auth.matches(auth.internal, request.headers.get("x-internal-token")):
            raise HTTPException(403, "internal_only")
        actor = auth.actor(request.headers.get("authorization"))
        workspace = request.headers.get("x-workspace", "live")
        if not actor:
            raise HTTPException(401, "identity_required")
        if workspace != "live" and not re.fullmatch(r"test-[a-f0-9]{32}", workspace):
            raise HTTPException(400, "invalid_workspace")
        if workspace != "live":
            seed(workspace)
        return actor, workspace

    @app.get("/health")
    async def health():
        with db.connect() as conn:
            conn.one("SELECT 1 FROM tickets LIMIT 1")
        return {"ok": True}

    @app.post("/seed")
    async def reseed(request: Request):
        _, workspace = internal(request)
        seed(workspace)
        return {"ok": True}

    @app.get("/account", response_model=Account)
    async def account(request: Request):
        actor, _ = internal(request)
        return accounts[actor.tenant]

    @app.get("/status/{service_id}", response_model=ServiceStatus)
    async def service_status(service_id: ServiceID, request: Request):
        actor, _ = internal(request)
        return statuses[accounts[actor.tenant].region, service_id]

    @app.get("/tickets/{ticket_id}", response_model=Ticket)
    async def ticket(ticket_id: str, request: Request):
        actor, workspace = internal(request)
        with db.connect() as conn:
            row = conn.one(
                """SELECT body FROM tickets WHERE workspace=%s AND ticket_id=%s AND tenant=%s
                AND (owner=%s OR %s='operator')""", (workspace, ticket_id, actor.tenant, actor.user, actor.role),
            )
        if not row:
            raise HTTPException(404, "ticket_unavailable")
        return json.loads(row["body"])

    @app.post("/tickets", response_model=Ticket)
    async def create(draft: Draft, request: Request):
        actor, workspace = internal(request)
        key = request.headers.get("idempotency-key", "")
        if not re.fullmatch(r"proposal:[a-f0-9]{32}", key):
            raise HTTPException(422, "invalid_write_key")
        data = draft.model_dump()
        fingerprint = sha(dumps(data))
        ticket_id = "T" + str(uuid.uuid4().int % 10**24).zfill(24)
        new_ticket = Ticket(**data, ticket_id=ticket_id, user_id=actor.user, tenant_id=actor.tenant, status="open")
        with db.connect(write=True) as conn:
            inserted = conn.one(
                """INSERT INTO tickets VALUES (%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (workspace,tenant,owner,write_key) DO NOTHING RETURNING ticket_id""",
                (workspace, ticket_id, actor.user, actor.tenant, key, fingerprint, dumps(new_ticket.model_dump())),
            )
            previous = conn.one(
                """SELECT body,fingerprint FROM tickets WHERE workspace=%s AND tenant=%s AND owner=%s
                AND write_key=%s""", (workspace, actor.tenant, actor.user, key),
            )
            if previous["fingerprint"] != fingerprint:
                raise HTTPException(409, "write_key_reused")
            lost = inserted and conn.one(
                "DELETE FROM domain_faults WHERE workspace=%s AND mode='lost_write_response_once' RETURNING mode",
                (workspace,),
            )
        if lost:
            async def broken_body():
                yield b'{"'
                raise ConnectionResetError("simulated_connection_loss_after_commit")

            return StreamingResponse(broken_body(), media_type="application/json")
        return json.loads(previous["body"])

    def test_workspace(request):
        workspace = request.headers.get("x-workspace", "")
        if (os.getenv("ENABLE_TEST_CONTROL") != "1" or not auth.matches(auth.internal, request.headers.get("x-internal-token"))
                or not re.fullmatch(r"test-[a-f0-9]{32}", workspace)):
            raise HTTPException(404, "unknown_endpoint")
        return workspace

    @app.post("/test/lost-write")
    async def lost_write(request: Request):
        workspace = test_workspace(request)
        with db.connect(write=True) as conn:
            conn.execute("INSERT INTO domain_faults VALUES (%s,'lost_write_response_once') ON CONFLICT DO NOTHING",
                         (workspace,))
        return {"ok": True}

    @app.get("/test/tickets")
    async def tickets(request: Request):
        workspace = test_workspace(request)
        with db.connect() as conn:
            rows = conn.all("SELECT body FROM tickets WHERE workspace=%s AND write_key IS NOT NULL", (workspace,))
        return [json.loads(row["body"]) for row in rows]

    @app.delete("/test/workspace")
    async def cleanup(request: Request):
        workspace = test_workspace(request)
        with db.connect(write=True) as conn:
            conn.execute("DELETE FROM domain_faults WHERE workspace=%s", (workspace,))
            conn.execute("DELETE FROM tickets WHERE workspace=%s", (workspace,))
        return {"ok": True}

    return app
