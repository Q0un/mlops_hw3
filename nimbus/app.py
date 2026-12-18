import asyncio
import json
import os
import re
import time
from contextlib import aclosing, asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

from .agent import Agent, DomainClient
from .contracts import Confirmation, Fact, Message, TOOLS
from .db import OWNER, Store, identity, scope
from .llm import Failure, OpenAIModel
from .metrics import Trace
from .search import rebuild_memory, seed, write_memory
from .settings import Auth, DATA, ID, ROOT, Settings, dumps, read_jsonl, sha


def sse(event, data):
    return f"event: {event}\ndata: {dumps(data)}\n\n"


class Arrival:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            scope.setdefault("state", {})["arrived"] = time.perf_counter()
        await self.app(scope, receive, send)


class EventStream(StreamingResponse):
    def __init__(self, iterator, request_id, on_close=None):
        self.on_close = on_close
        super().__init__(iterator, media_type="text/event-stream", headers={
            "X-Request-ID": request_id, "Cache-Control": "no-store", "X-Accel-Buffering": "no",
        })

    async def __call__(self, scope, receive, send):
        sender = asyncio.create_task(self.stream_response(send))
        watcher = asyncio.create_task(self.listen_for_disconnect(receive))
        try:
            done, _ = await asyncio.wait((sender, watcher), return_when=asyncio.FIRST_COMPLETED)
            if sender in done:
                sender.result()
        except OSError:
            pass
        finally:
            for task in (sender, watcher):
                if not task.done():
                    task.cancel()
            await asyncio.gather(sender, watcher, return_exceptions=True)
            await self.body_iterator.aclose()
            if self.on_close:
                self.on_close()


def create_app(store=None, model=None, domain_http=None, settings=None, auth=None):
    store = store or Store(os.getenv("DATABASE_URL", ".runtime/agent.sqlite"))
    settings = settings or Settings()
    auth = auth or Auth()
    close_model, close_domain = model is None, domain_http is None
    model = model or OpenAIModel(settings)
    domain_http = domain_http or httpx.AsyncClient(base_url=os.getenv("DOMAIN_URL", "http://127.0.0.1:8082"), trust_env=False)
    domain = DomainClient(domain_http, auth.internal)
    agent = Agent(store, model, domain, settings)
    version = {
        **settings.version,
        "tool_schema_sha": sha(dumps({name: [m.model_json_schema() for m in schemas] for name, schemas in TOOLS.items()})),
        "provider": getattr(model, "label", "openai_compatible"),
        "weights_sha": getattr(model, "digest", None),
        "storage": "pgvector" if store.pg else "sqlite",
    }
    active = 0
    faults = {}
    secrets = (*auth.tokens, auth.admin, auth.internal, settings.api_key)

    @asynccontextmanager
    async def lifespan(_app):
        if not auth.tokens or not auth.internal:
            raise RuntimeError("Set user and internal service tokens")
        store.init()
        seed(store, read_jsonl(DATA / "knowledge.jsonl"), settings)
        try:
            yield
        finally:
            if close_model:
                await model.client.aclose()
            if close_domain:
                await domain_http.aclose()

    app = FastAPI(title="NimbusDesk", lifespan=lifespan)
    app.state.store = store
    app.state.version = version

    app.add_middleware(Arrival)

    def workspace(request):
        name = request.headers.get("x-workspace", "live")
        if name != "live" and not (
            os.getenv("ENABLE_TEST_CONTROL") == "1"
            and auth.matches(auth.admin, request.headers.get("x-admin-token"))
            and re.fullmatch(r"test-[a-f0-9]{32}", name)
        ):
            raise HTTPException(403, "invalid_workspace")
        return name

    def authenticate(request):
        authorization = request.headers.get("authorization", "")
        actor = auth.actor(authorization)
        if not actor:
            raise HTTPException(401, "identity_required")
        return actor, workspace(request), authorization

    def admin(request):
        if not auth.matches(auth.admin, request.headers.get("x-admin-token")):
            raise HTTPException(403, "admin_required")
        return workspace(request)

    def isolated(request):
        name = admin(request)
        if name == "live":
            raise HTTPException(403, "test_workspace_required")
        return name

    def corpus_version():
        with store.connect() as db:
            row = db.one("SELECT version FROM corpus WHERE slot=1")
        return row["version"] if row else None

    @app.get("/health")
    async def health():
        try:
            corpus = corpus_version()
            with store.connect() as db:
                db.one("SELECT 1 FROM memory_vectors LIMIT 1")
            db_ok = True
        except Exception:
            db_ok, corpus = False, None
        try:
            response = await domain_http.get("/health", timeout=2)
            domain_ok = response.is_success
        except httpx.HTTPError:
            domain_ok = False
        try:
            provider = await model.health()
            llm = {"reachable": True, **provider}
        except Exception as exc:
            llm = {"reachable": False, "error": type(exc).__name__}
        ready = bool(db_ok and corpus and domain_ok)
        return JSONResponse({"ready": ready, "db": db_ok, "vector": bool(corpus), "domain": domain_ok,
                             "llm": llm, "version": version}, status_code=200 if ready else 503)

    @app.get("/tool-schemas")
    async def tool_schemas():
        return {name: {"arguments": args.model_json_schema(), "result": result.model_json_schema()}
                for name, (args, result) in TOOLS.items()}

    @app.post("/admin/seed")
    async def reseed(request: Request):
        name = admin(request)
        corpus = seed(store, read_jsonl(DATA / "knowledge.jsonl"), settings)
        auth_header = "Bearer " + next(iter(auth.tokens))
        response = await domain_http.post("/seed", headers=domain.headers(auth_header, name), timeout=4)
        if not response.is_success:
            raise HTTPException(503, "domain_seed_failed")
        return {"corpus": corpus, "domain_seeded": True}

    @app.post("/admin/rebuild-memory")
    async def reindex(request: Request):
        admin(request)
        return {"indexed": rebuild_memory(store)}

    @app.put("/memory/{key}")
    @app.patch("/memory/{key}")
    async def save_memory(key: str, fact: Fact, request: Request):
        actor, name, _ = authenticate(request)
        if not re.fullmatch(ID, key):
            raise HTTPException(422, "invalid_memory_key")
        row = write_memory(store, identity(name, actor), key, fact.value, update=request.method == "PATCH")
        if not row:
            raise HTTPException(404, "memory_unavailable")
        return row

    @app.delete("/memory/{key}")
    async def delete_memory(key: str, request: Request):
        actor, name, _ = authenticate(request)
        if not re.fullmatch(ID, key):
            raise HTTPException(422, "invalid_memory_key")
        row = write_memory(store, identity(name, actor), key, "", delete=True,
                           lag=faults.get(name) == "stale_vector_memory")
        if not row:
            raise HTTPException(404, "memory_unavailable")
        return row

    async def replay(row):
        response = json.loads(row["response"] or "{}")
        yield sse("request", {"id": row["id"], "replayed": True, "config": json.loads(row["config"])["config"]})
        if row["state"] == "completed":
            if response.get("text"):
                yield sse("text", {"text": response["text"]})
            yield sse("done", {"state": "completed", **response})
        else:
            yield sse("error", {"state": row["state"], **response})

    def start(request, body, operation):
        nonlocal active
        actor, name, authorization = authenticate(request)
        where = scope(name, actor, body.session)
        if active >= settings.limits["parallel"]:
            raise HTTPException(429, "agent_overloaded", headers={"Retry-After": "1"})
        payload = body.model_dump(exclude={"session", "idempotency_key"})
        request_version = {**version, "corpus": corpus_version()}
        status, row = store.begin(where, body.idempotency_key, operation, payload, request_version,
                                  settings.limits["deadline_s"])
        if status in {"mismatch", "busy"}:
            raise HTTPException(409, "idempotency_key_reused" if status == "mismatch" else "session_busy")
        if status == "replay":
            return EventStream(replay(row), row["id"])
        active += 1
        trace = Trace(row["id"], request_version, actor, request.state.arrived, secrets)
        started_run = False

        def abort_before_stream():
            nonlocal active
            if started_run:
                return
            active -= 1
            trace.event("persistence", state="cancelled", response_chars=0)
            store.finish(row, "cancelled", {"code": "cancelled"}, trace.complete("cancelled", "cancelled"))

        async def run():
            nonlocal active, started_run
            started_run = True
            output = {"text": "", "sources": []}
            state, error = "cancelled", None
            try:
                yield sse("request", {"id": row["id"], "config": settings.variant})
                remaining = settings.limits["deadline_s"] - (time.perf_counter() - request.state.arrived)
                async with asyncio.timeout(max(0, remaining)):
                    if operation == "confirm":
                        ticket = await agent.confirm(where, authorization, body.proposal_id, trace)
                        output["ticket"] = ticket
                        output["text"] = f'Обращение {ticket["ticket_id"]} создано.'
                        trace.first_text()
                        yield sse("text", {"text": output["text"]})
                    else:
                        async with aclosing(agent.answer(where, actor, authorization, body.text, trace,
                                                         faults.get(name), output)) as fragments:
                            async for fragment in fragments:
                                if fragment.strip():
                                    trace.first_text()
                                output["text"] += fragment
                                if len(output["text"]) > settings.limits["stream_chars"]:
                                    raise Failure("output_limit", "Достигнут лимит длины ответа.")
                                yield sse("text", {"text": fragment})
                    if not output["text"].strip():
                        raise Failure("empty_response", "Ответ не содержит текста.")
                state = "completed"
            except TimeoutError:
                state, error = "failed", Failure("deadline", "Истекло время выполнения запроса.")
            except Failure as exc:
                state, error = "failed", exc
            except (asyncio.CancelledError, GeneratorExit):
                raise
            except Exception as exc:
                trace.event("unexpected_error", type=type(exc).__name__)
                state, error = "failed", Failure("internal_error", "Произошла ошибка обработки.")
            finally:
                active -= 1
                refs = output.pop("memory_refs", [])
                cancelled = {"code": "cancelled", "message": "Соединение прервано."}
                result = output if state == "completed" else (
                    {"code": error.code, "message": error.message} if error else cancelled
                )
                trace.event("persistence", state=state, response_chars=len(output["text"]))
                updated = store.finish(row, state, result, trace.complete(state, result.get("code")), refs,
                                       output.get("proposal"))
            if not updated:
                yield sse("error", {"state": "failed", "code": "lease_expired"})
            elif state == "completed":
                yield sse("done", {"state": state, **result})
            else:
                yield sse("error", {"state": state, **result})

        return EventStream(run(), row["id"], abort_before_stream)

    @app.post("/messages")
    async def messages(body: Message, request: Request):
        return start(request, body, "message")

    @app.post("/confirm")
    async def confirm(body: Confirmation, request: Request):
        return start(request, body, "confirm")

    @app.get("/sessions/{session}")
    async def history(session: str, request: Request):
        actor, name, _ = authenticate(request)
        with store.connect() as db:
            rows = db.all(
                f"""SELECT id,input,response,config FROM request_log WHERE {OWNER} AND session=%s
                AND state='completed' ORDER BY started""", (*identity(name, actor), session),
            )
        return [{"id": row["id"], "input": json.loads(row["input"]), "response": json.loads(row["response"]),
                 "config": json.loads(row["config"])["config"]} for row in rows]

    def request_row(request, request_id):
        actor, name, _ = authenticate(request)
        row = store.get(identity(name, actor), request_id)
        if not row:
            raise HTTPException(404, "request_unavailable")
        return row

    @app.get("/requests/{request_id}")
    async def request_state(request_id: str, request: Request):
        row = request_row(request, request_id)
        return {"id": row["id"], "state": row["state"], "version": json.loads(row["config"])}

    @app.get("/traces/{request_id}")
    async def trace_state(request_id: str, request: Request):
        row = request_row(request, request_id)
        if not row["trace"]:
            return {"id": row["id"], "state": row["state"], "version": json.loads(row["config"]), "events": []}
        return json.loads(row["trace"])

    @app.get("/viewer", response_class=HTMLResponse)
    async def viewer():
        return (ROOT / "nimbus" / "viewer.html").read_text()

    @app.post("/test/fault/{mode}")
    async def fault(mode: str, request: Request):
        name = isolated(request)
        if mode == "lost_write_response_once":
            response = await domain_http.post("/test/lost-write", headers=domain.headers("", name))
            response.raise_for_status()
        elif mode in {"stale_vector_memory", "vector_unavailable"}:
            faults[name] = mode
        else:
            raise HTTPException(404, "unknown_fault")
        return {"ok": True}

    @app.get("/test/state")
    async def state(request: Request):
        name = isolated(request)
        response = await domain_http.get("/test/tickets", headers=domain.headers("", name))
        response.raise_for_status()
        with store.connect() as db:
            memory = [dict(row) for row in db.all("SELECT * FROM memory WHERE workspace=%s", (name,))]
            proposals = [dict(row) for row in db.all("SELECT * FROM proposals WHERE workspace=%s", (name,))]
        return {"tickets": response.json(), "memory": memory, "proposals": proposals}

    @app.delete("/test/workspace")
    async def cleanup(request: Request):
        name = isolated(request)
        response = await domain_http.delete("/test/workspace", headers=domain.headers("", name))
        response.raise_for_status()
        with store.connect(write=True) as db:
            for table in ("memory_vectors", "memory", "proposals", "request_log"):
                db.execute(f"DELETE FROM {table} WHERE workspace=%s", (name,))
        faults.pop(name, None)
        return {"ok": True}

    return app
