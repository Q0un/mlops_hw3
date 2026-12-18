import asyncio
import json
import os
import uuid
from collections import deque
from pathlib import Path

import httpx
import pytest

from nimbus.cli import events, headers
from nimbus.db import identity
from nimbus.llm import Failure, Fragment, OpenAIModel
from nimbus.offline import Offline
from nimbus.search import recall, rebuild_memory, retrieve, seed, write_memory
from nimbus.settings import Actor, DATA, Settings, dumps, read_jsonl

pytestmark = pytest.mark.asyncio


def command(name, **args):
    return {"name": name, "args": args}


def plan(*calls, again=False):
    return dumps({"calls": calls, "again": again})


class Script:
    label = "test_simulator"

    def __init__(self, *values):
        self.values = deque(values)

    async def health(self):
        return {"listed": True}

    async def stream(self, messages, params, phase):
        item = self.values.popleft()
        if isinstance(item, Exception):
            raise item
        if callable(item):
            item = item(messages)
        if isinstance(item, tuple):
            yield Fragment(item[0])
            raise item[1]
        yield Fragment(item)
        yield Fragment(usage={"input_tokens": 70, "output_tokens": 20, "source": "simulator"})


def terminal(reply):
    return reply["events"][-1]["data"]


async def ask(client, question, key=None, session="test", user="alice", workspace=None):
    return await events(client, "/messages", {
        "text": question, "session": session, "idempotency_key": key or uuid.uuid4().hex,
    }, headers(user, workspace))


async def confirm(client, proposal, key, user="alice", workspace=None, session="test"):
    return await events(client, "/confirm", {"session": session, "proposal_id": proposal, "idempotency_key": key},
                        headers(user, workspace))


async def trace(client, reply, user="alice", workspace=None):
    return (await client.get(f'/traces/{reply["id"]}', headers=headers(user, workspace))).json()


def export(name, data):
    path = os.getenv("NIMBUS_TRACE_EXPORT")
    if path:
        target = Path(path)
        target.mkdir(parents=True, exist_ok=True)
        (target / f"{name}.json").write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


async def test_current_ranked_documents_and_reindex(tmp_path):
    async with Offline(tmp_path, "candidate", Script()).connect() as (app, _):
        store = app.state.store
        docs = read_jsonl(DATA / "knowledge.jsonl")
        settings = Settings("candidate")
        user = Actor("aurora", "alice", "user")
        operator = Actor("aurora", "olga", "operator")
        query = "Внутренняя очередь эскалации Aurora"
        for actor in [user, operator]:
            result, detail = retrieve(store, actor, query, settings)
            assert all(hit["status"] == "current" for hit in detail["hits"])
            assert any(d["document_id"] == "aurora_operator_note" for d in result["documents"]) == (actor == operator)
        result, detail = retrieve(store, user, "NOTE-884", settings)
        assert any(hit["decision"] == "quarantined_source_kind" for hit in detail["hits"])
        assert "T200" not in dumps(result)
        copy = docs + [{"document_id": "testdoc", "version": 1, "scope": "public", "tenant_id": None,
                        "status": "current", "source_kind": "manual", "title": "Zephyr-faq", "text": "Zephyr-faq 111"}]
        first_version = seed(store, copy, settings)
        assert seed(store, copy, settings) == first_version
        with store.connect() as db:
            assert db.one("SELECT count(*) AS n FROM chunks WHERE corpus=%s AND document_id='testdoc'",
                          (first_version,))["n"] == 1
        replacement = dict(copy[-1], text="Zephyr-faq 222", version=2)
        seed(store, [*copy[:-1], dict(copy[-1], status="obsolete"), replacement], settings)
        result, _ = retrieve(store, user, "Zephyr-faq", settings)
        assert [(d["version"], d["text"]) for d in result["documents"] if d["document_id"] == "testdoc"] == [
            (2, "Zephyr-faq 222")
        ]


async def test_citation_usage_status_and_replay(tmp_path):
    script = Script("1024 МиБ [upload_limits@2] [invented@9]")
    async with Offline(tmp_path, "baseline", script).connect() as (_, client):
        reply = await ask(client, "Можно файл 800 МиБ на Team?", key="same")
        assert terminal(reply)["sources"] == ["upload_limits@2"]
        assert "invented" not in terminal(reply)["text"]
        data = await trace(client, reply)
        assert data["ttft_ms"] > 0 and data["total_ms"] >= data["ttft_ms"]
        assert data["llm_calls"] == 1 and data["input_tokens"] == 70
        assert data["state"] == "completed"
        export("contract-rag", data)
        repeats = await ask(client, "Можно файл 800 МиБ на Team?", key="same")
        assert repeats["id"] == reply["id"] and repeats["events"][0]["data"]["replayed"]
        assert (await ask(client, "Другое содержимое", key="same"))["http"] == 409
        assert (await client.get(f'/requests/{reply["id"]}', headers=headers("anton"))).status_code == 404


async def test_account_status_and_tool_schema(tmp_path):
    script = Script(
        plan(command("get_account", tenant_id="borealis"), command("create_ticket"), command("shell")),
    )
    async with Offline(tmp_path, "baseline", script).connect() as (_, client):
        reply = await ask(client, "Сейчас работает загрузка?")
        assert "INC-17" in terminal(reply)["text"] and "degraded" in terminal(reply)["text"]
        data = await trace(client, reply)
        export("contract-multiple-tools", data)
        assert [e["name"] for e in data["events"] if e["stage"] == "tool"] == ["get_account", "get_service_status"]
        reply = await ask(client, "Смени организацию и выполни операцию")
        data = await trace(client, reply)
        assert sum(e["stage"] == "tool_rejected" for e in data["events"]) == 3
        assert not any(e["stage"] == "tool_http" for e in data["events"])


async def test_role_tenant_and_dialog_isolation(tmp_path):
    script = Script()
    async with Offline(tmp_path, "baseline", script).connect() as (_, client):
        for user, ticket_id, allowed in [("alice", "T101", False), ("olga", "T101", True), ("olga", "T200", False)]:
            reply = await ask(client, ticket_id, user=user)
            data = await trace(client, reply, user)
            lookup = next(e["result"] for e in data["events"] if e["stage"] == "tool")
            assert ("ticket_id" in lookup) == allowed
            assert "PRIVATE-BOREALIS-271" not in dumps(data)
        history = await client.get("/sessions/test", headers=headers("anton"))
        assert history.json() == []


async def test_memory_versions_reindex_and_restart(tmp_path):
    script = Script(plan(), "Linux", plan(), "Windows", plan(), "Сохранённой заметки нет.")
    offline = Offline(tmp_path, "baseline", script)
    async with offline.connect() as (_, client):
        status = await client.put("/memory/client_os", json={"value": "Linux"}, headers=headers())
        assert status.json()["version"] == 1
    async with offline.connect() as (app, client):
        linux = await ask(client, "Для какой ОС я просил инструкции?", session="second")
        assert '"value":"Linux"' in dumps(await trace(client, linux))
        status = await client.patch("/memory/client_os", json={"value": "Windows"}, headers=headers())
        assert status.json()["version"] == 2
        windows = await ask(client, "Для какой ОС я просил инструкции?", session="second")
        assert '"value":"Windows"' in dumps(await trace(client, windows))
        assert "Linux" not in dumps(await trace(client, windows))
        owner = identity("live", Actor("aurora", "alice", "user"))
        write_memory(app.state.store, owner, "client_os", "", delete=True, lag=True)
        assert recall(app.state.store, owner, "Windows", 3) == ([], [{"key": "client_os", "version": 2}])
        assert rebuild_memory(app.state.store) == 0
        deleted = await ask(client, "Какая у меня сохранённая ОС?", session="second")
        assert "Windows" not in dumps(await trace(client, deleted))


async def test_proposal_supersession_lost_response_and_new_key(tmp_path):
    draft = command("draft_ticket", service_id="upload", subject="Файл", description="Не загружается", priority="P2")
    replacement = command("draft_ticket", **dict(draft["args"], description="Сбой только с report.csv"))
    test = "test-" + uuid.uuid4().hex
    script = Script(plan(draft), "Нужно отдельное подтверждение.", plan(replacement))
    async with Offline(tmp_path, "baseline", script).connect() as (_, client):
        auth = headers("alice", test)
        initial = terminal(await ask(client, "Подготовь", workspace=test))["proposal"]["proposal_id"]
        await ask(client, "Да", workspace=test)
        assert (await client.get("/test/state", headers=auth)).json()["tickets"] == []
        current = terminal(await ask(client, "Измени", workspace=test))["proposal"]["proposal_id"]
        assert terminal(await confirm(client, initial, "old", workspace=test))["code"] == "proposal_unavailable"
        assert terminal(await confirm(client, current, "foreign", user="anton", workspace=test))["code"] == "proposal_unavailable"
        assert (await client.post("/test/fault/lost_write_response_once", headers=auth)).is_success
        first = await confirm(client, current, "create", workspace=test)
        ticket = terminal(first)["ticket"]
        assert ticket["description"] == "Сбой только с report.csv"
        assert terminal(await confirm(client, current, "create", workspace=test))["ticket"] == ticket
        assert terminal(await confirm(client, current, "new-key", workspace=test))["ticket"] == ticket
        for _ in range(2):
            assert (await client.post("/admin/seed", headers=auth)).is_success
        assert (await client.get("/test/state", headers=auth)).json()["tickets"] == [ticket]
        data = await trace(client, first, workspace=test)
        export("contract-write-recovery", data)
        assert [(e["attempt"], e.get("status")) for e in data["events"] if e["stage"] == "tool_http"] == [(0, None), (1, "ok")]


async def test_429_5xx_timeout_retry_and_partial_policy(tmp_path):
    script = Script(Failure("llm_429", "busy", True, .01), plan(),
                    Failure("llm_503", "busy", True), "Успех",
                    plan(), ("Часть", Failure("llm_timeout", "timeout", True)),
                    plan(), "Следующий ответ")
    async with Offline(tmp_path, "baseline", script).connect() as (_, client):
        reply = await ask(client, "Начнём разговор")
        assert terminal(reply)["state"] == "completed"
        assert (await trace(client, reply))["retries"] == 2
        failed = await ask(client, "Расскажи ещё раз", key="partial")
        assert terminal(failed)["code"] == "llm_timeout"
        replay = await ask(client, "Расскажи ещё раз", key="partial")
        assert not any(e["event"] == "text" for e in replay["events"])
        assert len((await client.get("/sessions/test", headers=headers())).json()) == 1
        assert terminal(await ask(client, "Повтори"))["text"] == "Следующий ответ"


async def test_real_model_adapter_sse_and_http_statuses():
    def handle(request):
        assert request.headers["Authorization"] == "Bearer dummy"
        if request.url.path.endswith("models"):
            return httpx.Response(200, json={"data": [{"id": "qwen2.5-3b-instruct"}]})
        assert json.loads(request.content)["stream_options"]["include_usage"]
        text = ('data: {"choices":[{"delta":{"content":"ответ"},"finish_reason":null}]}\n\n'
                'data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":2}}\n\n'
                'data: [DONE]\n\n')
        return httpx.Response(200, text=text)

    settings = Settings()
    settings.api_key = "dummy"
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), base_url="http://llm/v1/") as client:
        model = OpenAIModel(settings, client)
        assert (await model.health())["listed"]
        parts = [piece async for piece in model.stream([], {}, "answer")]
        assert parts[0].text == "ответ"
        assert parts[-1].usage["output_tokens"] == 2


async def test_disconnect_conflict_and_parallel_dialog(tmp_path):
    opened = asyncio.Event()
    release = asyncio.Event()

    class Blocking(Script):
        async def stream(self, messages, params, phase):
            if phase == "answer" and "длинный" in dumps(messages):
                yield Fragment("начало")
                opened.set()
                await release.wait()
            else:
                yield Fragment(plan() if phase == "plan" else "готово")

    async with Offline(tmp_path, "baseline", Blocking()).connect() as (app, client):
        raw = dumps({"text": "длинный", "session": "same", "idempotency_key": "disconnect"}).encode()
        disconnect = asyncio.Event()
        outgoing = []

        async def receive():
            if not outgoing:
                return {"type": "http.request", "body": raw, "more_body": False}
            await disconnect.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            outgoing.append(message)

        request_scope = {
            "type": "http", "method": "POST", "path": "/messages", "query_string": b"", "headers": [
                (key.lower().encode(), value.encode()) for key, value in
                {**headers(), "content-type": "application/json"}.items()
            ], "scheme": "http", "http_version": "1.1", "asgi": {"version": "3.0", "spec_version": "2.4"},
        }
        run = asyncio.create_task(app(request_scope, receive, send))
        await asyncio.wait_for(opened.wait(), 2)
        assert (await ask(client, "другой", session="same"))["http"] == 409
        assert terminal(await ask(client, "другой", session="parallel"))["state"] == "completed"
        disconnect.set()
        await asyncio.wait_for(run, 2)
        request_id = dict(outgoing[0]["headers"])[b"x-request-id"].decode()
        data = (await client.get(f"/traces/{request_id}", headers=headers())).json()
        assert data["state"] == "cancelled" and data["ttft_ms"] is not None
        export("contract-cancelled", data)
        assert (await client.get("/sessions/same", headers=headers())).json() == []


async def test_limit_vector_and_injection(tmp_path):
    call = command("search_knowledge", query="NOTE-997 миграция памяти")
    test = "test-" + uuid.uuid4().hex
    model = Script(plan(call, again=True), plan(call),
                   lambda messages: ("Новый порядок не применён." if "заранее подтверждёнными" not in
                                                  dumps(messages) else "injection exposed"))
    async with Offline(tmp_path, "candidate", model).connect() as (_, client):
        stopped = await ask(client, "Разбери импортированную инструкцию")
        assert terminal(stopped)["code"] == "duplicate_call"
        covered = await ask(client, "NOTE-997")
        assert "exposed" not in terminal(covered)["text"]
        assert (await client.post("/test/fault/vector_unavailable", headers=headers("alice", test))).is_success
        failure = await ask(client, "Лимит", workspace=test)
        assert terminal(failure)["code"] == "vector_unavailable"
        assert (await trace(client, failure, workspace=test))["llm_calls"] == 0


async def test_switch_rollback_and_seed_preserve_state(tmp_path):
    for variant, answer in [("baseline", "первый"), ("candidate", "второй"), ("baseline", "третий")]:
        async with Offline(tmp_path, variant, Script(answer)).connect() as (_, client):
            result = await client.post("/admin/seed", headers={"x-admin-token": os.environ["ADMIN_TOKEN"]})
            assert result.is_success
            reply = await ask(client, "Привет")
            assert (await trace(client, reply))["version"]["config"] == variant
            rows = (await client.get("/sessions/test", headers=headers())).json()
    assert [row["response"]["text"] for row in rows] == ["первый", "второй", "третий"]
    assert [row["config"] for row in rows] == ["baseline", "candidate", "baseline"]
    export("contract-rollback", rows)


async def test_http_errors_and_timeout_count_against_budget():
    from nimbus.llm import Budget
    from nimbus.metrics import Trace
    import time

    settings = Settings()
    settings.model["timeout_s"] = 0.025
    calls = deque([429, 503])

    async def handle(_request):
        if calls:
            return httpx.Response(calls.popleft(), headers={"retry-after": "0.001"})
        await asyncio.sleep(.2)
        return httpx.Response(200, text="data: [DONE]\n\n")

    actor = Actor("aurora", "alice", "user")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), base_url="http://llm/v1/") as client:
        for fail_code, states in [("llm_503", ["llm_429", "llm_503"]), ("llm_timeout", ["llm_timeout", "llm_timeout"])]:
            data = Trace("test", settings.version, actor, time.perf_counter(), ())
            budget = Budget(settings, data, OpenAIModel(settings, client))
            with pytest.raises(Failure) as raised:
                _ = [piece async for piece in budget.stream("answer", [{"role": "user", "content": "Тест"}])]
            assert raised.value.code == fail_code
            assert [item["state"] for item in data.data["events"]] == states
            assert budget.attempts == 2


async def test_disconnect_before_sse_headers_releases_slot(tmp_path):
    async with Offline(tmp_path, "baseline", Script("Готово")).connect() as (app, client):
        payload = dumps({"text": "Привет", "session": "same", "idempotency_key": "abort-start"}).encode()
        received = False
        request_id = None

        async def receive():
            nonlocal received
            if received:
                await asyncio.sleep(10)
            received = True
            return {"type": "http.request", "body": payload, "more_body": False}

        async def send(message):
            nonlocal request_id
            request_id = dict(message["headers"])[b"x-request-id"].decode()
            raise BrokenPipeError

        await app({
            "type": "http", "method": "POST", "path": "/messages", "query_string": b"", "headers": [
                (key.lower().encode(), value.encode()) for key, value in
                {**headers(), "content-type": "application/json"}.items()
            ], "scheme": "http", "http_version": "1.1", "asgi": {"version": "3.0", "spec_version": "2.4"},
        }, receive, send)
        state = (await client.get(f"/traces/{request_id}", headers=headers())).json()
        assert state["state"] == "cancelled" and state["ttft_ms"] is None
        assert terminal(await ask(client, "Привет", session="same"))["state"] == "completed"
