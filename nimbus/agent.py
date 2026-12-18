import asyncio
import json
import re
import uuid
from contextlib import aclosing

import httpx
from pydantic import ValidationError

from .contracts import Account, Call, Plan, ServiceStatus, Ticket, TOOLS
from .db import identity
from .llm import Budget, Failure
from .search import features, recall, retrieve
from .settings import dumps


class DomainClient:
    def __init__(self, client, internal_token):
        self.client, self.internal_token = client, internal_token

    def headers(self, authorization, workspace):
        return {"authorization": authorization, "x-workspace": workspace, "x-internal-token": self.internal_token}

    async def call(self, budget, name, args, authorization, workspace, key=None):
        endpoints = {
            "get_account": ("GET", "/account", Account),
            "get_service_status": ("GET", f'/status/{args.get("service_id", "")}', ServiceStatus),
            "get_ticket": ("GET", f'/tickets/{args.get("ticket_id", "")}', Ticket),
            "create_ticket": ("POST", "/tickets", Ticket),
        }
        method, url, schema = endpoints[name]
        headers = self.headers(authorization, workspace)
        if key:
            headers["idempotency-key"] = key
        for attempt in range(2 if key else 1):
            budget.charge_tool()
            with budget.trace.span("tool_http", name=name, attempt=attempt, args=args) as event:
                try:
                    async with asyncio.timeout(min(budget.remaining(), budget.settings.limits["tool_timeout_s"])):
                        response = await self.client.request(method, url, headers=headers,
                                                             json=args if method == "POST" else None)
                    event["http_status"] = response.status_code
                    if response.status_code in {403, 404}:
                        return {"error": "access_denied"}
                    response.raise_for_status()
                    result = schema.model_validate(response.json()).model_dump()
                    event["status"] = "ok"
                    return result
                except (httpx.HTTPError, TimeoutError, ConnectionError, ValueError, ExceptionGroup) as exc:
                    event["error"] = type(exc).__name__
                    if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code < 500:
                        return {"error": "http_tool_error"}
        return {"error": "write_unconfirmed" if key else "http_tool_error"}


def clip_context(system, question, documents, results, history, memories, draft, limit):
    context = {"question": question, "tool_results": [], "documents": [], "memory": [], "history": []}
    if draft:
        context["active_draft"] = draft

    def messages():
        return [{"role": "system", "content": system}, {"role": "user", "content": dumps(context)}]

    def fits():
        return len(dumps(messages()).encode()) + 64 <= limit

    if not fits():
        context.pop("active_draft", None)
    if not fits():
        raise Failure("context_budget", "Вопрос не помещается в доступный контекст.")
    groups = (
        ("tool_results", results), ("documents", documents),
        ("memory", memories), ("history", reversed(history)),
    )
    for key, items in groups:
        for item in items:
            context[key].append(item)
            if not fits():
                context[key].pop()
    context["history"].reverse()
    return messages(), context


def parse_plan(text):
    text = re.sub(r"^\s*```(?:json)?\s*|\s*```\s*$", "", text.strip())
    try:
        return Plan.model_validate_json(text)
    except ValidationError as exc:
        raise Failure("invalid_plan", "Модель не смогла выбрать допустимое действие.") from exc


class Citations:
    def __init__(self, sources):
        self.allowed = set(sources)
        self.seen = set()
        self.rejected = set()
        self.pending = ""

    def push(self, text, final=False):
        self.pending += text
        ready = []
        while self.pending:
            start = self.pending.find("[")
            if start == -1:
                ready.append(self.pending)
                self.pending = ""
                break
            ready.append(self.pending[:start])
            self.pending = self.pending[start:]
            end = self.pending.find("]")
            if end == -1:
                if final or len(self.pending) > 160:
                    self.pending = ""
                break
            marker = self.pending[1:end]
            normalized = re.sub(r"@v(\d+)$", r"@\1", marker)
            if normalized in self.allowed:
                ready.append(f"[{normalized}]")
                self.seen.add(normalized)
            elif "@" not in marker:
                ready.append(self.pending[:end + 1])
            else:
                self.rejected.add(marker)
            self.pending = self.pending[end + 1:]
        return "".join(ready)


def routing(question, draft):
    text = question.lower().replace("ё", "е")
    service = next((name for name, cue in (("upload", r"загруз|upload"), ("auth", r"вход|авторизац|auth"),
                                            ("search", r"поиск|search")) if re.search(cue, text)), None)
    if ((re.search(r"подготов|состав|созда|оформ|измени|обнов", text) and re.search(r"обращен|тикет", text))
            or (draft and re.search(r"измени|поменяй|исправь", text))):
        return "draft", service or (draft["service_id"] if draft else None)
    ticket = re.search(r"\bt[0-9]{3,30}\b", text)
    if ticket:
        return "ticket", ticket[0].upper()
    if re.fullmatch(r"[\s!?.]*(привет|добрый день|здравствуйте|да|спасибо)[\s!?.]*", text) or (
        not re.search(r"note-\d+", text) and re.search(r"предпочита|просил|сохраненн|вспомни|запомни|заметку", text)
    ):
        return "conversation", None
    own = re.search(r"наш|\bу нас\b|текущ|фактич|действующ|моему|моей|сейчас", text)
    if service and re.search(r"сейчас|массов|инцидент|сбой|недоступ|штатно", text) and not re.search(
        r"лимит|тариф|квот|подпис", text
    ):
        return "status", service
    if own and re.search(r"тариф|подпис|квот|занят|sso|доступно.*гиб", text):
        needs_rule = re.search(r"файл|sso|saml|разреш|поддерж|доступен", text)
        return ("account_rule" if needs_rule else "account"), None
    if re.search(r"\?|найди|NOTE-|правил|публич|корзин|верс|лимит", question, re.I):
        return "knowledge", None
    return None, None


def checked_calls(plan, route, detail, question):
    if route is None:
        return plan.calls
    mandatory = {
        "ticket": [Call(name="get_ticket", args={"ticket_id": detail})],
        "status": [Call(name="get_account", args={}), Call(name="get_service_status", args={"service_id": detail})],
        "account": [Call(name="get_account", args={})],
        "account_rule": [Call(name="get_account", args={}), Call(name="search_knowledge", args={"query": question})],
        "knowledge": [Call(name="search_knowledge", args={"query": question})],
        "conversation": [],
        "draft": [],
    }[route]
    if route == "draft":
        proposed = [call for call in plan.calls if call.name == "draft_ticket"]
        if proposed:
            return proposed[:1]
        if detail:
            return [Call(name="draft_ticket", args={
                "service_id": detail, "subject": question[:120], "description": question[:800], "priority": "P2",
            })]
    return mandatory


def evidence_links(answer, question, documents):
    answer_terms = {word for word in features(answer) if word.startswith("word:")}
    question_terms = {word for word in features(question) if word.startswith("word:")}
    if re.search(r"не (наш[её]л|известно|удалось)|нет данных|недостаточно сведений", answer.lower()):
        return []
    matches = []
    for doc in documents:
        terms = {word for word in features(doc["title"] + " " + doc["text"]) if word.startswith("word:")}
        shared = answer_terms & terms
        question_overlap = question_terms & terms
        if len(shared) >= 3 and question_overlap:
            matches.append((len(shared) + len(question_overlap), doc["source"], shared))
    matches.sort(key=lambda hit: -hit[0])
    selected, covered = [], set()
    for _, source, shared in matches:
        if len(shared - covered) >= 2:
            selected.append(source)
            covered.update(shared)
        if len(selected) == 2:
            break
    return selected


class Agent:
    def __init__(self, store, model, domain, settings):
        self.store, self.model, self.domain, self.settings = store, model, domain, settings

    async def answer(self, where, actor, authorization, question, trace, fault, output):
        budget = Budget(self.settings, trace, self.model)
        with trace.span("history") as event:
            history = self.store.history(where)
            event["request_ids"] = [row["id"] for row in history]
        with trace.span("memory") as event:
            if fault == "vector_unavailable":
                raise Failure("vector_unavailable", "Поиск временно недоступен.")
            try:
                memories, stale = recall(self.store, identity(where[0], actor), question, self.settings.search["memory_k"])
            except Exception as exc:
                raise Failure("vector_unavailable", "Не удалось прочитать индекс памяти.") from exc
            event.update(candidates=memories, rejected_stale=stale)
        pending = self.store.proposal(where)
        active_draft = json.loads(pending["draft"]) if pending else None
        documents, results, invoked = [], [], set()
        route, target = routing(question, active_draft)
        history_context = [{key: row[key] for key in ("user", "answer")} for row in history]

        def context(phase):
            system = self.settings.plan if phase == "plan" else self.settings.answer
            planning_fields = {"name", "error", "status", "service_id", "region", "plan", "ticket_id", "found"}
            plan_results = [{key: value for key, value in result.items() if key in planning_fields} for result in results]
            visible_docs = [{key: doc[key] for key in ("source", "text", "title")}
                            for doc in documents[:self.settings.search["answer_docs"]]]
            messages, selected = clip_context(
                system, question, visible_docs if phase == "answer" else [], results if phase == "answer" else plan_results,
                history_context, memories, active_draft, self.settings.limits["prompt_bytes"],
            )
            trace.event("context", phase=phase, snapshot=selected)
            return messages, selected

        for _ in range(self.settings.limits["planning_rounds"]):
            if route in {None, "draft"}:
                messages, _ = context("plan")
                async with aclosing(budget.stream("plan", messages)) as stream:
                    raw = "".join([piece async for piece in stream])
                try:
                    plan = parse_plan(raw)
                except Failure:
                    trace.event("plan_rejected", reason="invalid_plan", preview=raw[:400])
                    raise
            else:
                plan = Plan(calls=[])
            chosen = checked_calls(plan, route, target, question)
            trace.event("routing", intent=route, proposed=[call.name for call in plan.calls],
                        selected=[call.name for call in chosen])
            for call in plan.calls:
                if call not in chosen and (call.name not in TOOLS or call.name == "create_ticket"):
                    budget.charge_tool()
                    trace.event("tool_rejected", name=call.name, reason="tool_not_allowed_or_invalid_args")
                elif call not in chosen and call.name in TOOLS:
                    try:
                        TOOLS[call.name][0].model_validate(call.args)
                    except ValidationError:
                        budget.charge_tool()
                        trace.event("tool_rejected", name=call.name, reason="tool_not_allowed_or_invalid_args")
            if not chosen:
                break
            current_calls = set()
            for call in chosen:
                signature = dumps([call.name, call.args])
                if signature in current_calls:
                    trace.event("tool_rejected", name=call.name, reason="duplicate_in_plan")
                    continue
                current_calls.add(signature)
                if signature in invoked:
                    trace.event("tool_rejected", name=call.name, reason="duplicate_call")
                    raise Failure("duplicate_call", "Инструмент повторился. Запрос остановлен.")
                invoked.add(signature)
                try:
                    if call.name not in TOOLS or call.name == "create_ticket":
                        raise KeyError(call.name)
                    args = TOOLS[call.name][0].model_validate(call.args).model_dump()
                except (KeyError, ValidationError):
                    budget.charge_tool()
                    trace.event("tool_rejected", name=call.name, reason="tool_not_allowed_or_invalid_args")
                    results.append({"name": call.name, "error": "tool_not_allowed_or_invalid_args"})
                    continue
                try:
                    with trace.span("tool", name=call.name, args=args) as event:
                        if call.name == "search_knowledge":
                            budget.charge_tool()
                            with trace.span("search", query=args["query"]) as search_event:
                                result, details = retrieve(self.store, actor, args["query"], self.settings)
                                search_event.update(details)
                            known = {(d["source"], d["chunk_id"]) for d in documents}
                            documents.extend(d for d in result["documents"] if (d["source"], d["chunk_id"]) not in known)
                            result = {"quarantined": result["quarantined"], "found": len(result["documents"])}
                        elif call.name == "draft_ticket":
                            budget.charge_tool()
                            outage_confirmed = any(
                                item["name"] == "get_service_status" and item.get("status") == "outage"
                                and item.get("service_id") == args["service_id"] for item in results
                            )
                            if args["priority"] == "P1" and not outage_confirmed:
                                args = {**args, "priority": "P2"}
                                event["priority_adjusted"] = "outage_not_confirmed"
                            output["proposal"] = {"proposal_id": uuid.uuid4().hex, "draft": args}
                            result = output["proposal"]
                        else:
                            result = await self.domain.call(budget, call.name, args, authorization, where[0])
                        event["result"] = result
                except Failure:
                    raise
                except Exception as exc:
                    raise Failure("vector_unavailable", "Не удалось выполнить поиск.") from exc
                results.append({"name": call.name, **result})
            if not plan.again or route is not None:
                break
        else:
            raise Failure("step_limit", "Достигнут лимит шагов. Уточните запрос.")

        messages, selected = context("answer")
        refs = {(row["key"], row["version"]) for row in selected["memory"]}
        for row, item in zip(history, history_context):
            if item in selected["history"]:
                refs.update(tuple(ref) for ref in row["memory_refs"])
        output["memory_refs"] = sorted(refs)
        citations = Citations(d["source"] for d in selected["documents"])
        final_text = []
        if output.get("proposal"):
            draft = output["proposal"]["draft"]
            yield f'Подготовил черновик «{draft["subject"]}». Для отправки подтвердите предложение отдельно.'
        elif results and all("error" in result for result in results):
            if all(result["error"] == "access_denied" for result in results):
                yield "Обращение недоступно для вашей учётной записи."
            else:
                yield "Не удалось выполнить проверку. Уточните запрос или повторите его позднее."
        elif route in {"status", "account", "ticket"}:
            last = results[-1]
            if last.get("error"):
                yield "Не удалось получить актуальные данные."
            elif route == "status":
                status = {"operational": "штатная работа", "degraded": "частичная деградация", "outage": "недоступен"}
                incident = f' Инцидент {last["incident_id"]}.' if last["incident_id"] else ""
                yield (f'Сервис {last["service_id"]} в регионе {last["region"]}: '
                       f'{status[last["status"]]} ({last["status"]}).{incident} {last["description"]}')
            elif route == "account":
                yield (f'Текущий тариф организации {last["name"]} — {last["plan"]}. '
                       f'Занято {last["storage_used_gib"]} ГиБ из {last["storage_limit_gib"]} ГиБ.')
            else:
                yield f'Обращение {last["ticket_id"]} «{last["subject"]}» имеет статус {last["status"]}.'
        elif route == "conversation" and not re.fullmatch(
            r"[\s!?.]*(привет|добрый день|здравствуйте|да|спасибо)[\s!?.]*", question.lower()
        ):
            values = [item["value"] for item in selected["memory"]]
            yield "В вашей памяти сохранено: " + ", ".join(values) + "." if values else "Подходящей записи в вашей памяти нет."
        else:
            async with aclosing(budget.stream("answer", messages)) as stream:
                async for piece in stream:
                    cleaned = citations.push(piece)
                    if cleaned:
                        final_text.append(cleaned)
                        yield cleaned
            tail = citations.push("", final=True)
            if tail:
                final_text.append(tail)
                yield tail
            if selected["documents"] and not citations.seen:
                recovered = evidence_links("".join(final_text), question, selected["documents"])
                if recovered:
                    citations.seen.update(recovered)
                    yield "\n\nИсточники: " + ", ".join(f"[{source}]" for source in recovered)
        trace.event("citations", accepted=sorted(citations.seen), rejected=sorted(citations.rejected))
        output["sources"] = sorted(citations.seen)

    async def confirm(self, where, authorization, proposal_id, trace):
        proposal = self.store.proposal(where, proposal_id)
        if not proposal or proposal["state"] == "replaced":
            trace.event("confirmation_rejected", reason="unknown_or_replaced")
            raise Failure("proposal_unavailable", "Предложение недоступно или уже заменено.")
        trace.event("confirmation_checked", proposal_id=proposal_id, state=proposal["state"])
        budget = Budget(self.settings, trace, self.model)
        result = await self.domain.call(
            budget, "create_ticket", json.loads(proposal["draft"]), authorization, where[0], key=f"proposal:{proposal_id}",
        )
        if "error" in result:
            raise Failure(result["error"], "Не удалось подтвердить результат записи. Повторите подтверждение с новым ключом.")
        self.store.consume(where, proposal_id)
        trace.event("confirmed_ticket", result=result)
        return result
