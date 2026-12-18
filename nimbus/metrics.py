import time
from contextlib import contextmanager

from .settings import safe_snapshot


def elapsed(started):
    return round((time.perf_counter() - started) * 1000, 3)


class Trace:
    def __init__(self, request_id, version, actor, started, secrets):
        self.started = started
        self.secrets = secrets
        self.data = {
            "id": request_id, "version": version, "tenant": actor.tenant, "role": actor.role,
            "ttft_ms": None, "events": [],
        }

    def event(self, stage, **fields):
        self.data["events"].append(safe_snapshot({"stage": stage, "at_ms": elapsed(self.started), **fields},
                                                 self.secrets))

    @contextmanager
    def span(self, stage, **fields):
        started = time.perf_counter()
        event = {}
        try:
            yield event
        except BaseException as exc:
            event.setdefault("error", type(exc).__name__)
            raise
        finally:
            self.event(stage, duration_ms=elapsed(started), **fields, **event)

    def first_text(self):
        if self.data["ttft_ms"] is None:
            self.data["ttft_ms"] = elapsed(self.started)
            self.event("first_text")

    def complete(self, state, code=None):
        calls = [e for e in self.data["events"] if e["stage"] == "llm"]
        usages = [e["usage"] for e in calls if e.get("usage")]
        costs = [e.get("cost_usd") for e in calls]
        self.data.update(
            state=state, error=code, total_ms=elapsed(self.started), llm_calls=len(calls),
            input_tokens=sum(u["input_tokens"] for u in usages) if usages else None,
            output_tokens=sum(u["output_tokens"] for u in usages) if usages else None,
            usage_complete=len(usages) == len(calls),
            cost_usd=(round(sum(costs), 10) if all(c is not None for c in costs) else None),
            retries=sum(e.get("attempt", 0) > 0 for e in calls),
            tool_retries=sum(e["stage"] == "tool_http" and e.get("attempt", 0) > 0 for e in self.data["events"]),
        )
        return self.data
