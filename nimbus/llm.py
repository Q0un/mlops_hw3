import asyncio
import json
import time
from contextlib import aclosing
from dataclasses import dataclass

import httpx

from .metrics import elapsed
from .settings import dumps


class Failure(Exception):
    def __init__(self, code, message, retryable=False, retry_after=0):
        super().__init__(code)
        self.code, self.message = code, message
        self.retryable, self.retry_after = retryable, retry_after


@dataclass
class Fragment:
    text: str = ""
    usage: dict | None = None


class OpenAIModel:
    def __init__(self, settings, client=None):
        self.settings = settings
        self.client = client or httpx.AsyncClient(base_url=settings.url + "/", trust_env=False, timeout=None)

    def headers(self):
        return {"Authorization": f"Bearer {self.settings.api_key}"} if self.settings.api_key else {}

    async def health(self):
        response = await self.client.get("models", headers=self.headers(), timeout=3)
        response.raise_for_status()
        ids = [row["id"] for row in response.json()["data"]]
        return {"model": self.settings.model["id"], "listed": self.settings.model["id"] in ids}

    async def stream(self, messages, params, phase):
        payload = {
            "model": self.settings.model["id"], "messages": messages, "stream": True,
            "stream_options": {"include_usage": True}, **params,
        }
        if phase == "plan" and self.settings.model["json_mode"]:
            payload["response_format"] = {"type": "json_object"}
        try:
            async with self.client.stream("POST", "chat/completions", json=payload, headers=self.headers()) as response:
                if response.status_code >= 400:
                    try:
                        delay = max(0, float(response.headers.get("retry-after", "0")))
                    except ValueError:
                        delay = 0
                    code = response.status_code
                    raise Failure(f"llm_{code}", "Модель временно недоступна.", code == 429 or code >= 500, delay)
                finished = False
                finish_reason = None
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        finished = True
                        break
                    event = json.loads(data)
                    if event.get("error"):
                        raise Failure("llm_stream_error", "Провайдер прервал генерацию.")
                    for choice in event.get("choices", []):
                        if choice.get("finish_reason"):
                            finish_reason = choice["finish_reason"]
                            finished = True
                        content = choice.get("delta", {}).get("content")
                        if content:
                            yield Fragment(text=content)
                    usage = event.get("usage")
                    if usage and "prompt_tokens" in usage and "completion_tokens" in usage:
                        yield Fragment(usage={
                            "input_tokens": usage["prompt_tokens"], "output_tokens": usage["completion_tokens"],
                            "source": "provider",
                        })
                if finish_reason == "length":
                    raise Failure("output_limit", "Достигнут лимит длины ответа.")
                if finish_reason == "content_filter":
                    raise Failure("llm_content_filtered", "Модель остановила генерацию.")
                if not finished:
                    raise Failure("llm_incomplete", "Поток модели оборвался.", True)
        except httpx.TimeoutException as exc:
            raise Failure("llm_timeout", "Истекло время ожидания модели.", True) from exc
        except (httpx.TransportError, ValueError, TypeError) as exc:
            raise Failure("llm_transport", "Связь с моделью прервана.", True) from exc


class Budget:
    def __init__(self, settings, trace, model):
        self.settings = settings
        self.trace = trace
        self.model = model
        self.deadline = time.monotonic() + settings.limits["deadline_s"]
        self.attempts = self.prompt_bytes = self.output_tokens = self.tool_calls = 0

    def remaining(self):
        return self.deadline - time.monotonic()

    def charge_tool(self):
        self.tool_calls += 1
        if self.tool_calls > self.settings.limits["tool_calls"]:
            raise Failure("tool_limit", "Достигнут лимит вызовов инструментов.")

    async def stream(self, phase, messages):
        limits, config = self.settings.limits, self.settings.model
        prompt_size = len(dumps(messages).encode()) + 64
        maximum = config[f"{phase}_tokens"]
        params = {"temperature": config["temperature"], "seed": config["seed"], "max_tokens": maximum}
        for attempt in range(config["retries"] + 1):
            if (self.attempts >= limits["llm_attempts"] or prompt_size > limits["prompt_bytes"]
                    or prompt_size + maximum > config["context_window"]
                    or self.prompt_bytes + prompt_size > limits["total_prompt_bytes"]
                    or self.output_tokens + maximum > limits["total_output_tokens"]):
                raise Failure("llm_budget", "Достигнут лимит генерации.")
            if self.remaining() <= 0:
                raise Failure("deadline", "Истекло время запроса.")
            self.attempts += 1
            self.prompt_bytes += prompt_size
            self.output_tokens += maximum
            started = time.perf_counter()
            first, usage, failure = None, None, None
            state = "completed"
            try:
                async with aclosing(self.model.stream(messages, params, phase)) as stream:
                    while True:
                        remaining = min(self.remaining(), config["timeout_s"] - (time.perf_counter() - started))
                        if remaining <= 0:
                            raise TimeoutError
                        try:
                            async with asyncio.timeout(remaining):
                                fragment = await anext(stream)
                        except StopAsyncIteration:
                            break
                        if fragment.usage:
                            usage = fragment.usage
                        if fragment.text:
                            if first is None and fragment.text.strip():
                                first = elapsed(started)
                            yield fragment.text
                if first is None:
                    raise Failure("llm_empty", "Модель не вернула текст.", True)
            except TimeoutError:
                failure = Failure("llm_timeout", "Истекло время ожидания модели.", True)
                state = failure.code
            except Failure as err:
                failure = err
                state = err.code
            except (asyncio.CancelledError, GeneratorExit):
                state = "cancelled"
                raise
            finally:
                actual = usage or {}
                prices = [config["input_usd_per_million"], config["output_usd_per_million"]]
                if usage and all(x is not None for x in prices):
                    cost = (actual["input_tokens"] * prices[0] + actual["output_tokens"] * prices[1]) / 1e6
                    reason = None
                else:
                    cost, reason = None, ("no_payment_per_token" if usage and prices == [None, None] else "missing_usage_or_tariff")
                self.trace.event(
                    "llm", phase=phase, model=config["id"], prompt_sha=self.settings.version["prompt_sha"],
                    params=params, prompt_bound=prompt_size, first_text_ms=first, duration_ms=elapsed(started),
                    attempt=attempt, state=state, usage=usage, cost_usd=cost, cost_reason=reason,
                    retry_after_s=failure.retry_after if failure else None,
                )
            if not failure:
                return
            if first is not None or not failure.retryable or attempt == config["retries"]:
                raise failure
            delay = max(failure.retry_after, 0.12 * (2**attempt))
            if delay >= self.remaining():
                raise failure
            await asyncio.sleep(delay)
