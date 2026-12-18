import asyncio
import codecs
import hashlib
import os
import re
from pathlib import Path

from .contracts import TOOLS
from .llm import Failure, Fragment
from .settings import Settings, dumps, sha


class LocalModel:
    label = "llama.cpp-b8648-completion"

    def __init__(self):
        self.binary = Path(os.environ["LLAMA_COMPLETION"]).resolve()
        self.weights = Path(os.environ["LLAMA_WEIGHTS"]).resolve()
        self.parallel = int(os.getenv("LLAMA_SLOTS", "2"))
        self.slots = asyncio.Semaphore(self.parallel)
        self.layers = os.getenv("LLAMA_GPU_LAYERS", "99")
        self.threads = os.getenv("LLAMA_THREADS", "4")
        with self.weights.open("rb") as file:
            self.digest = hashlib.file_digest(file, "sha256").hexdigest()

        self.cache_dir = Path(os.getenv("LLAMA_PREFIX_CACHE", ".runtime/llama-prefix"))
        self.cache_dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def system_prefix(content):
        return f"<|im_start|>system\n{content}<|im_end|>\n"

    def cache_path(self, content):
        key = sha(dumps([self.digest, str(self.binary), self.layers, content]))
        return self.cache_dir / (key + ".bin")

    async def health(self):
        started = asyncio.get_running_loop().time()
        settings = Settings()
        for content in (settings.plan, settings.answer):
            path = self.cache_path(content)
            if path.exists():
                continue
            temporary = path.with_suffix(f".{os.getpid()}.tmp")
            args = self.arguments(self.system_prefix(content), {"max_tokens": 1, "temperature": 0.0, "seed": 42})
            child = await asyncio.create_subprocess_exec(*args, "--prompt-cache", str(temporary), "--prompt-cache-all",
                                                         stdin=asyncio.subprocess.DEVNULL,
                                                         stdout=asyncio.subprocess.DEVNULL,
                                                         stderr=asyncio.subprocess.DEVNULL)
            try:
                async with asyncio.timeout(90):
                    await child.wait()
                if child.returncode == 0 and temporary.exists():
                    temporary.replace(path)
            finally:
                if child.returncode is None:
                    child.kill()
                    await child.wait()
                temporary.unlink(missing_ok=True)
        return {"listed": self.binary.is_file() and self.weights.is_file(), "sha256": self.digest,
                "slots": self.parallel, "threads": int(self.threads), "gpu_layers": int(self.layers),
                "prefix_warmup_ms": round((asyncio.get_running_loop().time() - started) * 1000, 3)}

    def arguments(self, prompt, params):
        args = [
            str(self.binary), "-m", str(self.weights), "-p", prompt, "-c", "8192",
            "-n", str(params["max_tokens"]), "--seed", str(params["seed"]),
            "--temp", str(params["temperature"]), "-t", self.threads, "-ngl", self.layers,
            "--no-conversation", "--no-display-prompt", "--simple-io", "--no-warmup", "--perf",
        ]
        if self.layers == "0":
            args += ["--device", "none", "--no-op-offload"]
        return args

    async def stream(self, messages, params, phase):
        prompt = "".join(f'<|im_start|>{m["role"]}\n{m["content"]}<|im_end|>\n' for m in messages)
        prompt += "<|im_start|>assistant\n"
        args = self.arguments(prompt, params)
        path = self.cache_path(messages[0]["content"]) if messages and messages[0]["role"] == "system" else None
        if path and path.is_file():
            args += ["--prompt-cache", str(path), "--prompt-cache-ro"]
        if phase == "plan":
            calls = [
                {"type": "object", "properties": {"name": {"const": name}, "args": arguments.model_json_schema()},
                 "required": ["name", "args"], "additionalProperties": False}
                for name, (arguments, _) in TOOLS.items() if name != "create_ticket"
            ]
            schema = {
                "type": "object",
                "properties": {"calls": {"type": "array", "items": {"oneOf": calls}, "maxItems": 4},
                               "again": {"type": "boolean"}},
                "required": ["calls", "again"], "additionalProperties": False,
            }
            args += ["--json-schema", dumps(schema)]
        async with self.slots:
            child = await asyncio.create_subprocess_exec(*args, stdin=asyncio.subprocess.DEVNULL,
                                                         stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            stderr = asyncio.create_task(child.stderr.read())
            decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
            try:
                marker = " [end of text]"
                pending = ""
                reached_eos = False
                while data := await child.stdout.read(4096):
                    pending += decoder.decode(data)
                    if marker in pending:
                        reached_eos = True
                        content, _, _ = pending.partition(marker)
                        if content:
                            yield Fragment(text=content)
                        pending = ""
                        continue
                    length = max((i for i in range(1, len(marker)) if pending.endswith(marker[:i])), default=0)
                    content = pending[:-length] if length else pending
                    pending = pending[-length:] if length else ""
                    if content:
                        yield Fragment(text=content)
                tail = pending + decoder.decode(b"", final=True)
                if tail:
                    yield Fragment(text=tail)
                log = (await stderr).decode(errors="replace")
                if await child.wait():
                    raise Failure("local_model_error", "Локальная модель не смогла выполнить запрос.")
                sampled = re.search(r"samplers time.*?/\s*(\d+)\s+tokens", log)
                evaluated = re.search(r"(?m)^[^\n]*?\s{2,}eval time.*?/\s*(\d+)\s+runs", log)
                if sampled and evaluated:
                    completion_tokens = int(evaluated[1]) + 1
                    host = re.search(r"\|\s+- Host\s+\|\s+(\d+)\s*=", log)
                    yield Fragment(usage={"input_tokens": int(sampled[1]) - completion_tokens,
                                          "output_tokens": completion_tokens,
                                          "source": "llama.cpp performance counters",
                                          "host_mib": int(host[1]) if host else None,
                                          "cached_prefix": bool(path and path.is_file())})
                    if not reached_eos and completion_tokens >= params["max_tokens"]:
                        raise Failure("output_limit", "Достигнут лимит длины ответа.")
            finally:
                if child.returncode is None:
                    try:
                        child.kill()
                    except ProcessLookupError:
                        pass
                await child.wait()
                await asyncio.gather(stderr, return_exceptions=True)
