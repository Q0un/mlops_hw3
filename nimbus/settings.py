import hashlib
import json
import os
import re
import secrets
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
CONFIG = ROOT / "config"
ID = r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}"


def dumps(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha(value):
    return hashlib.sha256(value.encode()).hexdigest()


def read_jsonl(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def file_digest(paths):
    return sha(dumps({p.name: sha(p.read_text()) for p in paths}))


@dataclass(frozen=True)
class Actor:
    tenant: str
    user: str
    role: str


class Auth:
    def __init__(self, path=DATA / "service_state.json"):
        self.identities = json.loads(path.read_text())["identities"]
        self.tokens = {}
        for row in self.identities:
            user = row["user_id"]
            token = os.environ.get(f"TOKEN_{user.upper()}")
            if token:
                if len(token) < 16 or not token.isascii() or token in self.tokens:
                    raise ValueError("Tokens must be unique and at least 16 characters")
                self.tokens[token] = Actor(row["tenant_id"], user, row["role"])
        self.internal = os.getenv("INTERNAL_TOKEN", "")
        self.admin = os.getenv("ADMIN_TOKEN", "")
        for key in (self.internal, self.admin):
            if key and (len(key) < 16 or not key.isascii() or key in self.tokens):
                raise ValueError("Service tokens must be independent")
        if self.internal and self.internal == self.admin:
            raise ValueError("Service tokens must be independent")

    def actor(self, header):
        scheme, _, token = (header or "").partition(" ")
        if scheme.lower() != "bearer" or not token.isascii():
            return None
        return next((a for k, a in self.tokens.items() if token and secrets.compare_digest(k, token)), None)

    @staticmethod
    def matches(expected, supplied):
        return bool(expected and supplied and supplied.isascii() and secrets.compare_digest(expected, supplied))


class Settings:
    def __init__(self, variant=None):
        data = json.loads((CONFIG / "agent.json").read_text())
        self.variant = variant or os.getenv("AGENT_CONFIG", "baseline")
        self.ranking = data["variants"][self.variant]["ranking"]
        self.model = dict(data["model"])
        self.model["id"] = os.getenv("LLM_MODEL", self.model["id"])
        for side in ("input", "output"):
            name = f"{side}_usd_per_million"
            if os.getenv(f"LLM_{name.upper()}"):
                self.model[name] = float(os.environ[f"LLM_{name.upper()}"])
        self.url = os.getenv("LLM_URL", "http://127.0.0.1:8081/v1").rstrip("/")
        self.api_key = os.getenv("LLM_API_KEY", "")
        self.limits = data["limits"]
        self.search = data["search"]
        self.plan = (CONFIG / "plan.md").read_text()
        self.answer = (CONFIG / "answer.md").read_text()
        self.version = {
            "config": self.variant,
            "config_sha": sha(dumps([data, self.variant, self.model, self.url])),
            "shared_config_sha": sha(dumps([self.limits, self.search, self.model, self.url])),
            "prompt_sha": file_digest([CONFIG / "plan.md", CONFIG / "answer.md"]),
            "code_sha": file_digest(sorted((ROOT / "nimbus").glob("*.py"))),
            "index": self.search["embedding"],
            "model": self.model["id"],
        }


def safe_snapshot(value, secrets_to_remove=()):
    if isinstance(value, dict):
        return {key: safe_snapshot(item, secrets_to_remove) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [safe_snapshot(item, secrets_to_remove) for item in value]
    if not isinstance(value, str):
        return value
    for secret in filter(None, secrets_to_remove):
        value = value.replace(secret, "[secret]")
    value = re.sub(r"(?i)bearer [\w.\-/+=]+", "Bearer [secret]", value)
    value = re.sub(r"[\w.+-]+@[\w.-]+\.[a-zA-Z]{2,}", "[email]", value)
    return re.sub(r"(?i)(пароль|password|api[_ -]?key|token|cvv)\s*[:=]\s*\S+", r"\1=[secret]", value)
