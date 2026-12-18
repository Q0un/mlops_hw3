import argparse
import asyncio
import json
import os
import uuid
from pathlib import Path

import httpx

from .settings import DATA, dumps


def load_env():
    path = Path(".env")
    if path.exists():
        for line in path.read_text().splitlines():
            if line.strip() and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip("'\x22"))


def base_url():
    return os.getenv("NIMBUS_URL", f"http://127.0.0.1:{os.getenv('NIMBUS_PORT', '8080')}")


def headers(user="alice", workspace=None):
    value = {"Authorization": f'Bearer {os.environ[f"TOKEN_{user.upper()}"]}'}
    if workspace:
        value.update({"X-Workspace": workspace, "X-Admin-Token": os.environ["ADMIN_TOKEN"]})
    return value


async def events(client, endpoint, body, auth, echo=False):
    items = []
    async with client.stream("POST", endpoint, json=body, headers=auth) as response:
        request_id = response.headers.get("x-request-id")
        if not response.is_success:
            return {"http": response.status_code, "id": request_id, "body": (await response.aread()).decode(), "events": []}
        current = None
        async for line in response.aiter_lines():
            if line.startswith("event:"):
                current = line[6:].strip()
            elif line.startswith("data:"):
                value = json.loads(line[5:])
                items.append({"event": current, "data": value})
                if echo and current == "text":
                    print(value["text"], end="", flush=True)
    return {"http": response.status_code, "id": request_id, "events": items}


async def main():
    load_env()
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["ask", "confirm", "remember", "update", "forget", "history", "trace",
                                              "health", "seed", "rebuild-memory"])
    parser.add_argument("words", nargs="*")
    parser.add_argument("--user", default="alice", choices=[row["user_id"] for row in
                        json.loads((DATA / "service_state.json").read_text())["identities"]])
    parser.add_argument("--session", default="default")
    parser.add_argument("--key", default=None)
    args = parser.parse_args()
    command = args.command
    async with httpx.AsyncClient(base_url=base_url(), timeout=65, trust_env=False) as client:
        if command == "health":
            result = await client.get("/health")
        elif command in {"seed", "rebuild-memory"}:
            result = await client.post(f"/admin/{command}", headers={"X-Admin-Token": os.environ["ADMIN_TOKEN"]})
        elif command in {"ask", "confirm"}:
            if not args.words:
                parser.error("Provide a question or a proposal ID")
            body = {"session": args.session, "idempotency_key": args.key or uuid.uuid4().hex}
            field = "text" if command == "ask" else "proposal_id"
            body[field] = " ".join(args.words)
            reply = await events(client, "/messages" if command == "ask" else "/confirm", body, headers(args.user), echo=True)
            print()
            for item in reply["events"]:
                if item["event"] in {"done", "error"}:
                    print(dumps({key: value for key, value in item["data"].items() if key != "text"}))
            print(f'request_id={reply["id"]}')
            return 0 if any(e["event"] == "done" for e in reply["events"]) else 1
        elif command == "history":
            result = await client.get(f"/sessions/{args.session}", headers=headers(args.user))
        elif command == "trace":
            result = await client.get(f"/traces/{args.words[0]}", headers=headers(args.user))
        else:
            method = {"remember": "PUT", "update": "PATCH", "forget": "DELETE"}[command]
            body = {"value": " ".join(args.words[1:])} if command != "forget" else None
            result = await client.request(method, f"/memory/{args.words[0]}", json=body, headers=headers(args.user))
        print(json.dumps(result.json(), ensure_ascii=False, indent=2))
        return 0 if result.is_success else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
