import os
import secrets
from contextlib import asynccontextmanager, contextmanager

import httpx

from .app import create_app
from .db import DB, Store
from .domain import create_domain
from .settings import Auth, Settings


def test_environment():
    for name in ("TOKEN_ALICE", "TOKEN_ANTON", "TOKEN_OLGA", "TOKEN_BORIS", "INTERNAL_TOKEN", "ADMIN_TOKEN"):
        os.environ.setdefault(name, secrets.token_urlsafe(24))
    os.environ["ENABLE_TEST_CONTROL"] = "1"


class Offline:
    def __init__(self, path, variant, model, store=None):
        self.path, self.variant, self.model, self.store = path, variant, model, store
        test_environment()

    @asynccontextmanager
    async def connect(self):
        auth = Auth()
        pg_package = os.getenv("NIMBUS_PGLITE_PACKAGE")
        embedded = PGliteStore(self.path / "pglite", pg_package) if pg_package and not self.store else None
        store = self.store or embedded or Store(str(self.path / "agent.db"))
        domain = create_domain(db=DB(str(self.path / "domain.db")), auth=auth)
        try:
            async with domain.router.lifespan_context(domain), httpx.AsyncClient(
                transport=httpx.ASGITransport(app=domain), base_url="http://domain",
            ) as service:
                app = create_app(store=store, model=self.model, domain_http=service, auth=auth, settings=Settings(self.variant))
                async with app.router.lifespan_context(app), httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://agent", timeout=65,
                ) as client:
                    yield app, client
        finally:
            if embedded:
                embedded.close()



class Rows:
    def __init__(self, rows):
        self.rows = rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class PGliteStore(Store):
    def __init__(self, directory, package):
        import subprocess
        from .settings import ROOT

        self.pg = True
        self.process = subprocess.Popen(
            ["node", str(ROOT / "tools/pglite_bridge.mjs"), str(directory), str(package)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=10)
        self.process.stdout.close()

    def execute(self, query, args=()):
        import json
        import re
        from .settings import dumps

        argument = iter(range(1, len(args) + 1))
        sql = re.sub("%s", lambda _match: f"${next(argument)}", query)
        self.process.stdin.write(dumps({"sql": sql, "values": args}) + "\n")
        self.process.stdin.flush()
        result = json.loads(self.process.stdout.readline())
        if "error" in result:
            raise RuntimeError(f'{result.get("code")}: {result["error"]}')
        return Rows(result["rows"])

    def one(self, query, args=()):
        return self.execute(query, args).fetchone()

    def all(self, query, args=()):
        return self.execute(query, args).fetchall()

    @contextmanager
    def connect(self, write=False):
        self.execute("BEGIN" if write else "BEGIN READ ONLY")
        try:
            yield self
        except BaseException:
            self.execute("ROLLBACK")
            raise
        else:
            self.execute("COMMIT")
