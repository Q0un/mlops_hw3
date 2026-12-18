import secrets
from pathlib import Path

path = Path(".env")
if not path.exists():
    keys = "TOKEN_ALICE TOKEN_ANTON TOKEN_OLGA TOKEN_BORIS INTERNAL_TOKEN ADMIN_TOKEN POSTGRES_PASSWORD".split()
    try:
        with path.open("x") as file:
            path.chmod(0o600)
            file.write("".join(f"{key}={secrets.token_urlsafe(24)}\n" for key in keys))
            file.write("ENABLE_TEST_CONTROL=1\n")
    except FileExistsError:
        pass
