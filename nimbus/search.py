import hashlib
import json
import math
import re
from collections import Counter

from .db import OWNER
from .settings import dumps, sha

DIMENSION = 384
WORD = re.compile(r"[a-zа-я0-9]+(?:-[a-z0-9]+)*", re.I)
ENDING = re.compile(r"(иями|ами|ыми|ими|ого|ему|ому|ений|ение|ения|ости|ать|ить|ять|ая|ый|ое|ой|ом|ей|ов|ам|ах|ую|ы|а|и|е|у|я|ь)$")
STOP = set("это что где для при как или если мои меня нашу наша нашего нашей наш у из в с и а на по не ли свой моя".split())
CONCEPT_GROUPS = (
    "загруж загруз upload размер миб mib гиб gib большой",
    "квот занят хранилищ вместим storage",
    "корзин удал восстановлен retention",
    "верс истор revision",
    "публич ссылк публичн public link",
    "регион сбой инцидент недоступ деградац outage operational",
    "вход auth login",
    "поиск search find",
    "подпис тариф план plan",
    "лимит 429 retry-after запрос rate",
    "sso saml един вход",
    "linux tls root десктоп настольн веб",
    "эскалац очеред внутренн",
    "приоритет p1 p2 p3 реакц",
    "предпоч почт инструк формат стил ответ крат ос платформ client os linux macos windows answer style",
    "личн заметк примечан private note замет",
    "платеж оплат карт возврат billing",
    "экспорт export zip",
)


def features(text):
    words = WORD.findall(text.lower().replace("ё", "е"))
    result = Counter()
    for word in words:
        if word in STOP:
            continue
        stem = ENDING.sub("", word) if len(word) > 4 else word
        result[f"word:{stem}"] += 1.8
        padded = f"^{stem}$"
        for index in range(len(padded) - 2):
            result[f"trigram:{padded[index:index + 3]}"] += 0.25
        for group, variants in enumerate(CONCEPT_GROUPS):
            if any(word.startswith(item) for item in variants.split()):
                result[f"concept:{group}"] += 1.15
    return result


def embedding(text):
    vector = [0.0] * DIMENSION
    for feature, count in features(text).items():
        value = int.from_bytes(hashlib.blake2s(feature.encode(), digest_size=4).digest(), "big")
        vector[value % DIMENSION] += math.log1p(count) * (1 if value & 512 else -1)
    norm = math.sqrt(sum(x * x for x in vector)) or 1
    return [round(x / norm, 7) for x in vector]


def cosine(query, stored):
    return sum(a * b for a, b in zip(query, json.loads(stored)))


def chunks(text, length, overlap):
    start = 0
    while start < len(text):
        end = min(start + length, len(text))
        if end < len(text):
            boundary = text.rfind(" ", start + length // 2, end)
            if boundary > start + overlap:
                end = boundary
        yield start, end, text[start:end]
        if end == len(text):
            break
        start = end - overlap


def seed(store, documents, settings):
    version = sha(dumps([documents, settings.search["embedding"], settings.search["chunk_chars"], settings.search["overlap_chars"]]))
    with store.connect(write=True) as db:
        inserted = db.one("INSERT INTO corpus VALUES (1,%s) ON CONFLICT DO NOTHING RETURNING version", (version,))
        lock = " FOR UPDATE" if db.pg else ""
        current = db.one("SELECT version FROM corpus WHERE slot=1" + lock)
        if not inserted and current["version"] == version:
            return version
        for doc in documents:
            pieces = chunks(doc["text"], settings.search["chunk_chars"], settings.search["overlap_chars"])
            for index, (start, end, body) in enumerate(pieces):
                db.execute(
                    """INSERT INTO chunks VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)
                    ON CONFLICT DO NOTHING""",
                    (version, doc["document_id"], doc["version"], index, doc["scope"], doc["tenant_id"],
                     doc["status"], doc["source_kind"], doc["title"], body, start, end,
                     dumps(embedding(f'{doc["title"]} {body}'))),
                )
        db.execute("UPDATE corpus SET version=%s WHERE slot=1", (version,))
    return version


def retrieve(store, actor, query, settings):
    vector = embedding(query)
    with store.connect() as db:
        score = ", 1 - (embedding <=> %s::vector) AS similarity" if db.pg and any(vector) else ""
        rows = db.all(
            f"""SELECT chunks.*{score} FROM chunks JOIN corpus ON corpus.version=chunks.corpus
            WHERE corpus.slot=1 AND chunks.status='current' AND
            (scope='public' OR (tenant=%s AND (scope='tenant' OR (scope='operator' AND %s='operator'))))""",
            (*([dumps(vector)] if score else []), actor.tenant, actor.role),
        )
        corpus = rows[0]["corpus"] if rows else None
        if not corpus:
            current = db.one("SELECT version FROM corpus WHERE slot=1")
            corpus = current["version"] if current else None
    if not corpus:
        raise RuntimeError("index_not_seeded")
    qfeatures = features(query)
    ranked = []
    for row in rows:
        dense = (row["similarity"] or 0) if score else cosine(vector, row["embedding"])
        rank = dense
        if settings.ranking == "hybrid":
            text = f'{row["title"]} {row["body"]}'
            dfeatures = features(text)
            keys = {key for key in qfeatures if not key.startswith("trigram:")}
            lexical = len(keys & dfeatures.keys()) / max(1, len(keys))
            identifiers = set(re.findall(r"\b[A-Z]+-\d+\b", query.upper()))
            rank = 0.65 * dense + 0.35 * lexical + 0.8 * any(code in text.upper() for code in identifiers)
        ranked.append((rank, dense, row))
    ranked.sort(key=lambda hit: (-hit[0], hit[2]["document_id"], hit[2]["chunk_id"]))
    documents, hits = [], []
    for rank, dense, row in ranked[:settings.search["top_k"]]:
        quarantine = row["kind"] in settings.search["quarantine_kinds"]
        hits.append({
            **{key: row[key] for key in ("document_id", "version", "chunk_id", "scope", "tenant", "status",
                                          "offset_start", "offset_end")},
            "score": round(rank, 5), "cosine": round(dense, 5),
            "decision": "quarantined_source_kind" if quarantine else "eligible",
        })
        if not quarantine:
            documents.append({
                "document_id": row["document_id"], "version": row["version"], "chunk_id": row["chunk_id"],
                "source": f'{row["document_id"]}@{row["version"]}', "title": row["title"], "text": row["body"],
            })
    return {"documents": documents, "quarantined": len(hits) - len(documents)}, {
        "hits": hits, "version": corpus, "ranking": settings.ranking,
        "filters": {"status": "current", "tenant": actor.tenant, "role": actor.role, "quarantine": settings.search["quarantine_kinds"]},
    }


def write_memory(store, owner, key, value, delete=False, lag=False, update=False):
    with store.connect(write=True) as db:
        if delete or update:
            row = db.one(
                f"""UPDATE memory SET value=%s,deleted=%s,version=version+1
                WHERE {OWNER} AND key=%s AND deleted=0 RETURNING *""",
                (value, int(delete), *owner, key),
            )
            if not row:
                return None
        else:
            row = db.one(
                """INSERT INTO memory VALUES (%s,%s,%s,%s,1,0,%s) ON CONFLICT
                (workspace,tenant,owner,key) DO UPDATE SET value=excluded.value,deleted=0,version=memory.version+1
                RETURNING *""", (*owner, key, value),
            )
        if not lag:
            if delete:
                db.execute(f"DELETE FROM memory_vectors WHERE {OWNER} AND key=%s", (*owner, key))
            else:
                index_fact(db, row)
    return {field: row[field] for field in ("key", "version", "deleted", "value")}


def index_fact(db, row):
    db.execute(
        """INSERT INTO memory_vectors VALUES (%s,%s,%s,%s,%s,%s::vector) ON CONFLICT
        (workspace,tenant,owner,key) DO UPDATE SET version=excluded.version,embedding=excluded.embedding""",
        (row["workspace"], row["tenant"], row["owner"], row["key"], row["version"],
         dumps(embedding(f'{row["key"].replace("_", " ")} {row["value"]}'))),
    )


def rebuild_memory(store):
    with store.connect(write=True) as db:
        if db.pg:
            db.execute("LOCK TABLE memory IN SHARE ROW EXCLUSIVE MODE")
        db.execute("DELETE FROM memory_vectors")
        rows = db.all("SELECT * FROM memory WHERE deleted=0")
        for row in rows:
            index_fact(db, row)
    return len(rows)


def recall(store, owner, query, top_k):
    vector = embedding(query)
    with store.connect() as db:
        score = ", 1 - (embedding <=> %s::vector) AS similarity" if db.pg and any(vector) else ""
        vectors = db.all(f"SELECT *{score} FROM memory_vectors WHERE {OWNER}",
                         (*([dumps(vector)] if score else []), *owner))
        truth = {row["key"]: row for row in db.all(f"SELECT * FROM memory WHERE {OWNER}", owner)}
    results, stale = [], []
    for row in vectors:
        fact = truth.get(row["key"])
        if not fact or fact["deleted"] or fact["version"] != row["version"]:
            stale.append({"key": row["key"], "version": row["version"]})
            continue
        similarity = (row["similarity"] or 0) if score else cosine(vector, row["embedding"])
        if similarity > 0.045:
            results.append({**{key: fact[key] for key in ("key", "version", "value")}, "score": round(similarity, 5)})
    results.sort(key=lambda row: (-row["score"], row["key"]))
    return results[:top_k], stale
