import hashlib
import json
import math
import re
import sqlite3
from collections import Counter
from pathlib import Path


def embed(text):
    vector = Counter()
    for word in re.findall(r"\w+", text.casefold()):
        for i in range(max(1, len(word) - 2)):
            token = word[i:i + 3]
            bucket = int.from_bytes(hashlib.blake2s(token.encode(), digest_size=2).digest(), "big") % 4096
            vector[str(bucket)] += 1
    norm = math.sqrt(sum(v * v for v in vector.values())) or 1
    return {k: v/norm for k, v in vector.items()}


class Index:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS chunks (
            doc TEXT, version INTEGER, chunk INTEGER, scope TEXT, tenant TEXT,
            body TEXT, vector TEXT, PRIMARY KEY(doc,version,chunk))""")

    def seed(self, documents):
        with self.db:
            self.db.execute("DELETE FROM chunks")
            for d in documents:
                if d["status"] != "current":
                    continue
                for offset in range(0, len(d["text"]), 600):
                    body = d["text"][offset:offset + 660]
                    vector= embed(d["title"] + " " + body)
                    self.db.execute("INSERT INTO chunks VALUES (?,?,?,?,?,?,?)", (
                        d["document_id"], d["version"], offset, d["scope"],
                        d["tenant_id"], body, json.dumps(vector)))

    def search(self, text, person, k=3):
        query = embed(text)
        rows = self.db.execute("""SELECT doc,version,chunk,body,vector FROM chunks
            WHERE scope='public' OR (tenant=? AND (scope='tenant' OR (scope='operator' AND ?='operator')))""",
            (person["tenant_id"], person["role"]))
        hits = []
        for doc, version, chunk, body, vector in rows:
            score = sum(query.get(w, 0)*n for w, n in json.loads(vector).items())
            hits.append(dict(document_id=doc, version=version, chunk_id=chunk, text=body, score=score))
        return sorted(hits, key=lambda h: (-h["score"], h["document_id"], h["chunk_id"]))[:k]


def read_lines(path):
    return [json.loads(line) for line in Path(path).read_text("utf-8").splitlines() if line.strip()]
