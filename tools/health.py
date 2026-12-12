import json
import os
import sqlite3
from pathlib import Path
import httpx
import psycopg2

results={}
def check(name, probe):
    try:
        results[name] = {"ok": bool(probe())}
    except Exception as error:
        results[name] = {"ok": False, "error": type(error).__name__}


def postgres():
    db= psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=5)
    try:
        with db.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM requests")
            return cursor.fetchone()[0] >= 0
    finally:
        db.close()


def index():
    uri = Path(os.environ["INDEX_PATH"]).resolve().as_uri()+"?mode=ro"
    db= sqlite3.connect(uri, uri=True)
    try:
        return db.execute("SELECT count(*) FROM chunks").fetchone()[0] > 0
    finally:
        db.close()


def get(url, headers=None):
    response = httpx.get(url, headers=headers, timeout=8)
    response.raise_for_status()
    return response.json()


check("agent", lambda: "paths" in get("http://127.0.0.1:8000/openapi.json"))
check("postgres", postgres)
check("index", index)
check("domain", lambda: "plan" in get(os.getenv("DOMAIN_URL", "http://domain:8000").rstrip("/")+"/account",
      {"Authorization":"Bearer "+os.environ["TOKEN_ALICE"]}))
check("llm_model_listed", lambda: os.environ["LLM_MODEL"] in
      {m["id"] for m in get(os.environ["LLM_BASE_URL"].rstrip("/")+"/models")["data"]})
print(json.dumps(results, indent=2))
raise SystemExit(0 if all(item["ok"] for item in results.values()) else 1)

