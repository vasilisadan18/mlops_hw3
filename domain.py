import json
import os
import secrets
import sqlite3
import uuid
from pathlib import Path
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field
from typing import Literal

app= FastAPI()
state = json.loads((Path(__file__).parent / "data/service_state.json").read_text("utf-8"))


def identity(authorization: str = Header(default="")):
    for person in state["identities"]:
        token = os.getenv("TOKEN_" + person["user_id"].upper())
        if token and secrets.compare_digest(authorization.encode(), ("Bearer " + token).encode()):
            return person
    raise HTTPException(401)


def database():
    with sqlite3.connect(os.getenv("DOMAIN_DB", "domain.sqlite3"), check_same_thread=False) as db:
        db.execute("CREATE TABLE IF NOT EXISTS tickets (id TEXT PRIMARY KEY, owner TEXT, key TEXT, body TEXT, UNIQUE(owner,key))")
        for ticket in state["tickets"]:
            db.execute("INSERT OR IGNORE INTO tickets VALUES (?,?,NULL,?)",
                       (ticket["ticket_id"], ticket["user_id"], json.dumps(ticket)))
        db.commit()
        yield db


@app.get("/account")
def account(person=Depends(identity)):
    return next(row for row in state["accounts"] if row["tenant_id"] == person["tenant_id"])


@app.get("/status/{service}")
def status(service: str, person=Depends(identity)):
    for row in state["service_statuses"]:
        if row["region"] == account(person)["region"] and row["service_id"] == service:
            return row
    raise HTTPException(404)


@app.get("/tickets/{ticket_id}")
def lookup(ticket_id: str, person=Depends(identity), db=Depends(database)):
    row= db.execute("SELECT body FROM tickets WHERE id=?", (ticket_id,)).fetchone()
    if row:
        ticket= json.loads(row[0])
        if ticket["tenant_id"] == person["tenant_id"] and (ticket["user_id"] == person["user_id"] or person["role"] == "operator"):
            return ticket
    raise HTTPException(404)


class Draft(BaseModel):
    model_config = ConfigDict(extra="forbid")
    service_id: Literal["upload", "auth", "search"]
    subject: str= Field(min_length=1, max_length=200)
    description: str = Field(min_length=1, max_length=4000)
    priority: Literal["P1", "P2", "P3"]


@app.post("/tickets")
def create(draft: Draft, idempotency_key: str = Header(min_length=1, max_length=128),
           person=Depends(identity), db=Depends(database)):
    status(draft.service_id, person)
    owner = person["user_id"]
    db.execute("BEGIN IMMEDIATE")
    row = db.execute("SELECT body FROM tickets WHERE owner=? AND key=?", (owner, idempotency_key)).fetchone()
    fields = draft.model_dump()
    if row:
        previous= json.loads(row[0])
        if any(previous[k] != v for k, v in fields.items()):
            raise HTTPException(409)
        return previous
    ticket = dict(fields, ticket_id="T" + uuid.uuid4().hex, user_id=owner, tenant_id=person["tenant_id"], status="open")
    db.execute("INSERT INTO tickets VALUES (?,?,?,?)", (ticket["ticket_id"], owner, idempotency_key, json.dumps(ticket)))
    db.commit()
    if os.getenv("EVAL_FAULT") == "lost_write_response_once":
        marker = Path(os.environ["DOMAIN_DB"]).with_suffix(".lost-response")
        try:
            with marker.open("x") as output:
                output.write(ticket["ticket_id"])
        except FileExistsError:
            return ticket

        async def interrupted_body():
            yield b'{"ticket_id":'
            raise ConnectionResetError("Injected loss after ticket commit")

        return StreamingResponse(interrupted_body(), media_type="application/json")
    return ticket

