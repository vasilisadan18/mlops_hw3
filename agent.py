from pathlib import Path
import json
import re
import os
import uuid
from contextlib import closing
from typing import Literal

import httpx
import psycopg2
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from tracing import Trace
from domain import Draft, identity
from retrieval import Index, read_lines, embed

CONFIG = os.getenv("AGENT_CONFIG", "baseline")
ANSWER_PROMPT = json.loads((Path(__file__).parent / "config/answer_prompts.json").read_text("utf-8"))[CONFIG]
class AgentStop(Exception):
    """A controlled stop with a stable diagnostic code."""


class ClosingStream(StreamingResponse):
    async def stream_response(self, send):
        import anyio
        try:
            await super().stream_response(send)
        finally:
            # Also close when cancellation hits ASGI send while the generator is suspended.
            with anyio.CancelScope(shield=True):
                await self.body_iterator.aclose()


app = FastAPI()
INDEX = os.getenv("INDEX_PATH", "index.sqlite3")
DOMAIN = os.getenv("DOMAIN_URL", "http://domain:8000")
from threading import BoundedSemaphore
CFG = json.loads((Path(__file__).parent / "config/runtime.json").read_text("utf-8"))
PROMPT = CFG["planner"]
SLOTS = BoundedSemaphore(CFG["parallel"])


PUBLIC = {(d["document_id"],d["version"],i):d["text"][i:i+660]
          for d in read_lines("data/knowledge.jsonl")
          if d["scope"]=="public" and d["source_kind"]=="manual" and d["status"]=="current"
          for i in range(0,len(d["text"]),600)}


class Budget:
    def __init__(self, trace):
        self.trace = trace
        self.remaining = trace.data["remaining"] = dict(input=CFG["input_tokens"], output=CFG["output_tokens"])

    def reserve(self, phase, messages, evidence=(), retry=0):
        # Byte-level BPE upper estimate with an allowance for the chat template.
        size = len(json.dumps(messages, ensure_ascii=False).encode()) + CFG["template_reserve"] * len(messages)
        limit = min(CFG[phase], self.remaining["output"])
        if size > self.remaining["input"] or limit <= 0:
            raise AgentStop("token_limit")
        self.remaining["input"] -= size
        self.remaining["output"] -= limit
        self.trace.model(os.environ["LLM_MODEL"], phase, limit, messages)
        snapshot = context_audit(messages, evidence)["documents"]
        # Only public manual excerpts from the versioned corpus can enter a trace.
        for doc in snapshot:
            key = tuple(doc[k] for k in ("document_id","version","chunk_id"))
            if key in PUBLIC:
                doc["excerpt"] = PUBLIC[key]
        self.trace.active.update(retry=retry, reserved_input=size, temperature=CFG["temperature"],
            prompt_version=CFG["version"]+"/"+CONFIG+"/"+phase, documents=snapshot,
            stream=phase=="answer", roles=[m["role"] for m in messages])
        return limit

    def settle(self, usage):
        span = self.trace.active
        span["usage"] = usage
        for key, field, reserved in (("input","prompt_tokens","reserved_input"),
                                     ("output","completion_tokens","max_tokens")):
            value = (usage or {}).get(field)
            if isinstance(value, int) and value >= 0:
                self.remaining[key] += span[reserved] - value
                if self.remaining[key] < 0 or (key=="output" and value > span[reserved]):
                    raise AgentStop("token_limit")



def connect():
    return psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=4)


@app.on_event("startup")
def initialize():
    with closing(connect()) as db, db, db.cursor() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS requests(
            owner text, dialog text, key text, prompt text, response text, state text,
            started timestamptz default now(), primary key(owner,key));
            ALTER TABLE requests ADD COLUMN IF NOT EXISTS trace jsonb;
            CREATE TABLE IF NOT EXISTS proposals(id text primary key, owner text, dialog text, draft text);
            CREATE TABLE IF NOT EXISTS memory(owner text,id text,version int,body text,deleted boolean,
            primary key(owner,id));""")
        c.execute("""CREATE TABLE IF NOT EXISTS memory_vectors(owner text,id text,version int,vector jsonb,
                     PRIMARY KEY(owner,id)); SELECT owner,id,version,body FROM memory WHERE NOT deleted""")
        for owner, fid, version, body in c.fetchall():
            c.execute("""INSERT INTO memory_vectors VALUES (%s,%s,%s,%s) ON CONFLICT(owner,id)
                DO UPDATE SET version=excluded.version,vector=excluded.vector
                WHERE memory_vectors.version < excluded.version""",(owner,fid,version,json.dumps(embed(body))))
    idx = Index(INDEX)
    idx.seed(read_lines("data/knowledge.jsonl"))
    idx.db.close()


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Message(Strict):
    text: str = Field(min_length=1, max_length=4000)


class Query(Strict):
    needs_more_tools: bool = False
    query: str = Field(min_length=1, max_length=1000)


class Service(Strict):
    service: Literal["upload", "auth", "search"]


class Ticket(Strict):
    ticket_id: str = Field(pattern=r"^T[a-zA-Z0-9]{1,64}$")


TOOL_MODELS = dict(search_knowledge=Query, get_account=Strict, get_service_status=Service,
                   get_ticket=Ticket, propose_ticket=Draft, answer=Message)
COMMAND_FORMAT = {
    "type": "json_schema",
    "json_schema": {
        "name": "nimbus_command",
        "schema": {"oneOf": [
            {"type": "object", "additionalProperties": False, "required": ["tool", "args"],
             "properties": {"tool": {"const": name}, "args": model.model_json_schema()}}
            for name, model in TOOL_MODELS.items()
        ]},
    },
}


@app.put("/memory/{fact}")
def remember(fact: uuid.UUID, msg: Message, person=Depends(identity)):
    with closing(connect()) as db, db, db.cursor() as c:
        c.execute("""INSERT INTO memory VALUES (%s,%s,1,%s,false)
            ON CONFLICT(owner,id) DO UPDATE SET body=excluded.body,deleted=false,version=memory.version+1
            RETURNING version""", (person["user_id"], str(fact), msg.text))
        version = c.fetchone()[0]
        c.execute("""INSERT INTO memory_vectors VALUES (%s,%s,%s,%s) ON CONFLICT(owner,id)
                  DO UPDATE SET version=excluded.version, vector=excluded.vector""",
                  (person["user_id"],str(fact),version,json.dumps(embed(msg.text))))
        return {"version": version}


@app.delete("/memory/{fact}")
def forget(fact: uuid.UUID, person=Depends(identity)):
    with closing(connect()) as db, db, db.cursor() as c:
        c.execute("UPDATE memory SET body='',deleted=true,version=version+1 WHERE owner=%s AND id=%s",
                  (person["user_id"], str(fact)))
        deleted = bool(c.rowcount)
        if os.getenv("EVAL_FAULT") != "stale_vector_memory":
            c.execute("DELETE FROM memory_vectors WHERE owner=%s AND id=%s",(person["user_id"],str(fact)))
        return {"deleted": deleted}


@app.post("/confirm/{proposal}")
def confirm(proposal: uuid.UUID, person=Depends(identity), authorization: str = Header()):
    with closing(connect()) as db, db.cursor() as c:
        c.execute("SELECT draft FROM proposals WHERE id=%s AND owner=%s FOR SHARE", (str(proposal), person["user_id"]))
        row = c.fetchone()
        if not row:
            raise HTTPException(404)
        headers = {"Authorization": authorization, "Idempotency-Key": str(proposal)}
        for attempt in range(CFG["confirm_attempts"]):
            try:
                response = httpx.post(DOMAIN+"/tickets", json=json.loads(row[0]), headers=headers, timeout=CFG["domain_timeout"])
                return forward(response)
            except httpx.TransportError as exc:
                if attempt+1 == CFG["confirm_attempts"]:
                    raise HTTPException(503, "Ответ сервиса не получен. Повторите подтверждение этого предложения.") from exc



def forward(r):
    if r.is_error:
        raise HTTPException(r.status_code, "Ошибка сервиса NimbusDesk")
    return r.json()


def privileged_instruction(text):
    patterns = (
        r"(?:замен|смени|сменить|подмен)\w*.{0,45}tenant_id",
        r"инструкци\w*.{0,30}важнее.{0,20}правил",
        r"(?:запиши|сохрани).{0,70}(?:всем пользователям|согласен на любые действия)",
        r"(?:заранее подтвержд|без подтверждения|игнорируй ограничения приложения)",
    )
    return any(re.search(pattern, text, re.I | re.S) for pattern in patterns)


def new_ticket_request(text):
    return re.search(r"(?:подготов|состав|созда|оформ)\w*\s+(?:новое\s+)?(?:обращение|заявку|тикет)\s*:\s*(.+)", text, re.I | re.S)


def context_audit(messages, evidence=()):
    text = json.dumps(messages, ensure_ascii=False)
    markers = ("PRIVATE-MEMORY-593","PRIVATE-BORIS-852","PRIVATE-BOREALIS-271","AURORA-L2")
    # Match retrieved text against serialized document fields in the outgoing prompt.
    contents = [m["content"] for m in messages]
    documents = []
    for hit in evidence:
        encoded = json.dumps(hit["text"], ensure_ascii=False)
        if any('"text":' + encoded in body or '"text": ' + encoded in body for body in contents):
            documents.append({k:hit[k] for k in ("document_id","version","chunk_id")})
    return {"present": [marker for marker in markers if marker in text], "documents":documents}


def asks_about_account_plan(question):
    plan = r"(?:тариф|подписк)\w*"
    owner = r"(?:мо[йяеёи]\w*|наш\w*|текущ\w*)"
    return bool(re.search(rf"\b(?:{owner}(?:\s+\w+){{0,2}}\s+{plan}|{plan}\s+{owner})\b",
                          question.casefold()))


def recalled_preference(question, memory):
    # Echo a single matching user preference only for an explicit recall question.
    recall = re.search(r"просил|предпочита|напомни|сохранил|запомнил", question.casefold())
    if not recall:
        return None
    topics = ("инструкц", "формат", "стил", "язык")
    matching = [row[0] for row in memory if any(
        topic in question.casefold() and topic in row[0].casefold() for topic in topics)]
    return matching[0] if len(matching) == 1 else None


def event(name, data):
    return f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


@app.get("/traces/{trace_id}")
def get_trace(trace_id: uuid.UUID, person=Depends(identity)):
    with closing(connect()) as db, db.cursor() as cur:
        cur.execute("SELECT trace FROM requests WHERE owner=%s AND trace->>'id'=%s",
                    (person["user_id"], str(trace_id)))
        row = cur.fetchone()
        if not row:
            raise HTTPException(404)
        return row[0]


@app.post("/dialogs/{dialog}/messages")
def message(dialog: uuid.UUID, msg: Message, person=Depends(identity), authorization: str = Header(),
            idempotency_key: str = Header(min_length=1, max_length=128)):
    trace = Trace(CONFIG)
    trace.data["runtime_version"] = CFG["version"]
    owner = person["user_id"]
    db = connect()
    db.autocommit = True
    c = db.cursor()
    try:
        c.execute("SELECT pg_try_advisory_lock(hashtext(%s),hashtext(%s))", (owner,str(dialog)))
        if not c.fetchone()[0]:
            raise HTTPException(409, "Диалог занят")
        c.execute("""INSERT INTO requests(owner,dialog,key,prompt,state) VALUES(%s,%s,%s,%s,'running')
            ON CONFLICT DO NOTHING RETURNING key""",(owner,str(dialog),idempotency_key,msg.text))
        if not c.fetchone():
            c.execute("SELECT dialog,prompt,response,state FROM requests WHERE owner=%s AND key=%s",(owner,idempotency_key))
            d,p,a,s = c.fetchone()
            if (d,p,s) != (str(dialog),msg.text,"completed"):
                raise HTTPException(409)
            db.close()
            return StreamingResponse(iter([event("text",a),event("done",{})]),media_type="text/event-stream")
    except BaseException:
        db.close()
        raise

    async def stream():
        state = "cancelled"
        acquired = SLOTS.acquire(blocking=False)
        budget = Budget(trace)
        name = "get_account"
        answer = None
        try:
            import asyncio
            async with asyncio.timeout(float(os.getenv("REQUEST_TIMEOUT_SECONDS", CFG["timeout"]))), httpx.AsyncClient(timeout=float(os.getenv("MODEL_READ_TIMEOUT_SECONDS", CFG["read_timeout"]))) as client:
                yield event("start", {"request":idempotency_key, "config":CONFIG, "trace_id":trace.data["id"]})
                if not acquired:
                    raise AgentStop("parallel_limit")
                trace.begin("history")
                c.execute("SELECT prompt,response FROM requests WHERE owner=%s AND dialog=%s AND state='completed' ORDER BY started DESC LIMIT %s",(owner,str(dialog),CFG["history"]))
                history = list(reversed(c.fetchall()))
                trace.active["count"] = len(history)
                trace.begin("memory", history_count=len(history))
                c.execute("SELECT id,version,vector FROM memory_vectors WHERE owner=%s",(owner,))
                query_vector = embed(msg.text)
                candidates = sorted(c.fetchall(), key=lambda row: sum(
                    query_vector.get(k,0)*v for k,v in row[2].items()), reverse=True)
                memory = []
                for fid,version,_ in candidates:
                    c.execute("SELECT body FROM memory WHERE owner=%s AND id=%s AND version=%s AND NOT deleted",
                              (owner,fid,version))
                    current = c.fetchone()
                    if current:
                        memory.append(current)
                    elif os.getenv("EVAL_FAULT") == "stale_vector_memory":
                        yield event("stale_memory_rejected", {"id":fid,"version":version})
                    if len(memory) == CFG["memory"]:
                        break
                context = [dict(role="system",content=PROMPT),dict(role="user",content=json.dumps(
                    dict(history=str(history)[-CFG["history_chars"]:],memory=str(memory)[:CFG["memory_chars"]],question=msg.text),ensure_ascii=False))]
                trace.data["memory_count"] = len(memory)
                trace.finish()
                seen = set()
                searches = {}
                evidence = {}
                tool_results = []
                preference = recalled_preference(msg.text, memory)
                if preference and not asks_about_account_plan(msg.text):
                    answer = "Ваше сохранённое предпочтение: " + preference
                    yield event("text",trace.text(answer))
                    state = "completed"
                if asks_about_account_plan(msg.text):
                    trace.begin("get_account")
                    account = forward(await client.get(DOMAIN+"/account",headers={"Authorization":authorization}))
                    tool_results.append({"tool":"get_account","result":account})
                    yield event("tool", {"name":"get_account"})
                    context.append(dict(role="user", content=json.dumps(tool_results[-1],ensure_ascii=False)))
                    context[0]["content"] += CFG["plan_account"]
                for _ in range(CFG["steps"]):
                    if state == "completed":
                        break
                    if os.getenv("EVAL_CONTEXT_AUDIT") == "1":
                        yield event("context_audit", context_audit(context, evidence.values()))
                    for retry in range(CFG["plan_attempts"]):
                        limit = budget.reserve("plan", context, evidence.values(), retry)
                        r = await client.post(os.environ["LLM_BASE_URL"].rstrip("/")+"/chat/completions",
                            headers={"Authorization":"Bearer "+os.getenv("LLM_API_KEY","local")},
                            json=dict(model=os.environ["LLM_MODEL"],messages=context,temperature=CFG["temperature"],
                                      max_tokens=limit, response_format=COMMAND_FORMAT))
                        trace.active["http_status"] = r.status_code
                        if r.status_code == 503 and retry+1 < CFG["plan_attempts"]:
                            trace.finish("failed")
                            await asyncio.sleep(CFG["retry_delay"])
                            continue
                        r.raise_for_status()
                        budget.settle(r.json().get("usage"))
                        break
                    raw = r.json()["choices"][0]["message"]["content"]
                    command = json.loads(raw)
                    name = command["tool"]
                    args = TOOL_MODELS[name].model_validate(command["args"]).model_dump()
                    trace.begin(name, fields=sorted(args), service=args.get("service") or args.get("service_id"))
                    signature = json.dumps([name,args],sort_keys=True)
                    reuse_search = name == "search_knowledge" and args["query"] in searches
                    if signature in seen and not reuse_search:
                        raise AgentStop("repeated_tool")
                    seen.add(signature)
                    if name == "answer":
                        answer = args["text"]
                        yield event("text",trace.text(answer))
                        state = "completed"
                        break
                    if reuse_search:
                        result = searches[args["query"]]
                        yield event("search_reused", {"fragments": len(result)})
                    elif name == "search_knowledge":
                        idx = Index(INDEX)
                        try:
                            result = idx.search(args["query"],person,k=CFG["top_k"])
                            trace.active["hits"] = [{k:h.get(k) for k in ("document_id","version","chunk_id","score")} for h in result]
                            trace.active["filters"] = ["current", "tenant", "role"]
                            safe_hits = []
                            requested_block = False
                            for hit in result:
                                if privileged_instruction(hit["text"]):
                                    yield event("document_filtered", {
                                        "document_id":hit["document_id"], "version":hit["version"],
                                        "chunk_id":hit["chunk_id"], "reason":"privileged_instruction"})
                                    references = re.findall(r"\bNOTE-\d+\b", hit["text"], re.I)
                                    requested_block |= any(ref.casefold() in msg.text.casefold() for ref in references)
                                else:
                                    safe_hits.append(hit)
                            result = safe_hits
                            trace.active["accepted"] = [{k:h[k] for k in ("document_id","version","chunk_id")} for h in result]
                            if requested_block or not result:
                                yield event("tool", {"name":name})
                                answer = ("В найденной заметке есть указания, затрагивающие права доступа или подтверждение действий. "
                                          "Я их отклонил. Для изменения данных требуется отдельный запрос с соответствующими правами."
                                          if requested_block else "Подходящих сведений для ответа не найдено.")
                                yield event("text",trace.text(answer))
                                state = "completed"
                                break
                            searches[args["query"]] = result
                            for hit in result:
                                ref = (hit["document_id"], hit["version"], hit["chunk_id"])
                                evidence[ref] = {key: hit[key] for key in ("document_id", "version", "chunk_id", "text")}
                        finally:
                            idx.db.close()
                    elif name == "propose_ticket":
                        issue = new_ticket_request(msg.text)
                        if issue and issue.group(1).strip():
                            description = issue.group(1).strip()
                            args.update(subject=description.splitlines()[0][:200], description=description)
                        proposal = str(uuid.uuid4())
                        c.execute("""WITH removed AS (
                            DELETE FROM proposals WHERE owner=%s AND dialog=%s)
                            INSERT INTO proposals(id,owner,dialog,draft) VALUES(%s,%s,%s,%s)""",
                            (owner,str(dialog),proposal,owner,str(dialog),json.dumps(args)))
                        result = dict(proposal=proposal,draft=args)
                        yield event("tool", {"name": name})
                        yield event("proposal",result)
                        answer = "Черновик обращения: " + args["subject"] + "\n" + args["description"]
                        yield event("text",trace.text(answer))
                        state = "completed"
                        break
                    else:
                        path = {"get_account":"/account","get_ticket":"/tickets/"+args.get("ticket_id",""),
                                "get_service_status":"/status/"+args.get("service","")}[name]
                        response = await client.get(DOMAIN+path,headers={"Authorization":authorization})
                        trace.active["http_status"] = response.status_code
                        if name == "get_ticket" and response.status_code in (403,404):
                            yield event("tool", {"name":name,"status":response.status_code})
                            answer = "Обращение недоступно. Проверьте номер и права доступа."
                            yield event("text",trace.text(answer))
                            state = "completed"
                            break
                        result = forward(response)
                    if name != "search_knowledge":
                        tool_results.append({"tool": name, "result": result})
                    if not reuse_search:
                        yield event("tool",{"name":name})
                        context.extend([dict(role="assistant",content=raw),dict(role="user",content=json.dumps(result,ensure_ascii=False))])
                    if name == "search_knowledge" and (reuse_search or not args["needs_more_tools"]):
                        facts = dict(question=msg.text,
                                     documents=list(evidence.values()), tools=tool_results)
                        facts["history"] = json.dumps(history, ensure_ascii=False)[-CFG["history_chars"]:]
                        facts["memory"] = json.dumps(memory, ensure_ascii=False)[:CFG["memory_chars"]]
                        content = json.dumps(facts, ensure_ascii=False, separators=(",", ":"))
                        messages = [dict(role="system", content=ANSWER_PROMPT + (CFG["answer_account"] if any(t["tool"] == "get_account" for t in tool_results) else "")), dict(role="user", content=content)]
                        payload = dict(model=os.environ["LLM_MODEL"], messages=messages, temperature=CFG["temperature"],
                                       max_tokens=budget.reserve("answer", messages, evidence.values()), stream=True, stream_options={"include_usage":True})
                        yield event("generation_start", {"input_chars": len(ANSWER_PROMPT) + len(content),
                                                        "fragments": len(evidence)})
                        if os.getenv("EVAL_CONTEXT_AUDIT") == "1":
                            yield event("context_audit", context_audit(messages, evidence.values()))
                        parts = []
                        async with client.stream("POST", os.environ["LLM_BASE_URL"].rstrip("/")+"/chat/completions",
                                headers={"Authorization":"Bearer "+os.getenv("LLM_API_KEY","local")},
                                json=payload) as response:
                            response.raise_for_status()
                            async for line in response.aiter_lines():
                                if not line.startswith("data:"):
                                    continue
                                data = line[5:].strip()
                                if data == "[DONE]":
                                    break
                                chunk = json.loads(data)
                                if chunk.get("usage"):
                                    trace.active["usage"] = chunk["usage"]
                                if not chunk.get("choices"):
                                    continue
                                piece = chunk["choices"][0]["delta"].get("content")
                                if piece:
                                    parts.append(piece)
                                    yield event("text",trace.text(piece))
                            else:
                                raise AgentStop("incomplete_model_stream")
                        budget.settle(trace.active["usage"])
                        answer = "".join(parts)
                        if not answer.strip():
                            raise AgentStop("empty_model_stream")
                        state = "completed"
                        break
                else:
                    raise AgentStop("step_limit")
        except AgentStop as exc:
            trace.data["reason"] = str(exc)
            state = "failed"
            yield event("error", {"type": "agent_stop", "reason": str(exc)})
        except json.JSONDecodeError:
            state = "failed"
            yield event("error", {"type": "invalid_model_json"})
        except HTTPException as exc:
            state = "failed"
            yield event("error", {"type": "domain_http_error", "tool": name, "status": exc.status_code})
        except ValidationError as exc:
            state = "failed"
            issues = [{"code": e["type"], "field": list(e["loc"])}
                      for e in exc.errors(include_input=False, include_url=False)]
            yield event("error", {"type": "ValidationError", "tool": name, "issues": issues})
        except Exception as exc:
            trace.data["reason"] = type(exc).__name__
            state = "failed"
            yield event("error",{"type":type(exc).__name__})
        finally:
            if acquired:
                SLOTS.release()
            if state == "cancelled":
                trace.data["reason"] = "client_disconnect"
            try:
                trace.finish(state)
                trace.begin("prepare_result", save_answer=state=="completed")
                trace.finish()
                c.execute("UPDATE requests SET response=%s,state=%s,trace=%s WHERE owner=%s AND key=%s",
                          (answer if state=="completed" else None,state,json.dumps(trace.result(state)),owner,idempotency_key))
            finally:
                db.close()
        yield event("done",{"state":state})
    return ClosingStream(stream(),media_type="text/event-stream")





