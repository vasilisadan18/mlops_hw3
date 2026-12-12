import hashlib
import json
from collections import Counter
from pathlib import Path
from statistics import median
from tools.load_test import quantiles
R = Path("reports")
def read(p): return json.loads(p.read_text("utf-8-sig"))
groups=[]
for folder in ("eval-638f8720a8d0","eval-c66ae9dbad5f"):
    d=R/folder
    m=read(d/"manifest.json")
    assert hashlib.sha256((Path("data")/m["dataset"]).read_bytes()).hexdigest()==m["dataset_sha256"]
    for cfg in m["configs"]:
        rows=[read(d/f"{cid}-{cfg}-{a}.json") for cid in m["case_ids"] for a in (1,2)]
        msg=[s for r in rows for s in r["steps"] if s["step"]["operation"]=="message"]
        tr=[s["trace"] for s in msg if s.get("trace")]
        spans=[p for t in tr for p in t["spans"] if p["name"]=="llm"]
        known=[t for t in tr if t["prompt_tokens"] is not None and t["completion_tokens"] is not None]
        events=[s.get("events",[]) for s in msg]
        first=[next(e["seconds"] for e in es if e["event"]=="text" and e["data"].strip()) for es in events if any(e["event"]=="text" and e["data"].strip() for e in es)]
        done=[e["seconds"] for es in events for e in es if e["event"]=="done"]
        def tokens(k): return sum((p.get("usage") or {}).get(k) or 0 for p in spans)
        g=dict(folder=folder,config=cfg,attempts=len(rows),messages=len(msg),completed=sum(bool(s.get("completed")) for s in msg),runner_errors=sum("runner_error" in r for r in rows),trace_count=len(tr),known=len(known),calls=len(spans),known_calls=sum(bool(p.get("usage")) for p in spans),input=tokens("prompt_tokens"),output=tokens("completion_tokens"),ttft=quantiles(first),duration=quantiles(done),errors=dict(Counter(str(e["data"].get("reason") or e["data"].get("type")) for es in events for e in es if e["event"]=="error")),upper=sum("runner_error" not in r and len(r["steps"])==len(r["case"]["steps"]) and all(s.get("completed") and not s.get("missing_tools") for s in r["steps"] if s["step"]["operation"]=="message") for r in rows))
        groups.append(g)
load=R/"load-0e86695a6a4f"
levels=[]
for row in read(load/"summary.json"):
    n=row["concurrency"]
    rs=list(map(json.loads,(load/f"requests-{n}.jsonl").read_text("utf8").splitlines()))
    ts=read(load/f"traces-{n}.json")
    assert len(rs)==len(ts)==30 and set(ts)=={r["request_id"] for r in rs}
    known=[t for t in ts.values() if t.get("prompt_tokens") is not None and t.get("completion_tokens") is not None]
    assert len(known)==row["usage_known"] and sum(t["prompt_tokens"] for t in known)==row["known_input"] and sum(t["completion_tokens"] for t in known)==row["known_output"]
    assert sum(r["success"] for r in rs)==row["successes"]
    levels.append(dict(**row,errors=dict(Counter((r["error"] or {}).get("reason") or (r["error"] or {}).get("type") for r in rs if not r["success"])),warmup=read(load/f"warmup-{n}.json")["success"]))
result=dict(groups=groups,load=levels)
(R/"final-audit.json").write_text(json.dumps(result,ensure_ascii=False,indent=2),"utf8")
for g in groups:print(g)
for l in levels:print(l["errors"],l["warmup"])
