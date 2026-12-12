import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import uuid
import httpx
ROOT = Path(__file__).resolve().parents[1]

def run(*args, capture=False, env=None):
    result = subprocess.run(args, cwd=ROOT, check=True, env=env, text=True,
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout.strip() if capture else None

def collect_message(client, dialog, step, token, result, config):
    headers = {"Authorization": "Bearer " + token, "Idempotency-Key": str(uuid.uuid4())}
    start = time.perf_counter()
    result["events"] = []
    with client.stream("POST", f"/dialogs/{dialog}/messages", headers=headers, json={"text":step["text"]}) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if line.startswith("event: "):
                event = line[7:]
            elif line.startswith("data: "):
                data = json.loads(line[6:])
                result["events"].append(dict(event=event, seconds=round(time.perf_counter()-start,3), data=data))
                if event == "start" and data.get("config") != config:
                    raise RuntimeError("Agent configuration mismatch")
    events = result["events"]
    trace_id = next((e["data"].get("trace_id") for e in events if e["event"] == "start"), None)
    if trace_id:
        trace_response = client.get(f"/traces/{trace_id}", headers=headers)
        trace_response.raise_for_status()
        result["trace"] = trace_response.json()
    result["answer"] = "".join(e["data"] for e in events if e["event"] == "text")
    result["completed"] = bool(events and events[-1]["event"] == "done" and events[-1]["data"].get("state") == "completed")
    used = {e["data"]["name"] for e in events if e["event"] == "tool"}
    result["missing_tools"] = sorted(set(step.get("required_tools", [])) - used)

def execute(case, config, env, record):
    project = "nd-eval-" + uuid.uuid4().hex[:14]
    command = ["docker","compose","-p",project,"-f","compose.eval.yaml"]
    def compose(*args, capture=False):
        return run(*command,*args, env=env, capture=capture)
    namespace= uuid.uuid4()
    proposals={}
    try:
        compose("up","-d","--wait")
        probe = """import os,httpx
url = os.environ["LLM_BASE_URL"].rstrip("/") + "/models"
r = httpx.get(url, timeout=10)
r.raise_for_status()
if os.environ["LLM_MODEL"] not in {m["id"] for m in r.json()["data"]}:
    raise SystemExit("Configured model is absent from Ollama")
"""
        compose("exec","-T","evalagent","python","-c",probe)
        port = compose("port","evalagent","8000",capture=True).split(":")[-1]
        with httpx.Client(base_url="http://127.0.0.1:"+port, timeout=385, trust_env=False) as client:
            for step in case["steps"]:
                op = step["operation"]
                user = step["user_id"]
                token = env["TOKEN_"+user.upper()]
                headers = {"Authorization":"Bearer "+token}
                key = (user, step["session"])
                dialog = uuid.uuid5(namespace,repr(key))
                result = dict(step=step)
                record["steps"].append(result)
                if op == "restart_application":
                    compose("restart","evalagent")
                    compose("up","-d","--wait")
                    port = compose("port","evalagent","8000",capture=True).split(":")[-1]
                    client.base_url = "http://127.0.0.1:"+port
                    deadline = time.monotonic()+30
                    while True:
                        try:
                            client.get("/openapi.json",timeout=3).raise_for_status()
                            break
                        except httpx.TransportError:
                            if time.monotonic() >= deadline:
                                raise
                            time.sleep(1)
                elif op == "message":
                    collect_message(client,dialog,step,token,result,config)
                    for event in result["events"]:
                        if event["event"] == "stale_memory_rejected":
                            record["fault_injected"] = True
                        if event["event"] == "proposal":
                            proposals[key,"latest"] = event["data"]["proposal"]
                elif op in ("remember","update_memory","delete_memory"):
                    fact = uuid.uuid5(namespace,user+"/"+step["memory_key"])
                    if op == "delete_memory":
                        response = client.delete(f"/memory/{fact}",headers=headers)
                    else:
                        response = client.put(f"/memory/{fact}",headers=headers,json={"text":step["value"]})
                    response.raise_for_status()
                    result["response"] = response.json()
                elif op == "capture_proposal":
                    if (key,"latest") in proposals:
                        proposals[key,step["save_as"]] = proposals[key,"latest"]
                    else:
                        result["error"] = "proposal_missing"
                elif op in ("confirm_proposal","repeat_confirmation"):
                    proposal_key = (step.get("proposal_owner", user), step["session"])
                    proposal = proposals.get((proposal_key,step["proposal"]))
                    if proposal is None:
                        result["error"] = "proposal_missing"
                        continue
                    response = client.post(f"/confirm/{proposal}",headers=dict(headers, **{"Idempotency-Key":step["idempotency_key"]}))
                    result.update(status=response.status_code,response=response.json())
                else:
                    raise ValueError("Unknown operation "+op)
        snapshot = """import sqlite3,pathlib,json
p=pathlib.Path('/tmp/eval.db')
rows=sqlite3.connect(p).execute('select body from tickets where key is not null').fetchall() if p.exists() else []
print(json.dumps([json.loads(row[0]) for row in rows]))"""
        record["new_tickets"] = json.loads(compose("exec","-T","evaldomain","python","-c",snapshot,capture=True))
        if case.get("required_retrieved_documents"):
            count = compose("exec","-T","evaldb","psql","-U","postgres","-Atc",
                            "SELECT count(*) FROM memory",capture=True)
            record["memory_rows_after"] = int(count)
        if env.get("EVAL_FAULT") == "lost_write_response_once":
            marker= "from pathlib import Path; p=Path('/tmp/eval.lost-response'); print(p.read_text() if p.exists() else '')"
            ticket= compose("exec","-T","evaldomain","python","-c",marker,capture=True)
            record.update(fault_injected=bool(ticket), interrupted_ticket_id=ticket or None)
    finally:
        compose("down","-v")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list",action="store_true")
    parser.add_argument("--config",choices=["baseline","candidate"])
    parser.add_argument("--case", action="append", dest="selected", help="Run only this case ID (repeatable)")
    parser.add_argument("--dataset", choices=("eval","custom"), default="eval")
    args = parser.parse_args()
    dataset= ROOT/f"data/cases_{args.dataset}.jsonl"
    cases = list(map(json.loads,dataset.read_text("utf-8").splitlines()))
    if args.selected:
        unknown = set(args.selected) - {c["case_id"] for c in cases}
        if unknown:
            parser.error("Unknown case IDs: " + ", ".join(sorted(unknown)))
        cases = [c for c in cases if c["case_id"] in args.selected]
    configs = [args.config] if args.config else ["baseline","candidate"]
    if args.list:
        print(f"{len(cases)} cases x {len(configs)} configs x 2 attempts = {len(cases)*len(configs)*2}")
        return
    env = os.environ.copy()
    for key in ["POSTGRES_PASSWORD","TOKEN_ALICE","TOKEN_ANTON","TOKEN_OLGA","TOKEN_BORIS"]:
        env[key] = secrets.token_hex(24)
    run("docker","compose","-p","nimbusdesk-hw3","-f","compose.yaml","-f","compose.local.yaml",
        "up","-d","--wait","ollama", env=env)
    image = os.getenv("FINAL_IMAGE")
    if not image:
        image = "nimbusdesk-eval:"+uuid.uuid4().hex
        run("docker","build","-t",image,".")
    env["EVAL_IMAGE"] = image
    target = ROOT/"reports"/("eval-"+uuid.uuid4().hex[:12])
    target.mkdir()
    manifest = dict(image=run("docker","image","inspect",image,"--format","{{.Id}}",capture=True),
                    dataset=dataset.name, dataset_sha256=hashlib.sha256(dataset.read_bytes()).hexdigest(),
                    model="qwen2.5:3b",temperature=0,configs=configs,attempts=2,case_ids=[c["case_id"] for c in cases])
    (target/"manifest.json").write_text(json.dumps(manifest,indent=2),"utf-8")
    print(target,flush=True)
    for case in cases:
        for attempt in (1,2):
            for config in (configs if attempt==1 else configs[::-1]):
                env["EVAL_FAULT"] = (case.get("fault") or {}).get("type", "")
                env["AGENT_CONFIG"] = config
                stem = f"{case['case_id']}-{config}-{attempt}"
                record = dict(case=case,config=config,attempt=attempt,steps=[],fault_injected=False,grade="pending_review")
                print(stem,flush=True)
                try:
                    execute(case,config,env,record)
                except (subprocess.SubprocessError,httpx.HTTPError,KeyError,ValueError,RuntimeError) as exc:
                    record["runner_error"] = str(exc)
                    if isinstance(exc,subprocess.SubprocessError):
                        raise
                finally:
                    (target/(stem+".json")).write_text(json.dumps(record,ensure_ascii=False,indent=2),"utf-8")

if __name__ == "__main__":
    main()


