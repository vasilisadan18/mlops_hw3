import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import uuid
from contextlib import ExitStack
import httpx

ROOT = Path(__file__).resolve().parents[1]
OUT= ROOT / "reports" / "release"


def run(*args, capture=False, env=None):
    return subprocess.run(args, cwd=ROOT, env=env, text=True, check=True,
                          stdout=subprocess.PIPE if capture else None).stdout


def events(response):
    response.raise_for_status()
    for line in response.iter_lines():
        if line.startswith("event: "):
            name = line[7:]
        if line.startswith("data: "):
            yield name, json.loads(line[6:])


def check(client, env, compose):
    other = {"Authorization":"Bearer "+env["TOKEN_BORIS"]}
    traces={}

    def fetch(label, tid):
        path = "/traces/"+tid
        for _ in range(60):
            r = client.get(path)
            if r.status_code == 200:
                break
            time.sleep(.1)
        r.raise_for_status()
        assert client.get(path, headers=other).status_code == 404
        traces[label] = r.json()
        assert "PRIVATE-" not in r.text and env["TOKEN_ALICE"] not in r.text
        return traces[label]

    def request(text):
        return dict(url=f"/dialogs/{uuid.uuid4()}/messages",json={"text":text},
                    headers={"Idempotency-Key":uuid.uuid4().hex})

    def send(label, text, state="completed"):
        messages = list(events(client.post(**request(text))))
        trace = fetch(label, messages[0][1]["trace_id"])
        assert messages[-1] == ("done", {"state":state}) and trace["state"] == state, messages
        return messages

    for label in ("ordinary","multi","retry"):
        assert "".join(v for k,v in send(label,label) if k=="text") == "1024 МиБ"
    assert [s["name"] for s in traces["multi"]["spans"] if s["name"].startswith(("get_", "search"))] == ["get_account","search_knowledge"]
    assert [s["http_status"] for s in traces["retry"]["spans"] if s.get("phase")=="plan"] == [503,200]
    with ExitStack() as stack:
        ids = []
        readers = []
        for _ in range(2):
            stream = stack.enter_context(client.stream("POST", **request("cancel")))
            readers.append(events(stream))
            for k,v in readers[-1]:
                if k=="start":
                    ids.append(v["trace_id"])
                if k=="text":
                    break
            assert k=="text"
        send("overload","ordinary","failed")
        assert traces["overload"]["reason"] == "parallel_limit"
    for i, tid in enumerate(ids):
        assert fetch("cancel"+str(i),tid)["state"]=="cancelled"
    closed = compose("exec","-T","evalagent","python","-c",
                     "import httpx;print(httpx.get('http://fixture:8000/closed').json())", capture=True)
    assert int(closed)==2
    send("foreign","foreign")
    assert any(s.get("http_status")==404 for s in traces["foreign"]["spans"])
    fact = "/memory/"+str(uuid.uuid4())
    client.put(fact,json={"text":"формат PRIVATE-table"}).raise_for_status()
    assert "PRIVATE-table" in str(send("recall","Напомни формат"))
    assert not client.delete(fact,headers=other).json()["deleted"]
    assert client.delete(fact).json()["deleted"]
    assert "PRIVATE-table" not in str(send("forgot","Напомни формат"))
    def tickets():
        return int(compose("exec","-T","evaldomain","python","-c",
            "import sqlite3;print(sqlite3.connect('/tmp/eval.db').execute('SELECT count(*) FROM tickets').fetchone()[0])",capture=True))
    before = tickets()
    proposal = dict(send("draft","draft"))["proposal"]["proposal"]
    path = "/confirm/"+proposal
    assert client.post(path, headers=other).status_code==404 and tickets()==before
    first = client.post(path)
    first.raise_for_status()
    assert first.json()["ticket_id"] == client.post(path).json()["ticket_id"] and tickets()==before+1
    return traces


def main():
    if not __debug__:
        raise RuntimeError("Run without -O")
    OUT.mkdir(parents=True,exist_ok=True)
    project = "nd-check-"+uuid.uuid4().hex[:12]
    image = "nimbusdesk-check:local"
    run("docker","build","-t",image,".")
    run("docker","run","--rm",image,"python","-m","pytest","-q")
    env = dict(os.environ,EVAL_IMAGE=image,AGENT_CONFIG="candidate",EVAL_FAULT="lost_write_response_once")
    for key in ("POSTGRES_PASSWORD","TOKEN_ALICE","TOKEN_ANTON","TOKEN_OLGA","TOKEN_BORIS"):
        env[key]=secrets.token_hex(24)

    def compose(*args, capture=False):
        return run("docker","compose","-p",project,"-f","compose.check.yaml",*args,env=env,capture=capture)

    try:
        compose("up","-d","--wait","--pull","missing")
        port = compose("port","evalagent","8000",capture=True).strip().split(":")[-1]
        with httpx.Client(base_url="http://127.0.0.1:"+port,timeout=15,trust_env=False,
                          headers={"Authorization":"Bearer "+env["TOKEN_ALICE"]}) as client:
            traces = check(client,env,compose)
    finally:
        compose("down","-v")
    run(sys.executable,"tools/verify_rollback.py",env=dict(os.environ,CHECK_IMAGE=image))
    for label,trace in traces.items():
        (OUT/(label+".json")).write_text(json.dumps(trace,ensure_ascii=False,indent=2),"utf8")
    print("PASS offline contracts and rollback. Real-model release decision is separate.")


if __name__=="__main__":
    main()
