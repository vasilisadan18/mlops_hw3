import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import uuid

import httpx

ROOT = Path(__file__).resolve().parents[1]
def main():
    image = os.environ.get("CHECK_IMAGE")
    if not image:
        image = "nimbusdesk-check:local"
        subprocess.run(["docker","build","-t",image,"."],cwd=ROOT,check=True)
    image_id = subprocess.check_output(["docker","image","inspect","--format","{{.Id}}",image],text=True).strip()
    env = dict(os.environ,EVAL_IMAGE=image,AGENT_CONFIG="baseline",EVAL_FAULT="")
    for key in ("POSTGRES_PASSWORD","TOKEN_ALICE","TOKEN_ANTON","TOKEN_OLGA","TOKEN_BORIS"):
        env[key]=secrets.token_hex(24)
    compose = ["docker","compose","-p","nd-rollback-"+uuid.uuid4().hex[:12],"-f","compose.check.yaml"]
    def command(*args, capture=False):
        return subprocess.run(compose+list(args),cwd=ROOT,env=env,check=True,text=True,
                              stdout=subprocess.PIPE if capture else None).stdout
    dialog=uuid.uuid4()
    fact = uuid.uuid4()
    preference = f"формат ответа — таблица {fact.hex}"
    prompt={"text":f"Напомни формат {fact.hex}"}
    installed = False
    record=dict(dialog=str(dialog),image=image_id,steps=[])
    (ROOT/"reports").mkdir(exist_ok=True)
    out=ROOT/"reports"/f"rollback-{dialog}.json"
    first_answer=None
    try:
        base_url = None
        for index,config in enumerate(("baseline","candidate","baseline")):
            env["AGENT_CONFIG"] = config
            command("up","-d","--no-build","--pull","missing","--wait","evalagent")
            port = command("port","evalagent","8000",capture=True).strip().split(":")[-1]
            base_url = "http://127.0.0.1:"+port
            with httpx.Client(base_url=base_url,timeout=390,trust_env=False,
                              headers={"Authorization":"Bearer "+env["TOKEN_ALICE"]}) as client:
                if index == 0:
                    client.put(f"/memory/{fact}",json={"text":preference}).raise_for_status()
                    installed = True
                def send(key):
                    response=client.post(f"/dialogs/{dialog}/messages",json=prompt,headers={"Idempotency-Key":key})
                    response.raise_for_status()
                    events=[]
                    for line in response.iter_lines():
                        if line.startswith("event: "):
                            name=line[7:]
                        elif line.startswith("data: "):
                            events.append(dict(event=name,data=json.loads(line[6:])))
                    return events
                key=str(dialog)+"-"+str(index)
                events=send(key)
                entry=dict(config=config,events=events)
                record["steps"].append(entry)
                if not any(e["event"]=="start" and e["data"].get("config")==config for e in events):
                    raise RuntimeError("Active configuration mismatch")
                if not events or events[-1]["data"].get("state")!="completed":
                    raise RuntimeError("Message did not complete")
                if index==0:
                    first_answer="".join(e["data"] for e in events if e["event"]=="text")
                    if preference not in first_answer:
                        raise RuntimeError("Baseline did not recall the test preference")
                else:
                    replay=send(str(dialog)+"-0")
                    entry["replayed_original"]=("".join(e["data"] for e in replay if e["event"]=="text")==first_answer
                                                and [e["event"] for e in replay]==["text","done"])
                    if not entry["replayed_original"]:
                        raise RuntimeError("Original message replay failed")
        record["passed"]=True
    finally:
        if installed:
            try:
                httpx.delete(f"{base_url}/memory/{fact}",
                             headers={"Authorization":"Bearer "+env["TOKEN_ALICE"]},timeout=10).raise_for_status()
            except httpx.HTTPError as exc:
                record["test_memory_cleanup_error"] = str(exc)
        out.write_text(json.dumps(record,ensure_ascii=False,indent=2),"utf-8")
        print(out,flush=True)
        command("down","-v")


if __name__=="__main__":
    main()
