import argparse
import json
import time
import uuid
from pathlib import Path
import httpx

root= Path(__file__).resolve().parents[1]
env= dict(line.split("=", 1) for line in (root / ".env").read_text().splitlines() if "=" in line)
parser = argparse.ArgumentParser()
parser.add_argument("--split", choices=("dev", "eval"), default="dev")
args = parser.parse_args()
case = json.loads((root / f"data/cases_{args.split}.jsonl").read_text("utf-8").splitlines()[0])
question = case["steps"][0]["text"]
key =str(uuid.uuid4())
start = time.perf_counter()
events=[]
with httpx.stream("POST", f"http://127.0.0.1:8000/dialogs/{uuid.uuid4()}/messages",
                  headers={"Authorization":"Bearer "+env["TOKEN_ALICE"], "Idempotency-Key":key},
                  json={"text":question}, timeout=255) as r:
    r.raise_for_status()
    for line in r.iter_lines():
        if line.startswith("event: "):
            name= line[7:]
        if line.startswith("data: "):
            events.append(dict(event=name, seconds=round(time.perf_counter()-start,3), data=json.loads(line[6:])))
record = dict(case=case["case_id"],request_id=key,question=question,events=events)
out = root / "reports" / f"live-{key}.json"
out.write_text(json.dumps(record,ensure_ascii=False,indent=2),"utf-8")
print(out.name, events)


