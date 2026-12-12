import argparse
import os
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import time
import uuid
import httpx

ROOT = Path(__file__).resolve().parents[1]
CASE_IDS= ("eval-01", "eval-04", "eval-06", "eval-07", "eval-08")


def request(client, case, tokens, config, index, origin):
    step = case["steps"][0]
    key = str(uuid.uuid4())
    headers = {"Authorization": "Bearer " + tokens[step["user_id"]], "Idempotency-Key": key}
    start = time.perf_counter()
    row = dict(index=index, case=case["case_id"], request_id=key, start_s=start-origin,
               http=None, config=None, ttft_s=None, error=None, state=None, events=[])
    try:
        with client.stream("POST", f"/dialogs/{uuid.uuid4()}/messages",
                           headers=headers, json={"text":step["text"]}) as response:
            row["http"] = response.status_code
            response.raise_for_status()
            event= None
            for line in response.iter_lines():
                if line.startswith("event: "):
                    event = line[7:]
                elif line.startswith("data: "):
                    elapsed = time.perf_counter()-start
                    data= json.loads(line[6:])
                    row["events"].append(dict(event=event, seconds=elapsed, data=data))
                    if event == "start":
                        row["config"] = data.get("config")
                    elif event == "text" and data.strip() and row["ttft_s"] is None:
                        row["ttft_s"] = elapsed
                    elif event == "error":
                        row["error"] = data
                    elif event == "done":
                        row["state"] = data.get("state")
    except (httpx.HTTPError, ValueError) as exc:
        row["error"] = {"type":type(exc).__name__}
    row["duration_s"]= time.perf_counter()-start
    row["success"]= (row["state"] == "completed" and row["ttft_s"] is not None
                      and row["error"] is None and row["config"] == config)
    return row


def quantiles(values):
    if not values:
        return dict(n=0, p50=None, p95=None)
    values = sorted(values)
    def quantile(q):
        pos = (len(values)-1)*q
        return values[int(pos)] + (values[math.ceil(pos)]-values[int(pos)])*(pos-int(pos))
    return dict(n=len(values), p50=quantile(.5), p95=quantile(.95))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", choices=("baseline","candidate"), default="candidate")
    parser.add_argument("--concurrency", nargs="+", type=int, choices=(1,4,8), default=[1,4,8])
    args = parser.parse_args()
    if len(set(args.concurrency)) != len(args.concurrency):
        parser.error("Duplicate concurrency level")
    path = ROOT/"data/cases_eval.jsonl"
    cases = {c["case_id"]: c for c in map(json.loads,path.read_text("utf-8").splitlines())}
    env= os.environ if os.getenv("FINAL_LOAD_URL") else dict(line.split("=",1) for line in (ROOT/".env").read_text("utf-8-sig").splitlines() if "=" in line)
    tokens= {uid:env["TOKEN_"+uid.upper()] for uid in ("alice","boris")}
    folder = ROOT/"reports"/("load-"+uuid.uuid4().hex[:12])
    folder.mkdir()
    def save(name, value):
        (folder/name).write_text(json.dumps(value,ensure_ascii=False,indent=2),"utf-8")
    save("manifest.json",dict(started=datetime.now(timezone.utc).isoformat(), config=args.config,
         image=os.getenv("FINAL_IMAGE"), levels=args.concurrency, cases=CASE_IDS, repetitions=6, warmups_per_level=1,
         dataset_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
         workload="Independent dialogs; fixed request sequence; one replacement per free worker"))
    print(folder,flush=True)
    summary=[]
    with httpx.Client(base_url=os.getenv("FINAL_LOAD_URL","http://127.0.0.1:8000"),trust_env=False,
                      timeout=httpx.Timeout(395,connect=10)) as client:
        deadline = time.monotonic() + 90
        while True:
            try:
                client.get("/openapi.json", timeout=5).raise_for_status()
                break
            except (httpx.TransportError, httpx.HTTPStatusError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(2)
        for level in args.concurrency:
            warm = request(client,cases[CASE_IDS[0]],tokens,args.config,0,time.perf_counter())
            save(f"warmup-{level}.json",warm)
            if warm["config"] != args.config:
                raise SystemExit("Warmup could not verify requested config. See warmup JSON.")
            print(f"Concurrency {level}: warmup done (success={warm['success']})",flush=True)
            rows=[]
            with (folder/f"requests-{level}.jsonl").open("x",encoding="utf-8") as output:
                start = time.perf_counter()
                with ThreadPoolExecutor(max_workers=level) as pool:
                    futures = [pool.submit(request,client,cases[cid],tokens,args.config,i,start)
                               for i,cid in enumerate(CASE_IDS*6,1)]
                    for future in as_completed(futures):
                        row = future.result()
                        output.write(json.dumps(row,ensure_ascii=False)+"\n")
                        output.flush()
                        rows.append(row)
                        print(f"{level}: {len(rows)}/30, last success={row['success']}",flush=True)
                elapsed = time.perf_counter()-start
            traces={}
            for row in rows:
                tid = next((e["data"].get("trace_id") for e in row["events"] if e["event"]=="start"), None)
                if not tid:
                    continue
                uid= cases[row["case"]]["steps"][0]["user_id"]
                try:
                    r = client.get("/traces/"+tid, headers={"Authorization":"Bearer "+tokens[uid]},timeout=10)
                    r.raise_for_status()
                    traces[row["request_id"]] = r.json()
                except (httpx.HTTPError,ValueError) as exc:
                    traces[row["request_id"]] = {"export_error":type(exc).__name__}
            save(f"traces-{level}.json",traces)
            usage = [t for t in traces.values() if t.get("prompt_tokens") is not None
                     and t.get("completion_tokens") is not None]
            good = sum(row["success"] for row in rows)
            summary.append(dict(concurrency=level,requests=len(rows),successes=good,
                usage_known=len(usage), usage_missing=len(rows)-len(usage),
                known_input=sum(t["prompt_tokens"] for t in usage),
                known_output=sum(t["completion_tokens"] for t in usage),
                success_rate=good/len(rows),wall_s=elapsed,requests_per_s=len(rows)/elapsed,
                successes_per_s=good/elapsed,ttft_s=quantiles([r["ttft_s"] for r in rows if r["ttft_s"] is not None]),
                duration_s=quantiles([r["duration_s"] for r in rows]),
                http_status=dict(Counter(str(r["http"]) for r in rows))))
            save("summary.json",summary)

if __name__ == "__main__":
    main()

