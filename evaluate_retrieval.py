import json
from pathlib import Path
from retrieval import Index, read_lines

state = json.loads(Path("data/service_state.json").read_text("utf-8"))
users = {p["user_id"]: p for p in state["identities"]}
idx= Index(":memory:")
idx.seed(read_lines("data/knowledge.jsonl"))
for split in ("dev", "eval"):
    rows=[]
    for case in read_lines(f"data/cases_{split}.jsonl"):
        for n, step in enumerate(case["steps"], 1):
            expected = step.get("expected_sources")
            if not expected or not step.get("text"):
                continue
            hits = idx.search(step["text"], users[step["user_id"]])
            actual= [h["document_id"] for h in hits]
            rows.append(dict(case=case["case_id"], step=n, expected=expected, retrieved=actual,
                             hit=bool(set(expected) & set(actual)), all_found=set(expected)<=set(actual)))
    Path(f"reports/retrieval_{split}.json").write_text(json.dumps(rows, ensure_ascii=False, indent=2), "utf-8")
    print(split, sum(r["hit"] for r in rows), "/", len(rows))
