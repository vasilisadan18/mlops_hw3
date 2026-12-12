import argparse
import json
from pathlib import Path

def show(trace):
    print(trace["id"], trace["config"], trace["state"])
    print("Elapsed (ms):", trace["duration_ms"], "First text (ms):", trace["ttft_ms"])
    print("Calls:", trace["calls"], "Input:", trace["prompt_tokens"], "Output:", trace["completion_tokens"])
    print(f"{'Start ms':>10} {'Elapsed ms':>12}  {'Stage':<28} Status")
    for span in trace["spans"]:
        label = " ".join([span["name"], span.get("phase", "")])
        print(f"{span['start_ms']:10.1f} {span['duration_ms']:12.1f}  {label:<28} {span['status']}")
        for hit in span.get("hits", []):
            print("  ", hit["document_id"], "v", hit["version"], "score", hit["score"])
        if span.get("usage"):
            print("  ", span["usage"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    result = json.loads(parser.parse_args().file.read_text("utf-8-sig"))
    traces = [s["trace"] for s in result.get("steps", []) if "trace" in s]
    if "spans" in result:
        traces.append(result)
    if not traces:
        parser.error("No server trace in this file")
    for trace in traces:
        show(trace)
