import time
import uuid


class Trace:
    def __init__(self, config):
        self.started= time.perf_counter()
        self.active= None
        self.data = dict(id=str(uuid.uuid4()), config=config, spans=[], ttft_ms=None,
                         cost=None, cost_reason="Local Ollama, no monetary rate configured")

    def elapsed(self):
        return round((time.perf_counter()-self.started)*1000, 3)

    def finish(self, status="completed"):
        if self.active is not None:
            self.active.update(status=status, duration_ms=round(self.elapsed()-self.active["start_ms"],3))
            self.active = None

    def begin(self, name, **details):
        self.finish()
        self.active = dict(name=name, start_ms=self.elapsed(), **details)
        self.data["spans"].append(self.active)

    def model(self, model, phase, limit, messages):
        self.begin("llm", model=model, phase=phase, temperature=0, max_tokens=limit,
                   input_chars=sum(len(m["content"]) for m in messages),
                   usage=None, first_fragment_ms=None, retry=0)

    def text(self, value):
        if value.strip() and self.data["ttft_ms"] is None:
            self.data["ttft_ms"]= self.elapsed()
            if self.active and self.active.get("phase") == "answer":
                self.active["first_fragment_ms"]= self.elapsed()-self.active["start_ms"]
        self.data["output_chars"] = self.data.get("output_chars",0)+len(value)
        return value

    def result(self, state):
        self.finish(state)
        calls = [s for s in self.data["spans"] if s["name"]=="llm"]
        totals={}
        for field in ("prompt_tokens","completion_tokens"):
            values = [(s["usage"] or {}).get(field) for s in calls]
            totals[field] = None if None in values else sum(values)
        self.data.update(state=state, duration_ms=self.elapsed(), calls=len(calls), **totals)
        return self.data
