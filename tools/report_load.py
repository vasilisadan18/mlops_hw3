import json
from pathlib import Path
import sys

folder= Path(sys.argv[1]).resolve()
report = folder.parent / "REPORT.md"
summary = json.loads((folder / "summary.json").read_text("utf-8"))
assert [s["concurrency"] for s in summary] == [1, 4, 8]
title = f"## Нагрузочный прогон {folder.name}"
lines= [title, "", "Candidate, локальная Qwen. По одному отдельному прогреву перед каждой серией. Пять вопросов повторяются шесть раз в независимых диалогах. Успех означает завершённую выдачу текста.", "",
         "| Параллелизм | Успешно / всего | Ошибки | Первый текст p50 / p95, с | До завершения p50 / p95, с | Запросов/с |",
         "|---:|---:|---:|---:|---:|---:|"]
def latency(q):
    return "нет текста" if not q["n"] else f"{q['p50']:.2f} / {q['p95']:.2f}"
for s in summary:
    n = s["concurrency"]
    rows = list(map(json.loads,(folder/f"requests-{n}.jsonl").read_text("utf-8").splitlines()))
    assert len(rows) == s["requests"] == 30 and sum(r["success"] for r in rows) == s["successes"]
    lines.append(f"| {n} | {s['successes']}/30 | {30-s['successes']} | {latency(s['ttft_s'])} | {latency(s['duration_s'])} | {s['requests_per_s']:.4f} |")
lines.extend(["", "Первый текст измерен только для запросов с непустым фрагментом. Длительность включает ошибки. При 30 запросах p95 чувствителен к нескольким наиболее медленным наблюдениям.",
              f"[Сводка и знаменатели]({folder.name}/summary.json). Исходные события находятся в requests-1.jsonl, requests-4.jsonl и requests-8.jsonl той же папки."])
if title not in report.read_text("utf-8-sig"):
    with report.open("a",encoding="utf-8") as out:
        out.write("\n\n"+"\n".join(lines)+"\n")
