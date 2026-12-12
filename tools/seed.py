from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "-f", "compose.yaml", "-f", "compose.local.yaml"]


def main():
    subprocess.run(COMPOSE + ["exec", "-T", "domain", "python", "-c",
        "from contextlib import closing; from domain import database; "
        "seed = database(); db = next(seed); "
        "print('tickets:', db.execute('SELECT count(*) FROM tickets').fetchone()[0]); seed.close()"],
        cwd=ROOT, check=True)
    subprocess.run(COMPOSE + ["exec", "-T", "agent", "python", "-c",
        "from agent import INDEX; from retrieval import Index, read_lines; "
        "idx = Index(INDEX); idx.seed(read_lines('data/knowledge.jsonl')); "
        "print('chunks:', idx.db.execute('SELECT count(*) FROM chunks').fetchone()[0]); idx.db.close()"],
        cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
