import argparse
from pathlib import Path
import secrets
import subprocess
ROOT = Path(__file__).resolve().parents[1]

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--local", action="store_true", help="Run Qwen through Ollama on CPU")
    args = parser.parse_args()
    path = ROOT / ".env"
    try:
        with path.open("x", encoding="utf-8") as target:
            for name in ("POSTGRES_PASSWORD", "TOKEN_ALICE", "TOKEN_ANTON", "TOKEN_OLGA", "TOKEN_BORIS"):
                target.write(f"{name}={secrets.token_hex(32)}\n")
            target.write("LLM_BASE_URL=\nLLM_MODEL=\nLLM_API_KEY=\n")
    except FileExistsError:
        pass
    compose = ["docker", "compose", "-f", "compose.yaml"]
    if args.local:
        compose.extend(["-f", "compose.local.yaml"])
        subprocess.run(compose + ["up", "-d", "--wait", "ollama"], cwd=ROOT, check=True)
        subprocess.run(compose + ["exec", "-T", "ollama", "ollama", "pull", "qwen2.5:3b"], cwd=ROOT, check=True)
    subprocess.run(compose + ["up", "--build", "--detach", "--wait"], cwd=ROOT, check=True)
    print("NimbusDesk API: http://localhost:8000/docs")


if __name__ == "__main__":
    main()

