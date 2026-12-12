import subprocess
from start import ROOT

probe = """
import os
import time
import httpx

base= os.environ['LLM_BASE_URL'].removesuffix('/v1')
model = os.environ['LLM_MODEL']
with httpx.Client(timeout=300, trust_env=False) as client:
    started = time.monotonic()
    warm = client.post(base + '/api/generate', json={'model': model, 'prompt': '', 'stream': False, 'keep_alive': '30m'})
    warm.raise_for_status()
    print(f'Model loaded in {time.monotonic()-started:.1f}s', flush=True)
    started = time.monotonic()
    result = client.post(base + '/v1/chat/completions', json={'model': model,
        'messages': [{'role': 'user', 'content': 'Reply with OK'}], 'max_tokens': 8, 'temperature': 0})
    print(f'Completion HTTP {result.status_code} in {time.monotonic()-started:.1f}s', flush=True)
    print(result.text[:1200], flush=True)
    result.raise_for_status()
    if not result.json()['choices'][0]['message']['content'].strip():
        raise RuntimeError('Empty completion')
"""
if __name__ == "__main__":
    subprocess.run(["docker", "compose", "-f", "compose.yaml", "-f", "compose.local.yaml",
                    "exec", "-T", "agent", "python", "-c", probe], cwd=ROOT, check=True)
