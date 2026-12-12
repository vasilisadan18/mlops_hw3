from evaluate import run, ROOT
import os
import secrets
import sys
import uuid

if __name__ == "__main__":
    tag = "nimbusdesk-final:"+uuid.uuid4().hex
    run("docker","build","-t",tag,".")
    env = dict(os.environ, FINAL_IMAGE=tag, EVAL_IMAGE=tag, AGENT_CONFIG="candidate", EVAL_FAULT="")
    for key in ("POSTGRES_PASSWORD","TOKEN_ALICE","TOKEN_ANTON","TOKEN_BORIS","TOKEN_OLGA"):
        env[key] = secrets.token_hex(24)
    for dataset in ("eval","custom"):
        run(sys.executable,"-u","tools/evaluate.py","--dataset",dataset,env=env)
    compose = ["docker","compose","-p","nd-load-"+uuid.uuid4().hex[:12],"-f","compose.eval.yaml"]
    try:
        run(*compose,"up","-d","--wait","--no-build",env=env)
        port = run(*compose,"port","evalagent","8000",env=env,capture=True).split(":")[-1]
        env["FINAL_LOAD_URL"] = "http://127.0.0.1:"+port
        run(sys.executable,"-u","tools/load_test.py","--config","candidate","--concurrency","1","4","8",env=env)
    finally:
        run(*compose,"down","-v",env=env)
