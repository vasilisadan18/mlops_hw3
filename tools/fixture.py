import asyncio
import json
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
app = FastAPI()
failed = False
closed=0


@app.get("/closed")
def count():
    return closed

@app.post("/v1/chat/completions")
async def complete(body: dict):
    global failed
    messages = body["messages"]
    question = json.loads(messages[1]["content"])["question"]
    usage = dict(prompt_tokens=30, completion_tokens=10)
    if question == "retry" and not failed:
        failed= True
        raise HTTPException(503)
    if body.get("stream"):
        async def chunks():
            global closed
            try:
                for piece in ("1024 ", "МиБ"):
                    yield "data: " + json.dumps(dict(choices=[dict(delta=dict(content=piece))])) + "\n\n"
                    if question == "cancel":
                        await asyncio.sleep(45)
                yield "data: " + json.dumps(dict(choices=[], usage=usage)) + "\n\ndata: [DONE]\n\n"
            finally:
                if question == "cancel":
                    closed += 1
        return StreamingResponse(chunks(), media_type="text/event-stream")
    tool, args = "search_knowledge", dict(query="Размер загружаемого файла Team")
    if question == "multi" and len(messages) == 2:
        tool, args = "get_account", {}
    if question == "draft":
        tool, args = "propose_ticket", dict(subject="test", description="test", priority="P3", service_id="search")
    if question == "foreign":
        tool, args = "get_ticket", dict(ticket_id="T200")
    command = json.dumps(dict(tool=tool, args=args))
    return dict(choices=[dict(message=dict(content=command))], usage=usage)
