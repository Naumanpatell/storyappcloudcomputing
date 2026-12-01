
import asyncio
import json
import os
import uuid
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

from common import connect_db, connect_nats, dumps, loads, now

app = FastAPI(title="Multi-agent storytelling")
state = {}
INDEX = os.path.join(os.path.dirname(__file__), "static", "index.html")


class NewStory(BaseModel):
    title: str
    opening: str = ""


class Continue(BaseModel):
    prompt: str
    user: str = "anon"
    request_id: Optional[str] = None


@app.on_event("startup")
async def startup():
    state["nc"], state["js"] = await connect_nats()
    state["db"] = await connect_db()


@app.get("/health")
async def health():
    await state["db"].fetchval("SELECT 1")
    return {"ok": state["nc"].is_connected}


@app.get("/", include_in_schema=False)
async def index():
    """The one-page React frontend."""
    return FileResponse(INDEX)


@app.get("/stories")
async def list_stories():
    rows = await state["db"].fetch(
        """SELECT id, title, version, updated_at, left(content, 160) AS excerpt
           FROM stories ORDER BY updated_at DESC LIMIT 50""")
    return [dict(r) for r in rows]


@app.get("/stories/{sid}/events")
async def story_events(sid: int):
    """Who prompted each passage, so the reader can show margin notes."""
    rows = await state["db"].fetch(
        """SELECT version, author, prompt, passage, created_at
           FROM story_events WHERE story_id=$1 ORDER BY version""", sid)
    return [dict(r) for r in rows]


@app.post("/stories")
async def create_story(body: NewStory):
    sid = await state["db"].fetchval(
        "INSERT INTO stories(title, content) VALUES($1,$2) RETURNING id", body.title, body.opening)
    return {"id": sid, "version": 0}


@app.get("/stories/{sid}")
async def get_story(sid: int):
    """New users always get the latest committed state from the database."""
    row = await state["db"].fetchrow("SELECT * FROM stories WHERE id=$1", sid)
    if not row:
        raise HTTPException(404)
    return {**dict(row), "story_bible": json.loads(row["story_bible"])}


@app.post("/stories/{sid}/continue")
async def continue_story(sid: int, body: Continue):
    received = now()
    nc, js = state["nc"], state["js"]
    request_id = body.request_id or uuid.uuid4().hex
    reply_to = f"done.{uuid.uuid4().hex}"
    sub = await nc.subscribe(reply_to)
    await js.publish("story.request", dumps({"story_id": sid, "prompt": body.prompt, "user": body.user,
                                             "request_id": request_id, "reply_to": reply_to,
                                             "received": received, "enqueued": now()}))
    try:
        msg = await sub.next_msg(timeout=180)
    except asyncio.TimeoutError:
        raise HTTPException(504, "story agents timed out")
    finally:
        await sub.unsubscribe()
    result = loads(msg.data)
    if not result.get("ok"):
        raise HTTPException(409, result.get("error"))
    if result.get("timings") is not None:
        result["timings"]["responded"] = now()
    return result


@app.get("/stories/{sid}/live")
async def live(sid: int):
    """Stream every committed update for this story to the browser."""
    sub = await state["nc"].subscribe(f"story.committed.{sid}")

    async def events():
        try:
            while True:
                try:
                    msg = await sub.next_msg(timeout=15)
                    yield f"data: {msg.data.decode()}\n\n"
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            await sub.unsubscribe()

    return StreamingResponse(events(), media_type="text/event-stream")
