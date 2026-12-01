
import asyncio
import json
import os
import random
import uuid

import asyncpg
from nats.js.api import ConsumerConfig

from common import (ACK_WAIT, connect_db, connect_nats, dumps, keep_alive, loads, now,
                    start_health_server, stop_on_sigterm)

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "8"))
AGENT_TIMEOUT = 60
OUTBOX_EVERY = 10
WRITERS = ["plot", "character", "dialogue"]


async def read_story(db, story_id):
    row = await db.fetchrow("SELECT id, title, version, content, story_bible FROM stories WHERE id=$1", story_id)
    if not row:
        return None
    return {"id": row["id"], "title": row["title"], "version": row["version"],
            "content": row["content"], "story_bible": json.loads(row["story_bible"])}


async def find_committed(db, request_id):
    """Return the earlier result if this request_id was already committed, else None."""
    row = await db.fetchrow(
        "SELECT story_id, version, passage, agents, timings FROM story_events WHERE request_id=$1",
        request_id)
    if not row:
        return None
    return {"ok": True, "request_id": request_id, "story_id": row["story_id"],
            "version": row["version"], "passage": row["passage"], "agents": json.loads(row["agents"]),
            "timings": json.loads(row["timings"]), "attempts": 0, "duplicate": True}


async def call_agents(nc, js, roles, payload):
    """Publish one task per role and wait for every proposal (or timeout).

    Proposals come back on story.proposal.<request_id>. A fresh round id tags this
    batch, so late replies from an earlier attempt (or another replica handling the
    same request) are ignored.
    """
    round_id = uuid.uuid4().hex[:12]
    sub = await nc.subscribe(f"story.proposal.{payload['request_id']}")
    for role in roles:
        task = {**payload, "round": round_id, "task_id": f"{payload['request_id']}:{round_id}:{role}"}
        await js.publish(f"story.task.{role}", dumps(task))
    results = {}
    deadline = asyncio.get_running_loop().time() + AGENT_TIMEOUT
    try:
        while len(results) < len(roles):
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise asyncio.TimeoutError
            r = loads((await sub.next_msg(timeout=remaining)).data)
            if r.get("round") == round_id and r.get("role") in roles:
                results[r["role"]] = r
    finally:
        await sub.unsubscribe()
    return results


def merge_bible(old, new):
    """Character agent's update wins for characters; facts are appended without repeats."""
    facts = list(old.get("facts", []))
    facts += [f for f in new.get("facts", []) if f not in facts]
    return {"characters": {**old.get("characters", {}), **new.get("characters", {})}, "facts": facts}


async def commit(db, story, passage, story_bible, req, agents, timings):
    """Optimistic concurrency: UPDATE only succeeds if version is unchanged.

    Story text, Story Bible, version and the story_events row are one transaction, so
    if the request_id already exists (UniqueViolationError) everything is rolled back
    and nothing is committed twice.
    """
    async with db.acquire() as con, con.transaction():
        new_version = await con.fetchval(
            """UPDATE stories SET content = content || $3, story_bible = $4::jsonb,
                      version = version + 1, updated_at = now()
               WHERE id = $1 AND version = $2 RETURNING version""",
            story["id"], story["version"], ("\n\n" if story["content"] else "") + passage,
            json.dumps(story_bible),
        )
        if new_version is None:
            return None
        timings["committed"] = now()
        await con.execute(
            """INSERT INTO story_events(story_id, version, request_id, author, prompt, passage, agents, timings)
               VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8::jsonb)""",
            story["id"], new_version, req["request_id"], req.get("user", "anon"),
            req["prompt"], passage, json.dumps(agents), json.dumps(timings),
        )
        return new_version


async def publish_committed(js, db, update):
    """Publish story.committed.<id> to the EVENTS stream, then mark the outbox row done."""
    await js.publish(f"story.committed.{update['story_id']}", dumps(update))
    await db.execute("UPDATE story_events SET notified = true WHERE request_id = $1", update["request_id"])


async def republish_outbox(js, db):
    """Background job: publish committed events that were never announced (crash after commit).

    FOR UPDATE SKIP LOCKED lets several orchestrator replicas run this without
    publishing the same row at the same time.
    """
    while True:
        await asyncio.sleep(OUTBOX_EVERY)
        try:
            async with db.acquire() as con, con.transaction():
                rows = await con.fetch(
                    """SELECT story_id, version, request_id, passage, agents FROM story_events
                       WHERE NOT notified AND created_at < now() - interval '10 seconds'
                       ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED""")
                for r in rows:
                    update = {"ok": True, "story_id": r["story_id"], "version": r["version"],
                              "request_id": r["request_id"], "passage": r["passage"],
                              "agents": json.loads(r["agents"]), "republished": True}
                    await js.publish(f"story.committed.{r['story_id']}", dumps(update))
                    await con.execute("UPDATE story_events SET notified = true WHERE request_id = $1",
                                      r["request_id"])
                if rows:
                    print(f"outbox: republished {len(rows)} event(s)", flush=True)
        except Exception as e:
            print(f"outbox error: {e}", flush=True)


async def process(nc, js, db, req):
    story_id, request_id = req["story_id"], req["request_id"]
    timings = {"received": req.get("received"), "enqueued": req.get("enqueued"), "picked_up": now()}
    for attempt in range(1, MAX_RETRIES + 1):
        done = await find_committed(db, request_id)
        if done:
            return done

        story = await read_story(db, story_id)
        if story is None:
            return {"ok": False, "error": "story not found"}
        base = {"story": story, "story_id": story_id, "base_story_version": story["version"],
                "prompt": req["prompt"], "request_id": request_id}

        try:
            proposals = await call_agents(nc, js, WRITERS, base)
            timings["proposals_done"] = now()
            good = {r: p["output"] for r, p in proposals.items() if p.get("ok")}
            checked = (await call_agents(nc, js, ["continuity"], {**base, "proposals": good}))["continuity"]
            timings["continuity_done"] = now()
        except asyncio.TimeoutError:
            print(f"agent timeout on story {story_id}, attempt {attempt}", flush=True)
            continue
        if not checked.get("ok"):
            return {"ok": False, "error": checked.get("error")}

        story_bible = merge_bible(story["story_bible"], good.get("character", {}))
        agents = {r: p.get("agent") for r, p in {**proposals, "continuity": checked}.items()}
        try:
            version = await commit(db, story, checked["output"], story_bible, req, agents, timings)
        except asyncpg.UniqueViolationError:
            return await find_committed(db, request_id) or {"ok": False, "error": "duplicate commit"}
        if version is not None:
            update = {"ok": True, "request_id": request_id, "story_id": story_id, "version": version,
                      "passage": checked["output"], "attempts": attempt, "agents": agents,
                      "timings": timings}
            await publish_committed(js, db, update)
            return update
        print(f"conflict on story {story_id} v{story['version']}, retry {attempt}", flush=True)
        await asyncio.sleep(random.uniform(0.1, 0.5))
    return {"ok": False, "error": "too many conflicts or agent timeouts, try again"}


async def main():
    stop = stop_on_sigterm()
    nc, js = await connect_nats()
    db = await connect_db()
    await start_health_server(lambda: nc.is_connected)
    sub = await js.pull_subscribe("story.request", durable="orchestrator", stream="REQUESTS",
                                  config=ConsumerConfig(ack_wait=ACK_WAIT))
    outbox = asyncio.create_task(republish_outbox(js, db))
    running = set()
    print("orchestrator ready", flush=True)

    async def run(msg):
        req = loads(msg.data)
        heartbeat = asyncio.create_task(keep_alive(msg))
        try:
            result = await process(nc, js, db, req)
        except Exception as e:
            result = {"ok": False, "error": f"{type(e).__name__}: {e}"}
        finally:
            heartbeat.cancel()
        await nc.publish(req["reply_to"], dumps(result))
        await msg.ack()

    while not stop.is_set():
        try:
            msgs = await sub.fetch(5, timeout=5)
        except asyncio.TimeoutError:
            continue
        for m in msgs:
            t = asyncio.create_task(run(m))
            running.add(t)
            t.add_done_callback(running.discard)

    print(f"orchestrator got SIGTERM, finishing {len(running)} request(s)", flush=True)
    await asyncio.gather(*running, return_exceptions=True)
    outbox.cancel()
    await nc.close()
    await db.close()
    print("orchestrator stopped", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
