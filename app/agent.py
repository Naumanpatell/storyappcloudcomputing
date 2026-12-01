
import asyncio
import json
import os

from nats.js.api import ConsumerConfig

from common import (ACK_WAIT, ask_llm, connect_nats, dumps, keep_alive, loads, now,
                    start_health_server, stop_on_sigterm)

ROLE = os.getenv("ROLE", "plot")

PROMPTS = {
    "plot": "Plot agent. You decide what happens next in the story. "
    "Write 2-4 sentences of plot events that follow on logically. No dialogue.",
    "character": "Character agent. You maintain the Story Bible. "
    'Return JSON: {"characters": {name: one-line description}, "facts": [short key facts about places and events]} '
    "including existing entries and any new ones the next scene needs.",
    "dialogue": "Dialogue agent. Write 2-4 lines of dialogue for the next scene, "
    "using only characters that fit the story so far.",
    "continuity": "Continuity agent. Check the plot, character and dialogue proposals against the "
    "story so far and the Story Bible. Remove or fix anything that contradicts them, then merge "
    "the proposals into ONE coherent passage (max 150 words) that continues the story. "
    "Output only the passage.",
}


def build_prompt(job: dict) -> str:
    s = job["story"]
    text = f"Story so far (version {s['version']}):\n{s['content'][-3000:] or '(empty)'}\n\n"
    text += f"Story Bible: {json.dumps(s['story_bible'])}\n\nUser request: {job['prompt']}\n"
    if ROLE == "continuity":
        text += f"\nProposals:\n{json.dumps(job['proposals'], indent=1)}"
    return text


async def handle(nc, msg):
    picked_up = now()
    job = loads(msg.data)
    print(f"{ROLE} picked {job['task_id']} delivery={msg.metadata.num_delivered}", flush=True)
    result = {"role": ROLE, "task_id": job["task_id"], "request_id": job["request_id"],
              "round": job["round"], "base_story_version": job["base_story_version"],
              "agent": os.getenv("HOSTNAME", "local"), "picked_up": picked_up}
    heartbeat = asyncio.create_task(keep_alive(msg))
    try:
        out = await ask_llm(PROMPTS[ROLE], build_prompt(job), json_mode=(ROLE == "character"))
        if ROLE == "character":
            bible = json.loads(out)
            out = {"characters": bible.get("characters", {}), "facts": bible.get("facts", [])}
        result.update(ok=True, output=out)
    except Exception as e:
        result.update(ok=False, error=str(e))
    finally:
        heartbeat.cancel()
    result["finished"] = now()
    await nc.publish(f"story.proposal.{job['request_id']}", dumps(result))
    await msg.ack()


async def main():
    stop = stop_on_sigterm()
    nc, js = await connect_nats()
    await start_health_server(lambda: nc.is_connected)
    sub = await js.pull_subscribe(f"story.task.{ROLE}", durable=f"agent-{ROLE}", stream="TASKS",
                                  config=ConsumerConfig(ack_wait=ACK_WAIT))
    print(f"agent {ROLE} ready", flush=True)
    while not stop.is_set():
        try:
            msgs = await sub.fetch(1, timeout=5)
        except asyncio.TimeoutError:
            continue
        for m in msgs:
            await handle(nc, m)
    print(f"agent {ROLE} got SIGTERM, current task finished, closing", flush=True)
    await nc.close()


if __name__ == "__main__":
    asyncio.run(main())
