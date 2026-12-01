import asyncio
import json
import os
import signal
import time

import asyncpg
import nats
from nats.js.api import RetentionPolicy, StreamConfig

NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
DB_URL = os.getenv("DATABASE_URL", "postgresql://story:story@localhost:5432/story")
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
REPLICAS = int(os.getenv("NATS_REPLICAS", "1"))
FAKE_DELAY = float(os.getenv("FAKE_DELAY", "0"))
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "0"))

STREAMS = {
    "REQUESTS": dict(subjects=["story.request"], retention=RetentionPolicy.WORK_QUEUE),
    "TASKS": dict(subjects=["story.task.*"], retention=RetentionPolicy.WORK_QUEUE),
    "EVENTS": dict(subjects=["story.committed.*"], retention=RetentionPolicy.LIMITS,
                   max_age=24 * 3600),
}


ACK_WAIT = 30
HEARTBEAT_EVERY = 10


def stop_on_sigterm() -> asyncio.Event:
    """Return an Event that is set when the process gets SIGTERM (or Ctrl+C).

    Kubernetes sends SIGTERM before killing a pod; the worker loops check this
    Event, stop fetching, finish the current message and exit.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))
    return stop


def now() -> float:
    """Wall-clock timestamp (seconds) used for per-stage timings."""
    return time.time()


async def keep_alive(msg):
    """Heartbeat for a message we are still processing.

    A live worker keeps resetting the ack timer, so a slow LLM call is NOT redelivered.
    A crashed worker stops heartbeating, so JetStream redelivers its message to another
    replica after ACK_WAIT seconds. Run as a task and cancel it when done.
    """
    while True:
        await asyncio.sleep(HEARTBEAT_EVERY)
        await msg.in_progress()


async def connect_nats():
    nc = await nats.connect(NATS_URL, name=os.getenv("HOSTNAME", "story"),
                            max_reconnect_attempts=-1)
    js = nc.jetstream()
    for name, opts in STREAMS.items():
        cfg = StreamConfig(name=name, num_replicas=REPLICAS, **opts)
        try:
            await js.add_stream(cfg)
        except Exception:
            await js.update_stream(cfg)
    return nc, js


async def connect_db():
    return await asyncpg.create_pool(DB_URL, min_size=1, max_size=5)


def dumps(obj) -> bytes:
    return json.dumps(obj).encode()


def loads(data: bytes):
    return json.loads(data.decode())


async def ask_llm(system: str, user: str, json_mode: bool = False) -> str:
    """Call OpenAI. Without an API key it returns a fake answer (for local testing).

    FAKE_DELAY adds a fixed wait to the fake answer so scaling tests behave like a slow
    LLM call (agents spend most of their time waiting, not using CPU).
    """
    if not os.getenv("OPENAI_API_KEY"):
        if FAKE_DELAY:
            await asyncio.sleep(FAKE_DELAY)
        if json_mode:
            return json.dumps({"characters": {"Fake Hero": "a placeholder character"},
                               "facts": ["a placeholder fact"]})
        return f"[fake {system.split('.')[0]}] response to: {user[-80:]}"

    from openai import AsyncOpenAI

    client = AsyncOpenAI()
    resp = await client.chat.completions.create(
        model=OPENAI_MODEL,
        messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
        response_format={"type": "json_object"} if json_mode else None,
        temperature=0.8,
    )
    return resp.choices[0].message.content


async def start_health_server(is_healthy):
    """Tiny HTTP endpoint for Kubernetes liveness/readiness probes (any path).

    Returns 200 when is_healthy() is true, otherwise 503. Disabled when HEALTH_PORT=0.
    """
    if not HEALTH_PORT:
        return

    async def handle(reader, writer):
        await reader.read(1024)
        ok = is_healthy()
        body = b"ok" if ok else b"unhealthy"
        status = b"200 OK" if ok else b"503 Service Unavailable"
        writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Length: " + str(len(body)).encode()
                     + b"\r\nConnection: close\r\n\r\n" + body)
        await writer.drain()
        writer.close()

    await asyncio.start_server(handle, "0.0.0.0", HEALTH_PORT)
