"""Evidence tests (needs: pip install httpx).

1. Concurrency: N users continue the SAME story at once.
   Expect: every request succeeds, versions are 1..N with no gaps or duplicates,
   and some requests needed >1 attempt (conflicts were detected and resolved).
2. Idempotency: the same request_id is sent twice at once, then once more.
   Expect: all three calls return the same version and only ONE version is committed.

    python test_concurrent.py http://localhost:8000 5
"""
import asyncio
import sys
import time
import uuid

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
N = int(sys.argv[2]) if len(sys.argv) > 2 else 5


async def new_story(c, title):
    r = await c.post("/stories", json={"title": title, "opening": "A storm hit the harbour."})
    return r.json()["id"]


async def concurrency_test(c):
    sid = await new_story(c, "Concurrency test")
    t0 = time.time()

    async def one(i):
        s = time.time()
        r = await c.post(f"/stories/{sid}/continue", json={"prompt": f"user {i} idea", "user": f"user{i}"})
        try:
            body = r.json()
        except ValueError:
            body = {"error": r.text}
        return r.status_code, body, time.time() - s

    results = await asyncio.gather(*(one(i) for i in range(N)))
    total = time.time() - t0

    for code, body, dt in results:
        print(code, f"v{body.get('version')}", f"attempts={body.get('attempts')}", f"{dt:.1f}s", body.get("agents", ""))
        if code != 200:
            print("  error:", body)
    story = (await c.get(f"/stories/{sid}")).json()
    versions = sorted(b.get("version") for code, b, _ in results if code == 200)
    print(f"\nfinal version {story['version']}, committed versions {versions}")
    print(f"story bible: {story['story_bible']}")
    print(f"total {total:.1f}s, throughput {len(versions) / total:.2f} req/s")
    assert versions == list(range(1, N + 1)), "lost or duplicate update!"
    assert story["version"] == N
    print("PASS: no lost updates\n")


async def duplicate_test(c):
    sid = await new_story(c, "Duplicate test")
    body = {"prompt": "the same idea", "user": "dup", "request_id": uuid.uuid4().hex}

    first = await asyncio.gather(*(c.post(f"/stories/{sid}/continue", json=body) for _ in range(2)))
    late = await c.post(f"/stories/{sid}/continue", json=body)
    responses = [*first, late]

    for r in responses:
        print(r.status_code, f"v{r.json().get('version')}", f"duplicate={r.json().get('duplicate', False)}")
        if r.status_code != 200:
            print("  error:", r.text)
    story = (await c.get(f"/stories/{sid}")).json()
    print(f"final version {story['version']}")
    assert all(r.status_code == 200 for r in responses), "a duplicate request failed"
    assert {r.json()["version"] for r in responses} == {1}, "duplicate got a different version"
    assert story["version"] == 1, "request_id was committed more than once!"
    print("PASS: duplicate request committed once")


async def main():
    async with httpx.AsyncClient(base_url=BASE, timeout=300) as c:
        await concurrency_test(c)
        await duplicate_test(c)


asyncio.run(main())
