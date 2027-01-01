"""A test API that answers after a fixed delay, like a server on the internet."""

import asyncio
import json
import os

from fastapi import FastAPI, Request, Response

PAGE_SIZE = 1000
DELAY = float(os.environ.get("BENCHMARK_API_DELAY", "0.05"))
PAGES = int(os.environ.get("BENCHMARK_API_PAGES", "1000"))
_PAGE = json.dumps(
    [
        {"id": i, "name": "customer", "amount": 12.5, "city": "Chennai", "day": "2024-01-05"}
        for i in range(PAGE_SIZE)
    ]
)

app = FastAPI()


@app.get("/")
def ready() -> dict:
    return {}


@app.get("/records")
async def records(page: int = 1) -> Response:
    await asyncio.sleep(DELAY)
    return Response(_PAGE if page <= PAGES else "[]", media_type="application/json")


@app.post("/webhook")
async def webhook(request: Request) -> dict:
    rows = await request.json()
    await asyncio.sleep(DELAY)
    return {"received": len(rows)}
