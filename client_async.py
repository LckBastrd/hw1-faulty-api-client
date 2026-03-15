#!/usr/bin/env python3
"""Async client that fetches 1000 orders from the faulty API server."""
import asyncio
import csv
import logging
import time

import httpx
from aiolimiter import AsyncLimiter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

BASE_URL = "http://127.0.0.1:8000"
TOTAL_ITEMS = 1000
MAX_RETRIES = 10
MAX_CONCURRENCY = 50
CSV_FILE = "items_async.csv"
CSV_FIELDS = [
    "order_id", "account_id", "company", "status",
    "currency", "subtotal", "tax", "total", "created_at",
]

limiter = AsyncLimiter(18, 1)
semaphore = asyncio.Semaphore(MAX_CONCURRENCY)


async def fetch_item(client: httpx.AsyncClient, item_id: int) -> dict | None:
    for attempt in range(1, MAX_RETRIES + 1):
        async with semaphore:
            async with limiter:
                try:
                    resp = await client.get(f"{BASE_URL}/item/{item_id}", timeout=5.0)

                    if resp.status_code == 200:
                        data = resp.json()
                        return {f: data[f] for f in CSV_FIELDS}

                    if resp.status_code == 429:
                        retry_after = float(resp.headers.get("Retry-After", 1))
                        log.warning("Item %d: 429 rate limited, retry after %.1fs (attempt %d)", item_id, retry_after, attempt)
                        await asyncio.sleep(retry_after)
                        continue

                    if 500 <= resp.status_code < 600:
                        log.warning("Item %d: %d server error (attempt %d)", item_id, resp.status_code, attempt)
                        await asyncio.sleep(1)
                        continue

                    log.error("Item %d: %d non-retryable error", item_id, resp.status_code)
                    return None

                except (httpx.TimeoutException, httpx.TransportError) as e:
                    log.warning("Item %d: %s (attempt %d)", item_id, type(e).__name__, attempt)
                    await asyncio.sleep(1)
                    continue

    log.error("Item %d: exhausted %d retries", item_id, MAX_RETRIES)
    return None


async def main():
    start = time.perf_counter()

    async with httpx.AsyncClient() as client:
        tasks = [fetch_item(client, i) for i in range(1, TOTAL_ITEMS + 1)]
        results = await asyncio.gather(*tasks)

    rows = sorted([r for r in results if r], key=lambda r: r["order_id"])

    with open(CSV_FILE, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    elapsed = time.perf_counter() - start
    log.info("Done: %d/%d items saved to %s in %.1fs", len(rows), TOTAL_ITEMS, CSV_FILE, elapsed)


if __name__ == "__main__":
    asyncio.run(main())
