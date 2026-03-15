#!/usr/bin/env python3
"""Threaded client that fetches 1000 orders from the faulty API server."""
import csv
import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import httpx
from ratelimit import limits, sleep_and_retry

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

BASE_URL = "http://127.0.0.1:8000"
TOTAL_ITEMS = 1000
MAX_WORKERS = 10
MAX_RETRIES = 10
CSV_FILE = "items_threads.csv"
CSV_FIELDS = [
    "order_id", "account_id", "company", "status",
    "currency", "subtotal", "tax", "total", "created_at",
]


@sleep_and_retry
@limits(calls=18, period=1)
def rate_limited_get(client: httpx.Client, url: str) -> httpx.Response:
    return client.get(url, timeout=5.0)


def fetch_item(client: httpx.Client, item_id: int) -> dict | None:
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = rate_limited_get(client, f"{BASE_URL}/item/{item_id}")

            if resp.status_code == 200:
                data = resp.json()
                return {f: data[f] for f in CSV_FIELDS}

            if resp.status_code == 429:
                retry_after = float(resp.headers.get("Retry-After", 1))
                log.warning("Item %d: 429 rate limited, retry after %.1fs (attempt %d)", item_id, retry_after, attempt)
                time.sleep(retry_after)
                continue

            if 500 <= resp.status_code < 600:
                log.warning("Item %d: %d server error (attempt %d)", item_id, resp.status_code, attempt)
                time.sleep(1)
                continue

            # 4xx other than 429 — non-retryable
            log.error("Item %d: %d non-retryable error", item_id, resp.status_code)
            return None

        except (httpx.TimeoutException, httpx.TransportError) as e:
            log.warning("Item %d: %s (attempt %d)", item_id, type(e).__name__, attempt)
            time.sleep(1)
            continue

    log.error("Item %d: exhausted %d retries", item_id, MAX_RETRIES)
    return None


def main():
    start = time.perf_counter()
    results = []

    with httpx.Client() as client:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = {pool.submit(fetch_item, client, i): i for i in range(1, TOTAL_ITEMS + 1)}

            for future in as_completed(futures):
                item_id = futures[future]
                try:
                    row = future.result()
                    if row:
                        results.append(row)
                except Exception:
                    log.exception("Item %d: unexpected error", item_id)

    results.sort(key=lambda r: r["order_id"])

    with open(CSV_FILE, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(results)

    elapsed = time.perf_counter() - start
    log.info("Done: %d/%d items saved to %s in %.1fs", len(results), TOTAL_ITEMS, CSV_FILE, elapsed)


if __name__ == "__main__":
    main()
