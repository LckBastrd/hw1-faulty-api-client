# HW1 — Faulty API Server Client

## Overview

Two client implementations that fetch 1000 orders from a rate-limited, faulty FastAPI server and save them to CSV.

## Setup

```bash
uv init
uv add orders_server-0.1.0.tar.gz
uv add httpx ratelimit aiolimiter aiofiles
```

## Running

Start the server:
```bash
uv run orders_server
```

In another terminal, run one of the clients:
```bash
# Threaded client
uv run python client_threads.py

# Async client
uv run python client_async.py
```

## Client Architecture

### client_threads.py (Synchronous, threaded)
- Uses `httpx.Client` with `ThreadPoolExecutor` (10 workers)
- Client-side rate limiting via `ratelimit` decorator (18 req/sec)
- Retry logic: 429 → sleep `Retry-After`, 5xx → sleep 1s, 4xx → fail, up to 10 retries
- Writes `items_threads.csv`

### client_async.py (Asynchronous)
- Uses `httpx.AsyncClient` with `asyncio.gather`
- Rate limiting via `aiolimiter.AsyncLimiter(18, 1)`
- Concurrency cap via `asyncio.Semaphore(50)`
- Same retry logic as threaded client but with `asyncio.sleep`
- Writes `items_async.csv`

## Output CSV Schema

| Field | Type |
|---|---|
| order_id | int |
| account_id | int |
| company | str |
| status | str |
| currency | str |
| subtotal | float |
| tax | float |
| total | float |
| created_at | ISO8601 |

## Error Handling

- **429 Too Many Requests**: reads `Retry-After` header, sleeps, retries
- **5xx Server Error**: sleeps 1 second, retries
- **4xx (non-429)**: logs error, skips item (non-retryable)
- **Timeout/Transport errors**: sleeps 1 second, retries
- All retries logged at WARNING level, final failures at ERROR level
