"""Facade Service - gateway that routes requests to logging and counter services."""

import os
import random
import threading
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

import uvicorn


LOGGING_URLS = os.environ.get(
    "LOGGING_URLS",
    "http://logging-service-1:8081,http://logging-service-2:8081,http://logging-service-3:8081",
).split(",")
COUNTER_SERVICE_URL = os.environ.get("COUNTER_SERVICE_URL", "http://counter-service:8082")

# Accumulated timing (seconds)
timing_lock = threading.Lock()
logging_time_total: float = 0.0
counter_time_total: float = 0.0

# Shared async HTTP client
http_client: httpx.AsyncClient | None = None


async def call_logging(path: str, method: str = "GET", json=None) -> httpx.Response:
    """Randomly pick a logging-service instance; fall back to the next on failure."""
    urls = LOGGING_URLS.copy()
    random.shuffle(urls)
    for url in urls:
        try:
            if method == "POST":
                return await http_client.post(f"{url}{path}", json=json, timeout=5.0)
            return await http_client.get(f"{url}{path}", timeout=5.0)
        except (httpx.ConnectError, httpx.TimeoutException):
            continue
    raise HTTPException(status_code=503, detail="All logging services unavailable")


@asynccontextmanager
async def lifespan(application: FastAPI):
    global http_client
    http_client = httpx.AsyncClient(timeout=30.0)
    yield
    await http_client.aclose()


app = FastAPI(title="Facade Service", lifespan=lifespan)


class TransactionRequest(BaseModel):
    user_id: str
    amount: float


# POST /transaction
@app.post("/transaction")
async def create_transaction(req: TransactionRequest):
    global logging_time_total, counter_time_total

    transaction_id = str(uuid.uuid4())
    timestamp = time.strftime("%Y-%m-%dT%H:%M:%S")

    payload = {
        "transaction_id": transaction_id,
        "user_id": req.user_id,
        "amount": req.amount,
        "timestamp": timestamp,
    }

    # Send to logging-service (random instance, with fallback)
    t0 = time.time()
    await call_logging("/transaction", method="POST", json=payload)
    log_elapsed = time.time() - t0

    # Send to counter-service
    t0 = time.time()
    counter_resp = await http_client.post(f"{COUNTER_SERVICE_URL}/transaction", json=payload)
    counter_elapsed = time.time() - t0

    with timing_lock:
        logging_time_total += log_elapsed
        counter_time_total += counter_elapsed

    balance = counter_resp.json().get("balance", 0.0)

    return {"transaction_id": transaction_id, "balance": balance}


# GET /user/{user_id}
@app.get("/user/{user_id}")
async def get_user(user_id: str):
    global logging_time_total, counter_time_total

    # Get balance from counter-service
    t0 = time.time()
    balance_resp = await http_client.get(f"{COUNTER_SERVICE_URL}/balance/{user_id}")
    counter_elapsed = time.time() - t0

    # Get transactions from logging-service (random instance, with fallback)
    t0 = time.time()
    txn_resp = await call_logging(f"/transactions/{user_id}")
    log_elapsed = time.time() - t0

    with timing_lock:
        logging_time_total += log_elapsed
        counter_time_total += counter_elapsed

    return {
        "balance": balance_resp.json().get("balance", 0.0),
        "transactions": txn_resp.json().get("transactions", []),
    }


# GET /accounts
@app.get("/accounts")
async def get_accounts():
    global logging_time_total, counter_time_total

    t0 = time.time()
    resp = await http_client.get(f"{COUNTER_SERVICE_URL}/balances")
    counter_elapsed = time.time() - t0

    with timing_lock:
        counter_time_total += counter_elapsed

    return {"balances": resp.json().get("balances", {})}


# Timing endpoints
@app.get("/timing")
def get_timing():
    with timing_lock:
        return {
            "logging_service_total_seconds": round(logging_time_total, 4),
            "counter_service_total_seconds": round(counter_time_total, 4),
        }


@app.post("/timing/reset")
def reset_timing():
    global logging_time_total, counter_time_total
    with timing_lock:
        logging_time_total = 0.0
        counter_time_total = 0.0
    return {"status": "timing reset"}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)
