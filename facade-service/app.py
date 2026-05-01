"""Facade Service - Kafka producer + config-server URL discovery."""

import asyncio
import json
import os
import random
import re
import socket
import threading
import time
import uuid
from contextlib import asynccontextmanager

import httpx
import uvicorn
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel


CONFIG_SERVER_URL = os.environ["CONFIG_SERVER_URL"]
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]

timing_lock = threading.Lock()
logging_time_total: float = 0.0
counter_time_total: float = 0.0

http_client: httpx.AsyncClient | None = None
producer: AIOKafkaProducer | None = None


async def get_urls(service_name: str) -> list[str]:
    resp = await http_client.get(f"{CONFIG_SERVER_URL}/services/{service_name}", timeout=3.0)
    return resp.json().get("urls", [])


async def call_logging(path: str, method: str = "GET", json=None) -> httpx.Response:
    """Pick a random logging-service instance from config-server; fall back on failure."""
    urls = await get_urls("logging-service")
    if not urls:
        raise HTTPException(status_code=503, detail="No logging-service instances registered")
    random.shuffle(urls)
    for url in urls:
        try:
            if method == "POST":
                return await http_client.post(f"{url}{path}", json=json, timeout=5.0)
            return await http_client.get(f"{url}{path}", timeout=5.0)
        except (httpx.ConnectError, httpx.TimeoutException):
            continue
    raise HTTPException(status_code=503, detail="All logging services unavailable")


async def call_counter(path: str) -> httpx.Response | None:
    """Returns None if counter-service is unreachable (accumulating in Kafka queue)."""
    urls = await get_urls("counter-service")
    if not urls:
        return None
    url = random.choice(urls)
    try:
        return await http_client.get(f"{url}{path}", timeout=5.0)
    except (httpx.ConnectError, httpx.TimeoutException):
        return None


@asynccontextmanager
async def lifespan(application: FastAPI):
    global http_client, producer
    http_client = httpx.AsyncClient(timeout=30.0)
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    for attempt in range(15):
        try:
            await producer.start()
            print("[FACADE] Kafka producer connected")
            break
        except Exception as e:
            if attempt == 14:
                raise
            print(f"[FACADE] Kafka not ready, retry {attempt + 1}/15 in 3s... ({e})")
            await asyncio.sleep(3)

    # Register self with config-server
    name = re.sub(r"-\d+$", "", socket.gethostname())
    url = f"http://{socket.gethostname()}:8080"
    await http_client.post(f"{CONFIG_SERVER_URL}/register", json={"name": name, "url": url}, timeout=5.0)
    print(f"[FACADE] Registered as '{name}' @ {url}")

    yield
    await producer.stop()
    await http_client.aclose()


app = FastAPI(title="Facade Service", lifespan=lifespan)


class TransactionRequest(BaseModel):
    user_id: str
    amount: float


@app.post("/transaction")
async def create_transaction(req: TransactionRequest):
    global logging_time_total

    transaction_id = str(uuid.uuid4())
    timestamp = time.strftime("%Y-%m-%dT%H:%M:%S")
    payload = {
        "transaction_id": transaction_id,
        "user_id": req.user_id,
        "amount": req.amount,
        "timestamp": timestamp,
    }

    # Publish to Kafka — async, no wait for counter-service
    await producer.send(KAFKA_TOPIC, value=payload)

    # HTTP POST to logging-service — sync, random instance via config-server
    t0 = time.time()
    await call_logging("/transaction", method="POST", json=payload)
    log_elapsed = time.time() - t0

    with timing_lock:
        logging_time_total += log_elapsed

    return {"transaction_id": transaction_id, "status": "queued"}


@app.get("/user/{user_id}")
async def get_user(user_id: str):
    global logging_time_total, counter_time_total

    t0 = time.time()
    balance_resp = await call_counter(f"/balance/{user_id}")
    counter_elapsed = time.time() - t0

    t0 = time.time()
    txn_resp = await call_logging(f"/transactions/{user_id}")
    log_elapsed = time.time() - t0

    with timing_lock:
        logging_time_total += log_elapsed
        counter_time_total += counter_elapsed

    balance = balance_resp.json().get("balance") if balance_resp else None
    return {
        "balance": balance,
        "transactions": txn_resp.json().get("transactions", []),
    }


@app.get("/accounts")
async def get_accounts():
    global counter_time_total
    t0 = time.time()
    resp = await call_counter("/balances")
    with timing_lock:
        counter_time_total += time.time() - t0
    return {"balances": resp.json().get("balances", {}) if resp else {}}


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
