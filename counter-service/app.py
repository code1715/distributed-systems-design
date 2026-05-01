"""Counter Service - consumes from Kafka, persists balances to PostgreSQL."""

import asyncio
import json
import os
import re
import socket
from contextlib import asynccontextmanager

import httpx
import psycopg2.pool
import uvicorn
from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
CONFIG_SERVER_URL = os.environ["CONFIG_SERVER_URL"]

pool: psycopg2.pool.SimpleConnectionPool | None = None


def apply_balance(user_id: str, amount: float) -> float:
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO balances (user_id, balance) VALUES (%s, %s)
                ON CONFLICT (user_id)
                DO UPDATE SET balance = balances.balance + EXCLUDED.balance
                RETURNING balance
                """,
                (user_id, amount),
            )
            new_balance = float(cur.fetchone()[0])
            conn.commit()
    finally:
        pool.putconn(conn)
    return new_balance


async def consume_transactions():
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="counter-service-group",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode()),
    )
    for attempt in range(15):
        try:
            await consumer.start()
            print("[COUNTER] Kafka consumer started")
            break
        except Exception as e:
            if attempt == 14:
                raise
            print(f"[COUNTER] Kafka not ready, retry {attempt + 1}/15 in 3s... ({e})")
            await asyncio.sleep(3)
    try:
        async for msg in consumer:
            txn = msg.value
            new_balance = apply_balance(txn["user_id"], txn["amount"])
            print(f"[COUNTER] user={txn['user_id']}, amount={txn['amount']:+.2f}, balance={new_balance:.2f}")
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(application: FastAPI):
    global pool
    pool = psycopg2.pool.SimpleConnectionPool(1, 10, os.environ["POSTGRES_DSN"])
    print("[COUNTER] Connected to PostgreSQL")

    # Register self with config-server
    name = re.sub(r"-\d+$", "", socket.gethostname())
    url = f"http://{socket.gethostname()}:8082"
    async with httpx.AsyncClient() as client:
        await client.post(f"{CONFIG_SERVER_URL}/register", json={"name": name, "url": url}, timeout=5.0)
    print(f"[COUNTER] Registered as '{name}' @ {url}")

    task = asyncio.create_task(consume_transactions())
    yield
    task.cancel()
    pool.closeall()


app = FastAPI(title="Counter Service", lifespan=lifespan)


@app.get("/balance/{user_id}")
def get_balance(user_id: str):
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT balance FROM balances WHERE user_id = %s", (user_id,))
            row = cur.fetchone()
    finally:
        pool.putconn(conn)
    return {"user_id": user_id, "balance": float(row[0]) if row else None}


@app.get("/balances")
def get_all_balances():
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT user_id, balance FROM balances")
            rows = cur.fetchall()
    finally:
        pool.putconn(conn)
    return {"balances": {r[0]: float(r[1]) for r in rows}}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8082)
