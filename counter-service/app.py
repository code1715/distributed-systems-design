"""Counter Service - maintains per-user balances in PostgreSQL."""

import os
from contextlib import asynccontextmanager

import psycopg2.pool
import uvicorn
from fastapi import FastAPI, status
from pydantic import BaseModel

pool: psycopg2.pool.SimpleConnectionPool | None = None


@asynccontextmanager
async def lifespan(application: FastAPI):
    global pool
    pool = psycopg2.pool.SimpleConnectionPool(1, 10, os.environ["POSTGRES_DSN"])
    print("[COUNTER] Connected to PostgreSQL")
    yield
    pool.closeall()


app = FastAPI(title="Counter Service", lifespan=lifespan)


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float
    timestamp: str


@app.post("/transaction", status_code=status.HTTP_200_OK)
def process_transaction(txn: Transaction):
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
                (txn.user_id, txn.amount),
            )
            new_balance = float(cur.fetchone()[0])
            conn.commit()
    finally:
        pool.putconn(conn)
    print(f"[COUNTER] user={txn.user_id}, amount={txn.amount:+.2f}, balance={new_balance:.2f}")
    return {"user_id": txn.user_id, "balance": new_balance}


@app.get("/balance/{user_id}")
def get_balance(user_id: str):
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT balance FROM balances WHERE user_id = %s", (user_id,))
            row = cur.fetchone()
    finally:
        pool.putconn(conn)
    return {"user_id": user_id, "balance": float(row[0]) if row else 0.0}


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
