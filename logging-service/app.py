"""Logging Service - stores all transactions in memory."""

import threading

from fastapi import FastAPI, status
from pydantic import BaseModel

import uvicorn


app = FastAPI(title="Logging Service")

# In-memory storage: transaction_id -> transaction dict
transactions: dict[str, dict] = {}
lock = threading.Lock()


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float
    timestamp: str


@app.post("/transaction", status_code=status.HTTP_201_CREATED)
def create_transaction(txn: Transaction):
    with lock:
        transactions[txn.transaction_id] = txn.model_dump()
    print(f"[LOG] Stored transaction {txn.transaction_id}: user={txn.user_id}, amount={txn.amount}")
    return {"status": "ok", "transaction_id": txn.transaction_id}


@app.get("/transactions")
def get_all_transactions():
    with lock:
        return {"transactions": list(transactions.values())}


@app.get("/transactions/{user_id}")
def get_user_transactions(user_id: str):
    with lock:
        user_txns = [t for t in transactions.values() if t["user_id"] == user_id]
    return {"transactions": user_txns}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8081)
