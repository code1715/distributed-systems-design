"""Counter Service - maintains per-user balances in memory."""

import threading

from fastapi import FastAPI, status
from pydantic import BaseModel

import uvicorn


app = FastAPI(title="Counter Service")

# In-memory storage: user_id -> balance
balances: dict[str, float] = {}
lock = threading.Lock()


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float
    timestamp: str


@app.post("/transaction", status_code=status.HTTP_200_OK)
def process_transaction(txn: Transaction):
    with lock:
        current = balances.get(txn.user_id, 0.0)
        balances[txn.user_id] = current + txn.amount
        new_balance = balances[txn.user_id]
    print(f"[COUNTER] user={txn.user_id}, amount={txn.amount:+.2f}, balance={new_balance:.2f}")
    return {"user_id": txn.user_id, "balance": new_balance}


@app.get("/balance/{user_id}")
def get_balance(user_id: str):
    with lock:
        balance = balances.get(user_id, 0.0)
    return {"user_id": user_id, "balance": balance}


@app.get("/balances")
def get_all_balances():
    with lock:
        return {"balances": dict(balances)}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8082)
