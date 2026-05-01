"""Logging Service - stores transactions in Hazelcast Distributed Map."""

import os
import socket
from contextlib import asynccontextmanager

import hazelcast
import uvicorn
from fastapi import FastAPI, status
from pydantic import BaseModel

INSTANCE_ID = socket.gethostname()
HZ_MEMBERS = os.environ["HZ_MEMBERS"].split(",")

hz_client: hazelcast.HazelcastClient | None = None
transactions = None  # IMap blocking proxy


@asynccontextmanager
async def lifespan(application: FastAPI):
    global hz_client, transactions
    hz_client = hazelcast.HazelcastClient(
        cluster_name="banking-cluster",
        cluster_members=HZ_MEMBERS,
    )
    transactions = hz_client.get_map("transactions").blocking()
    print(f"[{INSTANCE_ID}] Connected to Hazelcast cluster")

    yield
    hz_client.shutdown()


app = FastAPI(title="Logging Service", lifespan=lifespan)


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float
    timestamp: str


@app.post("/transaction", status_code=status.HTTP_201_CREATED)
def create_transaction(txn: Transaction):
    transactions.put(txn.transaction_id, txn.model_dump())
    print(f"[{INSTANCE_ID}] Stored {txn.transaction_id}: user={txn.user_id}, amount={txn.amount}")
    return {"status": "ok", "transaction_id": txn.transaction_id}


@app.get("/transactions")
def get_all_transactions():
    return {"transactions": list(transactions.values())}


@app.get("/transactions/{user_id}")
def get_user_transactions(user_id: str):
    user_txns = [t for t in transactions.values() if t["user_id"] == user_id]
    return {"transactions": user_txns}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8081)
