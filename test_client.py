"""
Performance test client for the banking microservices system.

Scenario 1: 10 clients * 10K transactions to their own account
Scenario 2: 10 clients * 10K transactions to one shared account
"""

import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

FACADE_URL = "http://localhost:8080"
NUM_CLIENTS = 10
TRANSACTIONS_PER_CLIENT = 10_000


def send_transactions(user_id: str, amount: float, count: int) -> int:
    """Send 'count' transactions for 'user_id', return number of successes."""
    successes = 0
    session = requests.Session()
    for _ in range(count):
        try:
            resp = session.post(
                f"{FACADE_URL}/transaction",
                json={"user_id": user_id, "amount": amount},
                timeout=30,
            )
            if resp.status_code == 200:
                successes += 1
        except requests.RequestException as e:
            print(f"[ERROR] {e}")
    return successes


def reset_timing():
    requests.post(f"{FACADE_URL}/timing/reset", timeout=5)


def get_timing() -> dict:
    return requests.get(f"{FACADE_URL}/timing", timeout=5).json()


def get_accounts() -> dict:
    return requests.get(f"{FACADE_URL}/accounts", timeout=5).json()


def run_scenario(name: str, user_id_fn, expected_fn):
    """
    Run a test scenario.

    user_id_fn(i) -> user_id for client i
    expected_fn() -> dict of expected balances to check
    """
    print(f"{name}")
    print(f"{NUM_CLIENTS} clients * {TRANSACTIONS_PER_CLIENT} transactions")

    reset_timing()
    total_requests = NUM_CLIENTS * TRANSACTIONS_PER_CLIENT

    start = time.time()
    with ThreadPoolExecutor(max_workers=NUM_CLIENTS) as pool:
        futures = {
            pool.submit(send_transactions, user_id_fn(i), 1.0, TRANSACTIONS_PER_CLIENT): i
            for i in range(NUM_CLIENTS)
        }
        total_ok = 0
        for future in as_completed(futures):
            client_idx = futures[future]
            ok = future.result()
            total_ok += ok
            print(f"Client {client_idx} ({user_id_fn(client_idx)}): {ok}/{TRANSACTIONS_PER_CLIENT} OK")

    elapsed = time.time() - start
    print("Waiting for Kafka consumer to drain...")
    time.sleep(30)
    timing = get_timing()
    accounts = get_accounts()

    print(f"\nResults")
    print(f"Total requests: {total_requests:,}")
    print(f"Successful: {total_ok:,}")
    print(f"Total time: {elapsed:.2f}s")
    print(f"Throughput: {total_requests / elapsed:,.0f} req/s")
    print(f"Logging svc time: {timing['logging_service_total_seconds']:.2f}s")
    print(f"Counter svc time: {timing['counter_service_total_seconds']:.2f}s")
    print(f"Balances: {accounts['balances']}")

    # Verify expected balances
    expected = expected_fn()
    all_ok = True
    for uid, exp_bal in expected.items():
        actual = accounts["balances"].get(uid, 0.0)
        status = "OK" if actual == exp_bal else "WRONG"
        if actual != exp_bal:
            all_ok = False
        print(f"{status} {uid}: expected={exp_bal:,.0f}, actual={actual:,.0f}")

    return all_ok


def main():
    requests.get(f"{FACADE_URL}/accounts", timeout=5)

    print("Banking Microservices - Performance Test")

    # Scenario 1
    ok1 = run_scenario(
        name="Scenario 1: Each client -> own account",
        user_id_fn=lambda i: f"user{i}",
        expected_fn=lambda: {f"user{i}": TRANSACTIONS_PER_CLIENT for i in range(NUM_CLIENTS)},
    )

    # Scenario 2
    ok2 = run_scenario(
        name="Scenario 2: All clients -> shared account",
        user_id_fn=lambda i: "shared",
        expected_fn=lambda: {"shared": NUM_CLIENTS * TRANSACTIONS_PER_CLIENT},
    )

    print(f"Overall: {'ALL PASSED' if (ok1 and ok2) else 'SOME FAILED'}")


if __name__ == "__main__":
    main()
