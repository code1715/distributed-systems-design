import hazelcast
import time
import sys

TARGET = 100000

def main():
    # Set the service name for logs
    worker_id = sys.argv[1] if len(sys.argv) > 1 else "worker-1"
    print(f"[{worker_id}] Connecting to the Hazelcast cluster...")

    # Initialize the Hazelcast client
    client = hazelcast.HazelcastClient(
        cluster_name="task2-cluster",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"]
    )

    print(f"[{worker_id}] Connected. Waiting to acquire the Lock...")

    # Access the CP Subsystem
    cp = client.cp_subsystem
    
    # Use .blocking() for synchronous execution
    lock = cp.get_lock("fenced-lock").blocking()
    iteration = cp.get_atomic_long("iteration").blocking()
    
    # Get the Map that will act as our counter
    counter_map = client.get_map("counter-map").blocking()

    # Block the thread execution until this service acquires the lock
    lock.lock()
    print(f"\n[{worker_id}] Lock acquired! Starting work.")

    current_val = 0
    try:
        # 1. Read the current value from AtomicLong
        current_val = iteration.get()
        print(f"[{worker_id}] Current iteration: {current_val}")

        while current_val < TARGET:
            # 2. Increment the iteration in AtomicLong
            current_val = iteration.add_and_get(1)
            
            # 3. Write the current iteration value to the Map
            counter_map.put("counter", current_val)
            
            # Print progress every 100 iterations
            if current_val % 100 == 0:
                print(f"[{worker_id}] Progress: {current_val} / {TARGET}")

            time.sleep(0.001)

        print(f"\n[{worker_id}] Target {TARGET} reached!")

    except KeyboardInterrupt:
        print(f"\n[{worker_id}] Work abruptly interrupted at iteration {current_val}.")
        
    finally:
        if current_val >= TARGET:
            try:
                lock.unlock()
                print(f"[{worker_id}] Lock released.")
            except Exception:
                pass
        
        client.shutdown()

if __name__ == "__main__":
    main()