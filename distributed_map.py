"""Distributed Map

Writes 10000 key-value pairs into a Hazelcast Distributed Map.
"""

import hazelcast

client = hazelcast.HazelcastClient(
    cluster_name="task2-cluster",
    cluster_members=["localhost:5701", "localhost:5702", "localhost:5703"],
)

dist_map = client.get_map("task2-map").blocking()

print("Writing 10000 entries to distributed map...")
batch = {str(i): f"value-{i}" for i in range(10000)}
dist_map.put_all(batch)
print("10000/10000 written")

size = dist_map.size()
print(f"\nTotal entries in map: {size}")

try:
    input("\nPress Enter to verify accessible entries.")
    recovered = dist_map.size()
    print(f"Entries accessible: {recovered}/10,000")
    if recovered < 10000:
        print(f"{10000 - recovered}/10000 entries lost")
    else:
        print("No data loss.")
except KeyboardInterrupt:
    pass

client.shutdown()
