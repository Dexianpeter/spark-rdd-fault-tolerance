from pyspark import SparkContext, SparkConf, StorageLevel
import socket
import time
import uuid

conf = SparkConf().setAppName("RDD-Fault-Tolerance")
sc = SparkContext(conf=conf)
sc.setLogLevel("WARN")

N = 80000
PARTITIONS = 8


# Simulate expensive computation
def compute_partition(index, iterator):
    time.sleep(2)  # Simulate work on cache creation and recovery.
    host = socket.gethostname()
    data = list(iterator)

    s1 = sum(data)
    s2 = sum(x * x for x in data)

    generation = uuid.uuid4().hex[:8]

    yield (index, host, generation, s1, s2)


# Create RDD and cache partitions
base = sc.parallelize(range(N), PARTITIONS)

rdd = base.mapPartitionsWithIndex(compute_partition)

rdd.persist(StorageLevel.MEMORY_ONLY)

print("\n===== RDD LINEAGE =====", flush=True)
print(rdd.toDebugString().decode())


# Materialize cached RDD
print("\n===== CACHE WARMUP =====", flush=True)

initial = sorted(rdd.collect())

for pid, host, gen, s1, s2 in initial:
    print(f"P{pid} | Host={host} | ID={gen}")


# Iterative computation
def evaluate(record, k):
    pid, host, gen, s1, s2 = record
    time.sleep(3)
    return (pid, host, gen, s2 + k * s1)


for k in range(1, 4):

    print(f"\n===== ROUND {k} START =====", flush=True)

    start = time.monotonic()

    result = sorted(
        rdd.map(lambda record: evaluate(record, k)).collect()
    )

    elapsed = time.monotonic() - start

    total = sum(item[3] for item in result)
    expected = sum(x*x + k*x for x in range(N))

    assert total == expected

    print(f"Round {k} Time: {elapsed:.2f}s")
    print(f"Result: {total}")
    print("Correctness: PASS")

    for pid, host, gen, value in result:

        old_gen = initial[pid][2]

        status = (
            "RECOMPUTED"
            if gen != old_gen
            else "REUSED"
        )

        print(
            f"P{pid} | {host} | ID={gen} | {status}"
        )

    # for demo
    print("[Demo]: Stop Worker 1, then press Enter...", flush=True)

    with open("/dev/tty", "r") as tty:
        tty.readline()
        
print("\n===== EXPERIMENT FINISHED =====")

sc.stop()