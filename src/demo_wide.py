import socket
import time
import uuid

from pyspark import SparkConf, SparkContext, StorageLevel

N = 80_000
PARTITIONS = 8
STEP_SECONDS = 1


def compute_partition(pid, values):
    time.sleep(STEP_SECONDS)  # Simulate work on cache creation and recovery.
    count = total = squares = 0
    for x in values:
        count += 1
        total += x
        squares += x * x
    yield pid, socket.gethostname(), uuid.uuid4().hex[:8], count, total, squares


def evaluate(record, k):
    pid, host, generation, count, total, squares = record
    time.sleep(STEP_SECONDS)
    return pid, host, generation, count, squares + k * total


def run(sc):
    print(f"Simulated delay per partition: cache={STEP_SECONDS}s, evaluate={STEP_SECONDS}s", flush=True)
    # Each source partition contributes to every destination partition.
    shuffled = (sc.parallelize(range(N), PARTITIONS)
                .map(lambda x: (x % PARTITIONS, x))
                .partitionBy(PARTITIONS, lambda key: key)
                .values())
    cached = shuffled.mapPartitionsWithIndex(compute_partition)
    cached.persist(StorageLevel.MEMORY_ONLY)
    print("\n===== WIDE RDD LINEAGE =====")
    print(cached.toDebugString().decode())

    print("\n===== CACHE WARMUP =====", flush=True)
    start = time.monotonic()
    initial = sorted(cached.collect())
    print(f"Warmup Time: {time.monotonic() - start:.2f}s")
    if [row[0] for row in initial] != list(range(PARTITIONS)):
        raise RuntimeError("Missing or duplicate output partitions")

    previous = {}
    expected = {}
    for pid, host, generation, count, total, squares in initial:
        bucket = range(pid, N, PARTITIONS)
        expected[pid] = len(bucket), sum(bucket), sum(x * x for x in bucket)
        if (count, total, squares) != expected[pid]:
            raise RuntimeError(f"Invalid shuffle result for P{pid}")
        previous[pid] = generation
        print(f"P{pid} | Host={host} | ID={generation} | Count={count}")

    for k in range(1, 4):
        print(f"\n===== ROUND {k} START =====", flush=True)
        start = time.monotonic()
        rows = sorted(cached.map(lambda record: evaluate(record, k)).collect())
        print(f"Round {k} Time: {time.monotonic() - start:.2f}s")
        if [row[0] for row in rows] != list(range(PARTITIONS)):
            raise RuntimeError("Missing or duplicate output partitions")

        changed = []
        for pid, host, generation, count, value in rows:
            size, total, squares = expected[pid]
            if count != size or value != squares + k * total:
                raise RuntimeError(f"Incorrect result for P{pid} in round {k}")
            if generation != previous[pid]:
                changed.append(pid)
            previous[pid] = generation
            status = "RECOMPUTED" if pid in changed else "REUSED"
            print(f"P{pid} | {host} | ID={generation} | {status}")

        print(f"Result: {sum(row[4] for row in rows)}")
        print("Correctness: PASS")
        print(f"Changed since previous round: {changed} ({len(changed)}/{PARTITIONS})")
        print(f"Simulated cache work: {len(changed)} x {STEP_SECONDS}s = {len(changed) * STEP_SECONDS} task-seconds")
        prompt = {
            1: "Suspend Worker 1 in GCP, wait for Lost executor, then press Enter",
            2: "Press Enter for Round 3",
            3: "Inspect Spark UI, then press Enter to finish",
        }[k]
        print(f"[Demo]: {prompt}...", flush=True)
        with open("/dev/tty") as tty:
            if not tty.readline():
                raise EOFError("Interactive terminal closed")

    print("\n===== EXPERIMENT FINISHED =====")


if __name__ == "__main__":
    conf = SparkConf().setAppName("RDD-Fault-Tolerance-wide")
    with SparkContext(conf=conf) as context:
        context.setLogLevel("WARN")
        run(context)
