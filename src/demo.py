"""Narrow lineage demo: each round consumes the previous round's RDD."""
import socket
import time
import uuid

from pyspark import SparkConf, SparkContext, StorageLevel

N = 80_000
PARTITIONS = 8
STEP_SECONDS = 1


def marker():
    return socket.gethostname(), uuid.uuid4().hex[:8]


def summarize(pid, values):
    time.sleep(STEP_SECONDS)
    total = squares = 0
    for x in values:
        total += x
        squares += x * x
    yield pid, total, squares, (marker(),)


def advance(row):
    pid, total, value, history = row
    time.sleep(STEP_SECONDS)
    return pid, total, value + total, history + (marker(),)


def verify(rows, k, previous):
    if [row[0] for row in rows] != list(range(PARTITIONS)):
        raise RuntimeError("Missing or duplicate partitions")
    changed = []
    for pid, total, value, history in rows:
        data = range(pid * N // PARTITIONS, (pid + 1) * N // PARTITIONS)
        if (len(history) != k + 1 or total != sum(data)
                or value != sum(x*x + k*x for x in data)):
            raise RuntimeError(f"Incorrect R{k} result for P{pid}")
        replay = [i for i in range(k) if history[i] != previous[pid][i]]
        if replay:
            changed.append(pid)
        status = "RECOMPUTED " + ",".join(f"R{i}" for i in replay) if replay else "REUSED"
        ids = " ".join(f"R{i}={gen}" for i, (_, gen) in enumerate(history))
        print(f"P{pid} | {history[-1][0]} | {ids} | {status if k else 'BASE'}")
    if k:
        print(f"Replayed ancestors in partitions: {changed} ({len(changed)}/{PARTITIONS})")
    print(f"Result: {sum(row[2] for row in rows)} | Correctness: PASS", flush=True)
    return {pid: history for pid, _, _, history in rows}


def run(sc):
    print(f"Delay: R0={STEP_SECONDS}s, each round={STEP_SECONDS}s per partition")
    print("===== CACHE WARMUP =====", flush=True)
    base = sc.parallelize(range(N), PARTITIONS).mapPartitionsWithIndex(summarize)
    # Keep two copies only of R0, so a single worker loss can replay R1 and R2.
    base.setName("R0: summary").persist(StorageLevel.MEMORY_ONLY_2)
    start = time.monotonic()
    initial = sorted(base.collect())
    print(f"Warmup Time: {time.monotonic() - start:.2f}s")
    history = verify(initial, 0, {})
    current = base
    for k in range(1, 4):
        print(f"===== ROUND {k} START =====", flush=True)
        start = time.monotonic()
        current = current.map(advance).setName(f"R{k}: previous + sum")
        if k < 3:
            current.persist(StorageLevel.MEMORY_ONLY)
        rows = sorted(current.collect())
        print(f"Round {k} Time: {time.monotonic() - start:.2f}s")
        history = verify(rows, k, history)
        if k == 1:
            first = current
        if k == 2:
            # Drop R1 blocks only after R2 is cached. Lineage remains intact.
            first.unpersist(blocking=True)
            print(current.toDebugString().decode(), flush=True)
            with open("/dev/tty") as tty:
                print("[Demo] Suspend Worker 1 in GCP, wait for Lost executor, "
                      "then press Enter for Round 3 (or Enter for baseline).", flush=True)
                if not tty.readline():
                    raise EOFError("Interactive terminal closed")
    print("[Demo] Inspect Spark UI, then press Enter to finish.", flush=True)
    with open("/dev/tty") as tty:
        tty.readline()
    print("===== EXPERIMENT FINISHED =====")


if __name__ == "__main__":
    conf = SparkConf().setAppName("RDD-Narrow-Iterative")
    with SparkContext(conf=conf) as context:
        context.setLogLevel("WARN")
        run(context)
