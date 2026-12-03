
"""
Gustafson Scaling Laboratory
Task 2: Memory Bandwidth and Cache Contention

Student: Sultanseitova Nuriya
ID: 230103360
"""

import os
import time
import json
import math
import array
import random
import hashlib
import resource
import multiprocessing
from concurrent.futures import ProcessPoolExecutor

STUDENT_NAME = "Sultanseitova Nuriya"
STUDENT_ID = "230103360"

WORKERS = [1, 2, 4, 8]
TRIALS = 2
PASSES = 40
TARGET_SECONDS = 10
LOG_FILE = "logs/task2_fast.jsonl"


def memory_worker(args):
    worker_id, elements, trial = args

    start = time.perf_counter()
    pid = os.getpid()

    buffer = array.array("Q", range(elements))

    rng = random.Random(worker_id + trial * 1000)
    stride = rng.randrange(1, elements)

    while math.gcd(stride, elements) != 1:
        stride += 1
        if stride >= elements:
            stride = 1

    checksum = 0

    for sweep in range(PASSES):
        index = (worker_id + sweep) % elements

        for _ in range(elements):
            buffer[index] = (buffer[index] + 1) & 0xFFFFFFFFFFFFFFFF
            checksum ^= buffer[index]
            index = (index + stride) % elements

    elapsed = time.perf_counter() - start
    usage = resource.getrusage(resource.RUSAGE_SELF)

    digest = hashlib.sha256(
        buffer.tobytes()
    ).hexdigest()

    return {
        "worker_id": worker_id,
        "pid": pid,
        "elements": elements,
        "elapsed": elapsed,
        "checksum": checksum,
        "peak_rss": usage.ru_maxrss,
        "sha256": digest,
    }


def calibrate():
    print("\n=== Memory Calibration ===")

    pilot_elements = 100_000

    print("Pilot elements:", pilot_elements)

    pilot = memory_worker((0, pilot_elements, 0))
    pilot_time = pilot["elapsed"]

    estimated = int(
        pilot_elements * TARGET_SECONDS / pilot_time
    )

    print("Pilot time:", round(pilot_time, 3))
    print("Estimated elements:", estimated)

    return max(1000, estimated)


def run_trial(workers, elements, trial):
    print(
        f"\nWorkers={workers}, trial={trial}, "
        f"elements/worker={elements:,}"
    )

    start = time.perf_counter()

    with ProcessPoolExecutor(max_workers=workers) as executor:
        results = list(
            executor.map(
                memory_worker,
                [
                    (worker_id, elements, trial)
                    for worker_id in range(workers)
                ],
            )
        )

    elapsed = time.perf_counter() - start

    record = {
        "student": STUDENT_NAME,
        "student_id": STUDENT_ID,
        "task": 2,
        "timestamp": time.time(),
        "workers": workers,
        "trial": trial,
        "elements_per_worker": elements,
        "total_elements": elements * workers,
        "passes": PASSES,
        "elapsed": elapsed,
        "worker_results": results,
        "worker_pids": [r["pid"] for r in results],
        "peak_rss": max(r["peak_rss"] for r in results),
        "sha256": hashlib.sha256(
            "".join(r["sha256"] for r in results).encode()
        ).hexdigest(),
    }

    print("Elapsed:", round(elapsed, 3), "seconds")
    print("Peak RSS:", record["peak_rss"])
    print("Hash:", record["sha256"])

    return record


def main():
    os.makedirs("logs", exist_ok=True)

    print("=" * 50)
    print("TASK 2: MEMORY BANDWIDTH")
    print(STUDENT_NAME)
    print("ID:", STUDENT_ID)
    print("=" * 50)

    M1 = calibrate()

    print("Base workload M1:", M1)

    with open(LOG_FILE, "a", encoding="utf-8") as log:
        for workers in WORKERS:
            for trial in range(1, TRIALS + 1):
                record = run_trial(workers, M1, trial)
                log.write(json.dumps(record) + "\n")
                log.flush()

    print("\nTask 2 completed.")
    print("Results:", LOG_FILE)


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
