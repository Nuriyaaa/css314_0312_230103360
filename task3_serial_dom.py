
"""
Gustafson Scaling Laboratory
Task 3: Parallel Candidate Generation + Serial Aggregation

Student: Sultanseitova Nuriya
ID: 230103360
"""

import os
import time
import json
import hashlib
import random
import socket
import getpass
import resource
import multiprocessing
from concurrent.futures import ProcessPoolExecutor

STUDENT_NAME = "Sultanseitova Nuriya"
STUDENT_ID = "230103360"

WORKERS = [1, 2, 4, 8]
TRIALS = 2
TARGET_SECONDS = 10
LOG_FILE = "logs/task3_fast.jsonl"


def machine_identity():
    return f"{socket.gethostname()}:{getpass.getuser()}"


def candidate_worker(args):
    worker_id, count, trial = args

    identity = machine_identity()
    start_cpu = resource.getrusage(resource.RUSAGE_SELF)

    first_seen = {}
    collision_tuples = []

    for i in range(count):
        payload = (
            f"{identity}:{worker_id}:{trial}:{i}"
        ).encode()

        digest = hashlib.sha256(payload).digest()
        prefix = digest[:3].hex()

        if prefix in first_seen:
            previous_index, previous_digest = first_seen[prefix]

            collision_tuples.append(
                (
                    prefix,
                    previous_index,
                    i,
                    previous_digest.hex(),
                    digest.hex()
                )
            )
        else:
            first_seen[prefix] = (i, digest)

    end_cpu = resource.getrusage(resource.RUSAGE_SELF)

    return {
        "worker_id": worker_id,
        "pid": os.getpid(),
        "collision_tuples": collision_tuples,
        "candidate_count": count,
        "cpu_user": end_cpu.ru_utime - start_cpu.ru_utime,
        "cpu_system": end_cpu.ru_stime - start_cpu.ru_stime,
        "peak_rss": end_cpu.ru_maxrss,
        "nvcsw": end_cpu.ru_nvcsw,
        "nivcsw": end_cpu.ru_nivcsw,
    }


def calibrate():
    print("\n=== Task 3 Calibration ===")

    pilot = 20_000

    result = candidate_worker((0, pilot, 0))
    pilot_time = max(0.001, result["cpu_user"] + result["cpu_system"])

    count = max(1000, int(pilot * TARGET_SECONDS / pilot_time))

    print("Pilot candidates:", pilot)
    print("Pilot CPU time:", round(pilot_time, 3))
    print("Estimated K1:", count)

    return count


def run_trial(workers, K1, trial, baseline=None):
    print(
        f"\nWorkers={workers}, trial={trial}, "
        f"K1/worker={K1:,}"
    )

    parent_before = resource.getrusage(resource.RUSAGE_SELF)

    setup_start = time.perf_counter_ns()

    executor = ProcessPoolExecutor(max_workers=workers)

    tasks = [
        (worker_id, K1, trial)
        for worker_id in range(workers)
    ]

    setup_end = time.perf_counter_ns()

    parallel_start = time.perf_counter_ns()

    worker_results = list(executor.map(candidate_worker, tasks))

    parallel_end = time.perf_counter_ns()

    executor.shutdown()

    reduce_start = time.perf_counter_ns()

    all_candidates = []

    for result in worker_results:
        for item in result["collision_tuples"]:
            all_candidates.append(
                (result["worker_id"],) + item
            )

    # Centralized deterministic deduplication
    unique_candidates = list(set(all_candidates))

    # Cross-correlation between different workers
    prefix_workers = {}

    for item in unique_candidates:
        worker_id = item[0]
        prefix = item[1]

        prefix_workers.setdefault(prefix, set()).add(worker_id)

    cross_matches = []

    for prefix, worker_set in prefix_workers.items():
        if len(worker_set) > 1:
            cross_matches.append(
                (prefix, tuple(sorted(worker_set)))
            )

    # Deterministic merge-sort
    merged = sorted(
        unique_candidates,
        key=lambda x: (
            x[1], x[0], x[2], x[3], x[4], x[5]
        )
    )

    reduce_end = time.perf_counter_ns()

    Tsetup = (setup_end - setup_start) / 1e9
    Tparallel = (parallel_end - parallel_start) / 1e9
    Treduce = (reduce_end - reduce_start) / 1e9

    total_time = Tsetup + Tparallel + Treduce

    alpha = (
        (Tsetup + Treduce) / total_time
        if total_time else 0
    )

    scaled_speedup = workers - alpha * (workers - 1)

    weak_efficiency = (
        baseline / total_time
        if baseline and total_time else None
    )

    digest = hashlib.sha256(
        json.dumps(
            merged,
            sort_keys=True
        ).encode()
    ).hexdigest()

    parent_after = resource.getrusage(resource.RUSAGE_SELF)

    record = {
        "student": STUDENT_NAME,
        "student_id": STUDENT_ID,
        "task": 3,
        "timestamp": time.time(),
        "workers": workers,
        "trial": trial,
        "K1_per_worker": K1,
        "total_candidates": workers * K1,
        "local_collision_candidates": len(all_candidates),
        "unique_candidates": len(unique_candidates),
        "cross_worker_matches": len(cross_matches),
        "merged_count": len(merged),
        "Tsetup": Tsetup,
        "Tparallel": Tparallel,
        "Treduce": Treduce,
        "total_time": total_time,
        "alpha": alpha,
        "weak_efficiency": weak_efficiency,
        "scaled_speedup": scaled_speedup,
        "parent_pid": os.getpid(),
        "worker_pids": [r["pid"] for r in worker_results],
        "worker_telemetry": worker_results,
        "parent_peak_rss": parent_after.ru_maxrss,
        "parent_nvcsw": parent_after.ru_nvcsw,
        "parent_nivcsw": parent_after.ru_nivcsw,
        "sha256": digest,
    }

    print("Parallel time:", round(Tparallel, 3))
    print("Reduction time:", round(Treduce, 3))
    print("Alpha:", round(alpha, 6))
    print("Speedup:", round(scaled_speedup, 4))
    print("Cross-worker matches:", len(cross_matches))
    print("SHA256:", digest)

    return record


def main():
    os.makedirs("logs", exist_ok=True)

    print("=" * 50)
    print("TASK 3: SERIAL AGGREGATION")
    print(STUDENT_NAME)
    print("ID:", STUDENT_ID)
    print("=" * 50)

    K1 = calibrate()

    print("Base workload K1:", K1)

    baseline = None

    with open(LOG_FILE, "a", encoding="utf-8") as log:

        for workers in WORKERS:

            for trial in range(1, TRIALS + 1):

                record = run_trial(
                    workers,
                    K1,
                    trial,
                    baseline
                )

                if workers == 1 and trial == 1:
                    baseline = record["total_time"]

                log.write(json.dumps(record) + "\n")
                log.flush()

                print("Logged:", LOG_FILE)

    print("\nTask 3 completed.")
    print("Results:", LOG_FILE)


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
