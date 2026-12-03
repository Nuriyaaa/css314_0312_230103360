
"""
Gustafson Scaling Laboratory
Task 1: Monte Carlo Weak Scaling

Student: Sultanseitova Nuriya
ID: 230103360
"""

import os
import json
import time
import math
import random
import hashlib
import socket
import getpass
import resource
import multiprocessing
from concurrent.futures import ProcessPoolExecutor


STUDENT_NAME = "Sultanseitova Nuriya"
STUDENT_ID = "230103360"

WORKERS = [1, 2, 4, 8]
TRIALS = 3
TARGET_SECONDS = 15
LOG_FILE = "logs/task1_fast.jsonl"


def deterministic_seed(worker_id, trial):
    identity = (
        f"{socket.gethostname()}:{getpass.getuser()}:"
        f"{worker_id}:{trial}"
    )
    return int(hashlib.sha256(identity.encode()).hexdigest()[:16], 16)


def monte_carlo_worker(args):
    worker_id, samples, trial = args

    pid = os.getpid()
    start_cpu = resource.getrusage(resource.RUSAGE_SELF)

    rng = random.Random(deterministic_seed(worker_id, trial))

    inside = 0

    for _ in range(samples):
        x = rng.random()
        y = rng.random()

        if x * x + y * y <= 1.0:
            inside += 1

    estimate = 4.0 * inside / samples

    end_cpu = resource.getrusage(resource.RUSAGE_SELF)

    return {
        "worker_id": worker_id,
        "pid": pid,
        "samples": samples,
        "inside": inside,
        "estimate": estimate,
        "cpu_user": end_cpu.ru_utime - start_cpu.ru_utime,
        "cpu_system": end_cpu.ru_stime - start_cpu.ru_stime,
        "peak_rss": end_cpu.ru_maxrss,
    }


def run_single_worker(samples):
    start = time.perf_counter()

    result = monte_carlo_worker((0, samples, 0))

    elapsed = time.perf_counter() - start

    return elapsed, result


def calibrate():
    print("\n=== Calibration ===")
    print("Target:", TARGET_SECONDS, "seconds")

    pilot_samples = 200_000

    pilot_time, _ = run_single_worker(pilot_samples)

    samples = max(
        1,
        int(pilot_samples * TARGET_SECONDS / pilot_time)
    )

    print("Estimated samples:", samples)

    while True:
        measured_time, result = run_single_worker(samples)

        print(
            f"Calibration: {samples:,} samples "
            f"-> {measured_time:.2f} seconds"
        )

        if 12 <= measured_time <= 18:
            print("Calibration successful.")
            return samples, measured_time

        samples = max(
            1,
            int(samples * TARGET_SECONDS / measured_time)
        )


def run_trial(workers, samples_per_worker, trial):
    print(
        f"\nRunning workers={workers}, "
        f"trial={trial}, "
        f"samples/worker={samples_per_worker:,}"
    )

    parent_before = resource.getrusage(resource.RUSAGE_SELF)

    setup_start = time.perf_counter_ns()

    executor = ProcessPoolExecutor(max_workers=workers)

    tasks = [
        (worker_id, samples_per_worker, trial)
        for worker_id in range(workers)
    ]

    setup_end = time.perf_counter_ns()

    parallel_start = time.perf_counter_ns()

    futures = executor.map(monte_carlo_worker, tasks)

    results = list(futures)

    parallel_end = time.perf_counter_ns()

    executor.shutdown()

    reduce_start = time.perf_counter_ns()

    total_samples = sum(r["samples"] for r in results)
    total_inside = sum(r["inside"] for r in results)

    estimate = 4.0 * total_inside / total_samples

    final_state = {
        "samples": total_samples,
        "inside": total_inside,
        "estimate": estimate,
    }

    digest = hashlib.sha256(
        json.dumps(
            final_state,
            sort_keys=True
        ).encode()
    ).hexdigest()

    reduce_end = time.perf_counter_ns()

    Tsetup = (setup_end - setup_start) / 1e9
    Tparallel = (parallel_end - parallel_start) / 1e9
    Treduce = (reduce_end - reduce_start) / 1e9

    total_time = Tsetup + Tparallel + Treduce

    alpha = (Tsetup + Treduce) / total_time if total_time else 0

    p = workers

    scaled_speedup = p - alpha * (p - 1)

    weak_efficiency = (
        1.0 if p == 1 else None
    )

    parent_after = resource.getrusage(resource.RUSAGE_SELF)

    record = {
        "student": STUDENT_NAME,
        "student_id": STUDENT_ID,
        "task": 1,
        "timestamp": time.time(),
        "workers": workers,
        "trial": trial,
        "samples_per_worker": samples_per_worker,
        "total_samples": total_samples,
        "estimate_pi": estimate,
        "reference_pi": math.pi,
        "absolute_error": abs(estimate - math.pi),
        "Tsetup": Tsetup,
        "Tparallel": Tparallel,
        "Treduce": Treduce,
        "total_time": total_time,
        "alpha": alpha,
        "scaled_speedup": scaled_speedup,
        "weak_efficiency": weak_efficiency,
        "parent_pid": os.getpid(),
        "worker_pids": [r["pid"] for r in results],
        "worker_telemetry": results,
        "parent_peak_rss": parent_after.ru_maxrss,
        "parent_nvcsw": parent_after.ru_nvcsw,
        "parent_nivcsw": parent_after.ru_nivcsw,
        "sha256": digest,
    }

    print(f"Pi estimate: {estimate:.10f}")
    print(f"Actual pi:   {math.pi:.10f}")
    print(f"Time:        {total_time:.2f} seconds")
    print(f"Alpha:       {alpha:.6f}")
    print(f"Speedup:     {scaled_speedup:.4f}")
    print(f"Hash:        {digest}")

    return record


def main():
    print("=" * 55)
    print("GUSTAFSON SCALING LAB - TASK 1")
    print(STUDENT_NAME)
    print("Student ID:", STUDENT_ID)
    print("=" * 55)

    os.makedirs("logs", exist_ok=True)

    N1, calibration_time = calibrate()

    print("\nBase workload W1:", N1)
    print("Calibration time:", calibration_time)

    with open(LOG_FILE, "a", encoding="utf-8") as log:

        for workers in WORKERS:

            samples_per_worker = N1

            for trial in range(1, TRIALS + 1):

                record = run_trial(
                    workers,
                    samples_per_worker,
                    trial
                )

                log.write(json.dumps(record) + "\n")
                log.flush()

                print("Logged:", LOG_FILE)

    print("\nTask 1 completed.")
    print("Results saved to:", LOG_FILE)


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
