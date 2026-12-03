#!/usr/bin/env python3
"""
Task 4 — Skewed Workload & Granularity Tuning.
Short local demonstration: Mandelbrot escape-time work, p=4/8,
static contiguous, medium chunks, fine dynamic chunks.
Standard library only. Set M/MAX_ITER higher for longer experiments.
"""
import hashlib, json, os, time, resource
from multiprocessing import Pool
from pathlib import Path

M = 2400
MAX_ITER = 500
LOG = Path("logs/task4.jsonl")
LOG.parent.mkdir(parents=True, exist_ok=True)

# Asymmetric complex-plane region; escape-time counts create skewed costs.
def point_work(i):
    x = -2.15 + 3.05 * (i / max(1, M-1))
    y = -0.92 + 1.37 * (((i * 7919) % M) / max(1, M-1))
    zr = zi = 0.0
    k = 0
    while zr*zr + zi*zi <= 4.0 and k < MAX_ITER:
        zr, zi = zr*zr - zi*zi + x, 2*zr*zi + y
        k += 1
    return i, k

def run_chunk(spec):
    start, stop = spec
    return [point_work(i) for i in range(start, stop)]

def chunk_specs(size):
    return [(s, min(M, s+size)) for s in range(0, M, max(1,size))]

def digest(results):
    ordered=sorted(results)
    raw=";".join(f"{i}:{v}" for i,v in ordered).encode()
    return hashlib.sha256(raw).hexdigest()

def main():
    print(f"Task 4 quick benchmark: M={M}, max_iter={MAX_ITER}; p=4,8")
    for p in (4,8):
        regimes=[
            ("static_contiguous", max(1, M//p), True),
            ("medium_dynamic", max(1, M//(8*p)), False),
            ("fine_dynamic", 1, False),
        ]
        reference=None
        for label, chunk, static in regimes:
            specs = ([(k*M//p, (k+1)*M//p) for k in range(p)]
                     if static else chunk_specs(chunk))
            t0=time.perf_counter_ns()
            with Pool(processes=p) as pool:
                worker_pids=[w.pid for w in pool._pool]
                if static:
                    pieces=pool.map(run_chunk, specs)
                else:
                    pieces=list(pool.imap_unordered(run_chunk, specs, chunksize=1))
            elapsed=(time.perf_counter_ns()-t0)/1e9
            flattened=[item for piece in pieces for item in piece]
            h=digest(flattened)
            if reference is None: reference=h
            parity=(h==reference)
            rec={
                "task":4,"method":label,"workers":p,"M":M,"max_iter":MAX_ITER,
                "chunk_size":chunk,"static":static,"elapsed_s":elapsed,
                "pid":os.getpid(),"worker_pids":worker_pids,
                "process_time_s":time.process_time(),
                "voluntary_context_switches":resource.getrusage(resource.RUSAGE_SELF).ru_nvcsw,
                "involuntary_context_switches":resource.getrusage(resource.RUSAGE_SELF).ru_nivcsw,
                "sha256":h,"hash_matches_other_modes":parity,
                "timestamp":time.time(),"short_run":True
            }
            with LOG.open("a") as f: f.write(json.dumps(rec)+"\n")
            print(f"p={p} {label:17s} chunk={chunk:4d} T={elapsed:7.3f}s "
                  f"hash_ok={parity} sha={h[:12]}")
        print(f"p={p}: all three scheduling modes should produce identical hashes.")
    print("Log:",LOG)

if __name__=="__main__":
    main()
