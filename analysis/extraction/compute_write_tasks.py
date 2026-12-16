#!/usr/bin/env python3
"""Calls extract_write_tasks.py for all 90 runs (smallest first). Runs with a large event log are read only at the start (time budget per run).
Output: results/write_tasks/<run_key>.csv.gz and .log.   Usage: compute_write_tasks.py [BUDGET_PER_RUN_S] [TOTAL_BUDGET_S]"""
import os, sys, time, subprocess
import run_list as L
bl = sys.argv[1] if len(sys.argv) > 1 else '150'; bg = float(sys.argv[2]) if len(sys.argv) > 2 else 1e9; t0 = time.time(); out = os.path.join(L.RESULTS, 'write_tasks'); os.makedirs(out, exist_ok=True); H = os.path.dirname(os.path.abspath(__file__))
for r in sorted(L.runs(), key=lambda r: r['eventlog_bytes']):
    of = os.path.join(out, r['run_key'] + '.csv.gz')
    if os.path.exists(of) or time.time() - t0 > bg: continue
    p = subprocess.run([sys.executable, os.path.join(H, 'extract_write_tasks.py'), L.path_of(r, 'eventlog'), of, bl], capture_output=True, text=True); open(of.replace('.csv.gz', '.log'), 'w').write(p.stdout + p.stderr)
    print(r['format'], r['run_type'], r['sf'], r['mopt'], r['rep'], p.stdout.strip()[-60:], p.stderr.strip()[-200:], flush=True)
