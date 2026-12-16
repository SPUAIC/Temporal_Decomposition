#!/usr/bin/env python3
"""Reads jobs and stage aggregates anew from the event logs for all runs (resumable, divisible).
Output: results/jobs/<run_key>_jobs.csv.gz and <run_key>_stages.csv.gz
Usage: compute_jobs.py [TIME_BUDGET_SECONDS] [i/n]"""
import os, sys, time, subprocess
import run_list as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); out = os.path.join(L.RESULTS, 'jobs'); os.makedirs(out, exist_ok=True)
runs = sorted(L.runs(), key=lambda r: r['eventlog_bytes']); done = lambda r: os.path.exists(os.path.join(out, r['run_key'] + '_stages.csv.gz'))
todo = [r for r in runs if not done(r)]
if len(sys.argv) > 2: i, n = map(int, sys.argv[2].split('/')); todo = todo[i::n]
new = 0
for r in todo:
    if time.time() - t0 + r['eventlog_bytes'] / 28e6 + 3 > bud: continue
    p = subprocess.run([sys.executable, os.path.join(L.HERE, 'extract_jobs_stages.py'), L.path_of(r, 'eventlog'), os.path.join(out, r['run_key'])], capture_output=True, text=True); new += 1
    if p.returncode: print('ERROR', r['run_key'], p.stderr[-300:])
print('runs', len(runs), 'new', new, 'pending', sum(1 for r in runs if not done(r)), 'time %.0f s' % (time.time() - t0))
