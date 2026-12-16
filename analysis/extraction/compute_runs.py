#!/usr/bin/env python3
"""Computes the time metrics per micro-batch for all runs anew from the run folders (resumable).
With instrumentation:    extract_time_metrics.py  -> results/batches_with/<run_key>.csv
Without instrumentation: extract_reference_run.py  -> results/batches_without/<run_key>.csv
Usage: compute_runs.py [TIME_BUDGET_SECONDS]"""
import os, sys, time, subprocess, json
import run_list as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); H = L.HERE; E = L.RESULTS
for d in ('batches_with', 'batches_without', 'logdir'): os.makedirs(os.path.join(E, d), exist_ok=True)
runs = sorted(L.runs(), key=lambda r: r['eventlog_bytes']); new = 0; pending = 0
for r in runs:
    sub = 'batches_with' if r['run_type'] == 'instrumented' else 'batches_without'; out = os.path.join(E, sub, r['run_key'] + '.csv'); log = os.path.join(E, 'logdir', r['run_key'] + '.txt')
    if os.path.exists(out) and os.path.exists(log): continue
    est = r['eventlog_bytes'] / 25e6 + 5
    if time.time() - t0 + est > bud: pending += 1; continue
    tmp = out + '.tmp'
    if r['run_type'] == 'instrumented':
        cmd = [sys.executable, os.path.join(H, 'extract_time_metrics.py'), '--format', r['format'], '--eventlog', L.path_of(r, 'eventlog'), '--metrics-csv', L.path_of(r, 'metrics_file'), '--out', tmp]
    else:
        cmd = [sys.executable, os.path.join(H, 'extract_reference_run.py'), L.path_of(r, 'eventlog'), tmp]
    s = time.time(); p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode or not os.path.exists(tmp): print('ERROR', r['run_key'], p.stderr[-300:]); pending += 1; continue
    os.replace(tmp, out); open(log, 'w', encoding='utf-8').write('duration_s=%.0f\n' % (time.time() - s) + p.stdout); new += 1
fert = sum(1 for r in runs if os.path.exists(os.path.join(E, 'batches_with' if r['run_type'] == 'instrumented' else 'batches_without', r['run_key'] + '.csv')))
print('runs', len(runs), 'computed anew', new, 'done', fert, 'pending', len(runs) - fert, 'time %.0f s' % (time.time() - t0))
