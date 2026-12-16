#!/usr/bin/env python3
"""Applies the evaluation of the reference runs (anchors from the event log only, extract_eventlog_anchors.py) to the runs WITH in-process instrumentation at SF 50 and at SF 500 with MOPT 160k,
so that the comparison with/without instrumentation (RQ3) rests on the same anchor definitions.
Output: results/batches_with_eventlog_anchors/<run_key>.csv.   Usage: compute_eventlog_anchors.py [TIME_BUDGET]"""
import os, sys, time, subprocess
import run_list as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); out = os.path.join(L.RESULTS, 'batches_with_eventlog_anchors'); os.makedirs(out, exist_ok=True); H = os.path.dirname(os.path.abspath(__file__))
for r in sorted([r for r in L.runs() if r['run_type'] == 'instrumented' and (r['sf'] == 50 or (r['sf'] == 500 and r['mopt'] == 160000))], key=lambda r: r['eventlog_bytes']):
    of = os.path.join(out, r['run_key'] + '.csv')
    if os.path.exists(of) or time.time() - t0 > bud: continue
    tmp = of + '.tmp'; p = subprocess.run([sys.executable, os.path.join(H, 'extract_eventlog_anchors.py'), L.path_of(r, 'eventlog'), tmp], capture_output=True, text=True)
    open(os.path.join(out, r['run_key'] + '.log'), 'w').write(p.stdout + p.stderr)
    if p.returncode == 0 and os.path.exists(tmp): os.replace(tmp, of)
    print(r['format'], r['mopt'], r['rep'], 'rc', p.returncode, '%.0f s' % (time.time() - t0), flush=True)
