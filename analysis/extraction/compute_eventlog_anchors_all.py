#!/usr/bin/env python3
"""As compute_eventlog_anchors.py, but for ALL runs with in-process instrumentation (comparison of the anchors from the process with the anchors
from the event log for all 72 runs). Existing outputs are skipped. Several event logs at the same time.
Output: results/batches_with_eventlog_anchors/<run_key>.csv, progress in _progress.txt.   Usage: compute_eventlog_anchors_all.py [PROCESSES]"""
import os, sys, time, subprocess
from multiprocessing import Pool
import run_list as L
out = os.path.join(L.RESULTS, 'batches_with_eventlog_anchors'); os.makedirs(out, exist_ok=True); H = os.path.dirname(os.path.abspath(__file__)); FORT = os.path.join(out, '_progress.txt'); T0 = time.time()
def one(r):
    of = os.path.join(out, r['run_key'] + '.csv')
    if os.path.exists(of): return
    t = time.time(); tmp = of + '.tmp'; p = subprocess.run([sys.executable, os.path.join(H, 'extract_eventlog_anchors.py'), L.path_of(r, 'eventlog'), tmp], capture_output=True, text=True)
    open(os.path.join(out, r['run_key'] + '.log'), 'w').write(p.stdout + p.stderr)
    if p.returncode == 0 and os.path.exists(tmp): os.replace(tmp, of)
    open(FORT, 'a').write('%s sf%s mopt%s r%s rc=%d %.0f s (seit Start %.0f s, %.0f MB)\n' % (r['format'], r['sf'], r['mopt'], r['rep'], p.returncode, time.time() - t, time.time() - T0, int(r['eventlog_bytes']) / 1e6))
if __name__ == '__main__':
    rs = sorted([r for r in L.runs() if r['run_type'] == 'instrumented' and not os.path.exists(os.path.join(out, r['run_key'] + '.csv'))], key=lambda r: int(r['eventlog_bytes']))
    open(FORT, 'a').write('--- start %s, open %d\n' % (time.strftime('%Y-%m-%d %H:%M:%S'), len(rs)))
    with Pool(int(sys.argv[1]) if len(sys.argv) > 1 else 2) as p: p.map(one, rs, chunksize=1)
    open(FORT, 'a').write('--- end %s\n' % time.strftime('%Y-%m-%d %H:%M:%S'))
