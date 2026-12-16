#!/usr/bin/env python3
"""Driver logs of all Delta Lake runs with a log (with and without instrumentation), per micro-batch, target table only:
jobs 'Compute snapshot for version: V' with V = batch (before the write) and V = batch + 1 (after the commit): number and duration according to the DAGScheduler;
size of the checkpoint file (DeltaLogFileIndex Parquet) and number/size of the JSON commits read in these computations;
checkpoint version when loading version batch + 1. Other tables (metric table of the instrumentation) are excluded via the version number.
Output: results/driverlog/delta/<run_key>.csv.gz.  Usage: extract_driverlog_delta.py"""
import os, re, sys, glob, subprocess, csv, gzip
import run_list as L
out = os.path.join(L.RESULTS, 'driverlog', 'delta'); os.makedirs(out, exist_ok=True)
rb = re.compile(rb'Processing Batch ID: (\d+)'); rs = re.compile(rb'DELTA: Compute snapshot for version: (\d+)'); rj = re.compile(rb'Job (\d+) finished: .* took ([\d.]+) s')
ri = re.compile(rb'DeltaLogFileIndex\((\w+), numFilesInSegment: (\d+), totalFileSize: (\d+)\)'); rl = re.compile(rb'Loading version (\d+)(?: starting from checkpoint version (\d+))?')
F = ['batch', 'v_n', 'v_ms', 'v_parquet', 'v_json_n', 'v_json_bytes', 'n_n', 'n_ms', 'n_parquet', 'load_checkpoint', 'jobs_n', 'jobs_ms']
n = 0
for r in sorted([r for r in L.runs() if r['format'] == 'delta'], key=lambda r: (r['run_type'], r['sf'], r['mopt'], r['rep'])):
    c = [f for f in glob.glob(os.path.join(L.METRICS, r['run_folder'], '*')) if re.search(r'driver', os.path.basename(f), re.I) and 'scrollback' not in os.path.basename(f)]
    if not c: continue
    f = max(c, key=os.path.getsize); of = os.path.join(out, r['run_key'] + '.csv.gz')
    if os.path.exists(of): n += 1; continue
    cmd = ('zcat' if f.endswith('.gz') else 'cat') + " '%s' | grep -a -E 'Processing Batch ID|Compute snapshot for version|DeltaLogFileIndex\\(|Loading version|DELTA: Done| finished: '" % f.replace("'", "'\\''")
    p = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, bufsize=1 << 22); rows = []; cur = None; wait_for = None
    for l in p.stdout:
        m = rb.search(l)
        if m:
            cur = dict(batch=int(m.group(1)), v_n=0, v_ms=0.0, v_parquet='', v_json_n='', v_json_bytes='', n_n=0, n_ms=0.0, n_parquet='', load_checkpoint='', jobs_n=0, jobs_ms=0.0); rows.append(cur); wait_for = None; continue
        if cur is None: continue
        if b'Compute snapshot for version' in l:
            m = rs.search(l)
            if m: v = int(m.group(1)); wait_for = 'v' if v == cur['batch'] else ('n' if v == cur['batch'] + 1 else None)
        elif b' finished: ' in l:
            m = rj.search(l)
            if m:
                t = float(m.group(2)) * 1000; cur['jobs_n'] += 1; cur['jobs_ms'] += t
                if wait_for: cur[wait_for + '_n'] += 1; cur[wait_for + '_ms'] += t; wait_for = None
        elif b'DELTA: Done' in l: wait_for = None
        elif b'DeltaLogFileIndex(' in l and wait_for:
            m = ri.search(l)
            if m:
                if m.group(1).lower().startswith(b'parquet'): cur[wait_for + '_parquet'] = int(m.group(3))
                elif wait_for == 'v': cur['v_json_n'] = int(m.group(2)); cur['v_json_bytes'] = int(m.group(3))
        elif b'Loading version' in l:
            m = rl.search(l)
            if m and int(m.group(1)) == cur['batch'] + 1 and m.group(2): cur['load_checkpoint'] = int(m.group(2))
    with gzip.open(of + '.tmp', 'wt', newline='') as fo:
        w = csv.DictWriter(fo, fieldnames=F); w.writeheader(); w.writerows(rows)
    os.replace(of + '.tmp', of); n += 1; print(r['run_type'], r['sf'], r['mopt'], r['rep'], 'Batches', len(rows), flush=True)
print('runs with extract', n)
