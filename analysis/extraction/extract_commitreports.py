#!/usr/bin/env python3
"""Extracts from the driver logs of all Iceberg runs (with and without instrumentation) the CommitReports of the LoggingMetricsReporter, one row per commit.
Columns: batch (last line '--- Processing Batch ID: N ---' before it), tab (target = target table, metric = metric table of the instrumentation), seq (sequenceNumber),
commit_ms (totalDuration: duration of the commit in the library), attempts (attempts), files_new (addedDataFiles), files (totalDataFiles), ds_new (addedRecords), bytes (totalFilesSizeInBytes), time (timestamp of the log line).
Incomplete logs (screen captures, 'scrollback') and logs without CommitReport are skipped.
Output: results/driverlog/commitreports/<run_key>.csv.gz and results/driverlog/commitreports_existing.csv.  Usage: extract_commitreports.py [TIME_BUDGET]"""
import os, re, sys, time, glob, subprocess, csv, gzip
import run_list as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); out = os.path.join(L.RESULTS, 'driverlog', 'commitreports'); os.makedirs(out, exist_ok=True)
rb = re.compile(rb'Processing Batch ID: (\d+)')
rc = re.compile(rb'^(\S+ \S+) .*?CommitReport\{tableName=([^,]+), snapshotId=\d+, sequenceNumber=(\d+), operation=(\w+).*?totalDuration=PT([\d.]+)S.*?attempts=CounterResult\{unit=COUNT, value=(\d+)\}, addedDataFiles=CounterResult\{unit=COUNT, value=(\d+)\}.*?totalDataFiles=CounterResult\{unit=COUNT, value=(\d+)\}.*?addedRecords=CounterResult\{unit=COUNT, value=(\d+)\}.*?totalFilesSizeInBytes=CounterResult\{unit=BYTES, value=(\d+)\}')
def logfile(folder):
    c = [f for f in glob.glob(os.path.join(folder, '*')) if re.search(r'driver', os.path.basename(f), re.I) and 'scrollback' not in os.path.basename(f)]
    return max(c, key=os.path.getsize) if c else None
B = []
for r in sorted([r for r in L.runs() if r['format'] == 'iceberg'], key=lambda r: (r['run_type'], r['sf'], r['mopt'], r['rep'])):
    folder = os.path.join(L.METRICS, r['run_folder']); f = logfile(folder); of = os.path.join(out, r['run_key'] + '.csv.gz'); d = dict(run_type=r['run_type'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], run_key=r['run_key'], log=os.path.basename(f) if f else '', log_bytes=os.path.getsize(f) if f else 0)
    if f and not os.path.exists(of) and time.time() - t0 + d['log_bytes'] / (8e6 if f.endswith('.gz') else 60e6) < bud:
        cmd = ('zcat' if f.endswith('.gz') else 'cat') + " '%s' | grep -a -E 'CommitReport\\{|Processing Batch ID'" % f.replace("'", "'\\''")
        p = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, bufsize=1 << 22); b = -1; rows = []
        for l in p.stdout:
            m = rb.search(l)
            if m and b'CommitReport' not in l: b = int(m.group(1)); continue
            m = rc.search(l)
            if m: g = m.groups(); rows.append([b, 'metric' if b'metrics' in g[1] else 'target', int(g[2]), g[3].decode(), round(float(g[4]) * 1000, 3), int(g[5]), int(g[6]), int(g[7]), int(g[8]), int(g[9]), g[0].decode()])
        if rows:
            with gzip.open(of + '.tmp', 'wt', newline='') as fo:
                w = csv.writer(fo); w.writerow(['batch', 'tab', 'seq', 'operation', 'commit_ms', 'attempts', 'files_new', 'files', 'ds_new', 'bytes', 'tstamp']); w.writerows(rows)
            os.replace(of + '.tmp', of)
    if os.path.exists(of):
        n = {'target': 0, 'metric': 0}
        with gzip.open(of, 'rt') as fi:
            next(fi)
            for l in fi: n[l.split(',')[1]] += 1
        d.update(commits_target=n['target'], commits_metric=n['metric'])
    B.append(d)
with open(os.path.join(L.RESULTS, 'driverlog', 'commitreports_existing.csv'), 'w', newline='') as fo:
    w = csv.DictWriter(fo, fieldnames=['run_type', 'sf', 'mopt', 'rep', 'run_key', 'log', 'log_bytes', 'commits_target', 'commits_metric']); w.writeheader(); w.writerows(B)
print('runs', len(B), 'with extract', sum(1 for d in B if d.get('commits_target')), 'time %.0f s' % (time.time() - t0))
