#!/usr/bin/env python3
"""Evaluate the driver log of a reference run (without instrumentation) per micro-batch.
Iceberg: CommitReport of the LoggingMetricsReporter (duration of the commit in the library, number of data files) and 'Committed in N ms' of SparkWrite.
Delta:   jobs 'Compute snapshot for version' (duration according to the DAGScheduler), DeltaLogFileIndex (kind, number and size of the log files read), checkpoint version when loading.
Assignment to the batch via the line '--- Processing Batch ID: N ---' of the consumer.
Usage: extract_driverlog.py FORMAT DRIVERLOG.gz OUTPUT.csv"""
import gzip, re, sys, csv
fmt, src, out = sys.argv[1:4]; b = None; rows = []; cur = None
rb = re.compile(r'Processing Batch ID: (\d+)')
if fmt == 'iceberg':
    rc = re.compile(r'sequenceNumber=(\d+).*?totalDuration=PT([\d.]+)S.*?totalDataFiles=CounterResult\{unit=COUNT, value=(\d+)\}.*?totalFilesSizeInBytes=CounterResult\{unit=BYTES, value=(\d+)\}'); rk = re.compile(r'SparkWrite: Committed in (\d+) ms')
    with gzip.open(src, 'rt', errors='replace') as g:
        for l in g:
            if 'Batch ID' in l:
                m = rb.search(l)
                if m: b = int(m.group(1)); cur = dict(batch=b); rows.append(cur)
            elif cur is not None and 'CommitReport' in l:
                m = rc.search(l)
                if m: cur.update(seq=int(m.group(1)), commit_library_ms=float(m.group(2)) * 1000, datafiles=int(m.group(3)), tables_bytes=int(m.group(4)))
            elif cur is not None and 'Committed in' in l:
                m = rk.search(l)
                if m: cur['committed_in_ms'] = int(m.group(1))
    F = ['batch', 'seq', 'commit_library_ms', 'committed_in_ms', 'datafiles', 'tables_bytes']
else:
    rs = re.compile(r'DELTA: Compute snapshot for version: (\d+)'); rj = re.compile(r'Job (\d+) finished: .* took ([\d.]+) s'); ri = re.compile(r'DeltaLogFileIndex\((\w+), numFilesInSegment: (\d+), totalFileSize: (\d+)\)'); rl = re.compile(r'Loading version (\d+)(?: starting from checkpoint version (\d+))?'); wait_for = None
    with gzip.open(src, 'rt', errors='replace') as g:
        for l in g:
            if 'Batch ID' in l:
                m = rb.search(l)
                if m: b = int(m.group(1)); cur = dict(batch=b, snap_n=0, snap_ms=0.0, snap1_ms='', snap1_version='', jobs_n=0, jobs_ms=0.0, parquet_bytes='', json_files='', json_bytes='', checkpoint_version=''); rows.append(cur); wait_for = None
                continue
            if cur is None: continue
            if 'Compute snapshot for version' in l:
                m = rs.search(l)
                if m: wait_for = int(m.group(1))
            elif ' finished: ' in l:
                m = rj.search(l)
                if m:
                    t = float(m.group(2)) * 1000; cur['jobs_n'] += 1; cur['jobs_ms'] += t
                    if wait_for is not None:
                        cur['snap_n'] += 1; cur['snap_ms'] += t
                        if cur['snap1_ms'] == '': cur['snap1_ms'] = t; cur['snap1_version'] = wait_for
                        wait_for = None
            elif 'DELTA: Done' in l: wait_for = None
            elif 'DeltaLogFileIndex(' in l:
                m = ri.search(l)
                if m:
                    if m.group(1).lower().startswith('parquet'): cur['parquet_bytes'] = int(m.group(3))
                    else: cur['json_files'] = int(m.group(2)); cur['json_bytes'] = int(m.group(3))
            elif 'Loading version' in l:
                m = rl.search(l)
                if m and m.group(2): cur['checkpoint_version'] = int(m.group(2))
    F = ['batch', 'snap_n', 'snap_ms', 'snap1_ms', 'snap1_version', 'jobs_n', 'jobs_ms', 'parquet_bytes', 'json_files', 'json_bytes', 'checkpoint_version']
with open(out, 'w', newline='') as o:
    w = csv.DictWriter(o, fieldnames=F, extrasaction='ignore'); w.writeheader(); w.writerows(rows)
print(fmt, 'Batches', len(rows))
