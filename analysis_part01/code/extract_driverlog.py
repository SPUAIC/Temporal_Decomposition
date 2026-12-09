#!/usr/bin/env python3
"""Driver-Log eines Kontrolllaufs (ohne Messung) je Micro-Batch auswerten.
Iceberg: CommitReport des LoggingMetricsReporter (Dauer des Commits in der Bibliothek, Zahl der Datendateien) und 'Committed in N ms' von SparkWrite.
Delta:   Jobs 'Compute snapshot for version' (Dauer laut DAGScheduler), DeltaLogFileIndex (Art, Zahl und Groesse der gelesenen Log-Dateien), Checkpoint-Version beim Laden.
Zuordnung zum Batch ueber die Zeile '--- Processing Batch ID: N ---' des Consumers.
Aufruf: extract_driverlog.py FORMAT DRIVERLOG.gz AUSGABE.csv"""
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
                if m: cur.update(seq=int(m.group(1)), commit_bibliothek_ms=float(m.group(2)) * 1000, datendateien=int(m.group(3)), tabellen_bytes=int(m.group(4)))
            elif cur is not None and 'Committed in' in l:
                m = rk.search(l)
                if m: cur['committed_in_ms'] = int(m.group(1))
    F = ['batch', 'seq', 'commit_bibliothek_ms', 'committed_in_ms', 'datendateien', 'tabellen_bytes']
else:
    rs = re.compile(r'DELTA: Compute snapshot for version: (\d+)'); rj = re.compile(r'Job (\d+) finished: .* took ([\d.]+) s'); ri = re.compile(r'DeltaLogFileIndex\((\w+), numFilesInSegment: (\d+), totalFileSize: (\d+)\)'); rl = re.compile(r'Loading version (\d+)(?: starting from checkpoint version (\d+))?'); warte = None
    with gzip.open(src, 'rt', errors='replace') as g:
        for l in g:
            if 'Batch ID' in l:
                m = rb.search(l)
                if m: b = int(m.group(1)); cur = dict(batch=b, snap_n=0, snap_ms=0.0, snap1_ms='', snap1_version='', jobs_n=0, jobs_ms=0.0, parquet_bytes='', json_dateien='', json_bytes='', checkpoint_version=''); rows.append(cur); warte = None
                continue
            if cur is None: continue
            if 'Compute snapshot for version' in l:
                m = rs.search(l)
                if m: warte = int(m.group(1))
            elif ' finished: ' in l:
                m = rj.search(l)
                if m:
                    t = float(m.group(2)) * 1000; cur['jobs_n'] += 1; cur['jobs_ms'] += t
                    if warte is not None:
                        cur['snap_n'] += 1; cur['snap_ms'] += t
                        if cur['snap1_ms'] == '': cur['snap1_ms'] = t; cur['snap1_version'] = warte
                        warte = None
            elif 'DELTA: Done' in l: warte = None
            elif 'DeltaLogFileIndex(' in l:
                m = ri.search(l)
                if m:
                    if m.group(1).lower().startswith('parquet'): cur['parquet_bytes'] = int(m.group(3))
                    else: cur['json_dateien'] = int(m.group(2)); cur['json_bytes'] = int(m.group(3))
            elif 'Loading version' in l:
                m = rl.search(l)
                if m and m.group(2): cur['checkpoint_version'] = int(m.group(2))
    F = ['batch', 'snap_n', 'snap_ms', 'snap1_ms', 'snap1_version', 'jobs_n', 'jobs_ms', 'parquet_bytes', 'json_dateien', 'json_bytes', 'checkpoint_version']
with open(out, 'w', newline='') as o:
    w = csv.DictWriter(o, fieldnames=F, extrasaction='ignore'); w.writeheader(); w.writerows(rows)
print(fmt, 'Batches', len(rows))
