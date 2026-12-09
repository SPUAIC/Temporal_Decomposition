#!/usr/bin/env python3
"""Schreib-Tasks je Micro-Batch aus dem Event Log: je Task Partition (Index), Executor, Host, Start, Ende, Laufzeit, CPU, GC, Deserialisierung, geschriebene Datensaetze und Bytes.
Schreib-Task = Task mit mindestens 1000 geschriebenen Datensaetzen. Zuordnung zum Batch ueber die Stage des Jobs (streaming.sql.batchId).
Aufruf: extract_schreibtasks.py EVENTLOG.gz AUSGABE.csv.gz [ZEITBUDGET_S]   (bei Zeitbudget wird nur der Anfang des Laufs gelesen)"""
import gzip, json, sys, time, csv
src, out = sys.argv[1], sys.argv[2]; bud = float(sys.argv[3]) if len(sys.argv) > 3 else 1e9; t0 = time.time(); st = {}; n = 0; voll = 1
with gzip.open(src, 'rt') as g, gzip.open(out + '.tmp', 'wt', newline='') as o:
    w = csv.writer(o); w.writerow(['batch', 'stage', 'index', 'attempt', 'exec', 'host', 'locality', 'launch', 'finish', 'run', 'cpu', 'gc', 'deser', 'resser', 'getres', 'outrecs', 'outbytes', 'inrecs', 'reason'])
    for i, l in enumerate(g):
        k = l[10:40]
        if k.startswith('SparkListenerJobStart'):
            e = json.loads(l); b = e.get('Properties', {}).get('streaming.sql.batchId')
            if b is not None:
                for s in e['Stage IDs']: st[s] = int(b)
        elif k.startswith('SparkListenerTaskEnd'):
            if '"Records Written":0' in l or '"Records Written"' not in l: continue
            e = json.loads(l); tm = e.get('Task Metrics') or {}; om = tm.get('Output Metrics') or {}
            if om.get('Records Written', 0) < 1000: continue
            ti = e['Task Info']; w.writerow([st.get(e['Stage ID'], -1), e['Stage ID'], ti['Index'], ti['Attempt'], ti['Executor ID'], ti['Host'], ti.get('Locality', ''), ti['Launch Time'], ti['Finish Time'], tm.get('Executor Run Time', 0), round(tm.get('Executor CPU Time', 0) / 1e6, 1), tm.get('JVM GC Time', 0), tm.get('Executor Deserialize Time', 0), tm.get('Result Serialization Time', 0), ti.get('Getting Result Time', 0), om.get('Records Written', 0), om.get('Bytes Written', 0), (tm.get('Input Metrics') or {}).get('Records Read', 0), e['Task End Reason']['Reason']]); n += 1
        if i % 20000 == 0 and time.time() - t0 > bud: voll = 0; break
import os; os.replace(out + '.tmp', out); print('tasks', n, 'vollstaendig', voll, '%.0f s' % (time.time() - t0))
