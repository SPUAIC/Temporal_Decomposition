#!/usr/bin/env python3
"""Zieht aus den Driver-Logs aller Iceberg-Laeufe (mit und ohne Messung) die CommitReports des LoggingMetricsReporter, je Commit eine Zeile.
Spalten: batch (letzte Zeile '--- Processing Batch ID: N ---' davor), tab (ziel = Zieltabelle, metrik = Metriktabelle der Messung), seq (sequenceNumber),
commit_ms (totalDuration: Dauer des Commits in der Bibliothek), versuche (attempts), dateien_neu (addedDataFiles), dateien (totalDataFiles), ds_neu (addedRecords), bytes (totalFilesSizeInBytes), zeit (Zeitstempel der Logzeile).
Unvollstaendige Logs (Bildschirmausschnitte, 'scrollback') und Logs ohne CommitReport werden uebergangen.
Ausgabe: results/driverlog/commitreports/<kennung>.csv.gz und results/driverlog/commitreports_bestand.csv.  Aufruf: extract_commitreports.py [ZEITBUDGET]"""
import os, re, sys, time, glob, subprocess, csv, gzip
import laufliste as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); out = os.path.join(L.ERGEBNISSE, 'driverlog', 'commitreports'); os.makedirs(out, exist_ok=True)
rb = re.compile(rb'Processing Batch ID: (\d+)')
rc = re.compile(rb'^(\S+ \S+) .*?CommitReport\{tableName=([^,]+), snapshotId=\d+, sequenceNumber=(\d+), operation=(\w+).*?totalDuration=PT([\d.]+)S.*?attempts=CounterResult\{unit=COUNT, value=(\d+)\}, addedDataFiles=CounterResult\{unit=COUNT, value=(\d+)\}.*?totalDataFiles=CounterResult\{unit=COUNT, value=(\d+)\}.*?addedRecords=CounterResult\{unit=COUNT, value=(\d+)\}.*?totalFilesSizeInBytes=CounterResult\{unit=BYTES, value=(\d+)\}')
def logdatei(folder):
    c = [f for f in glob.glob(os.path.join(folder, '*')) if re.search(r'driver', os.path.basename(f), re.I) and 'scrollback' not in os.path.basename(f)]
    return max(c, key=os.path.getsize) if c else None
B = []
for r in sorted([r for r in L.laeufe() if r['format'] == 'iceberg'], key=lambda r: (r['messung'], r['sf'], r['mopt'], r['rep'])):
    folder = os.path.join(L.METRIKEN, r['ordner']); f = logdatei(folder); of = os.path.join(out, r['kennung'] + '.csv.gz'); d = dict(messung=r['messung'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], kennung=r['kennung'], log=os.path.basename(f) if f else '', log_bytes=os.path.getsize(f) if f else 0)
    if f and not os.path.exists(of) and time.time() - t0 + d['log_bytes'] / (8e6 if f.endswith('.gz') else 60e6) < bud:
        cmd = ('zcat' if f.endswith('.gz') else 'cat') + " '%s' | grep -a -E 'CommitReport\\{|Processing Batch ID'" % f.replace("'", "'\\''")
        p = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, bufsize=1 << 22); b = -1; rows = []
        for l in p.stdout:
            m = rb.search(l)
            if m and b'CommitReport' not in l: b = int(m.group(1)); continue
            m = rc.search(l)
            if m: g = m.groups(); rows.append([b, 'metrik' if b'metrics' in g[1] else 'ziel', int(g[2]), g[3].decode(), round(float(g[4]) * 1000, 3), int(g[5]), int(g[6]), int(g[7]), int(g[8]), int(g[9]), g[0].decode()])
        if rows:
            with gzip.open(of + '.tmp', 'wt', newline='') as fo:
                w = csv.writer(fo); w.writerow(['batch', 'tab', 'seq', 'operation', 'commit_ms', 'versuche', 'dateien_neu', 'dateien', 'ds_neu', 'bytes', 'zeit']); w.writerows(rows)
            os.replace(of + '.tmp', of)
    if os.path.exists(of):
        n = {'ziel': 0, 'metrik': 0}
        with gzip.open(of, 'rt') as fi:
            next(fi)
            for l in fi: n[l.split(',')[1]] += 1
        d.update(commits_ziel=n['ziel'], commits_metrik=n['metrik'])
    B.append(d)
with open(os.path.join(L.ERGEBNISSE, 'driverlog', 'commitreports_bestand.csv'), 'w', newline='') as fo:
    w = csv.DictWriter(fo, fieldnames=['messung', 'sf', 'mopt', 'rep', 'kennung', 'log', 'log_bytes', 'commits_ziel', 'commits_metrik']); w.writeheader(); w.writerows(B)
print('Laeufe', len(B), 'mit Auszug', sum(1 for d in B if d.get('commits_ziel')), 'Zeit %.0f s' % (time.time() - t0))
