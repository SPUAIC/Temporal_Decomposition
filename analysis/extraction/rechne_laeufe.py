#!/usr/bin/env python3
"""Rechnet die Zeitmetriken je Micro-Batch fuer alle Laeufe neu aus den Lauf-Ordnern (fortsetzbar).
Mit Messung:  extract_time_metrics.py  -> results/batches_mit/<kennung>.csv
Ohne Messung: extract_kontrolllauf.py  -> results/batches_ohne/<kennung>.csv
Aufruf: rechne_laeufe.py [ZEITBUDGET_SEKUNDEN]"""
import os, sys, time, subprocess, json
import laufliste as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); H = L.HIER; E = L.ERGEBNISSE
for d in ('batches_mit', 'batches_ohne', 'protokoll'): os.makedirs(os.path.join(E, d), exist_ok=True)
runs = sorted(L.laeufe(), key=lambda r: r['eventlog_bytes']); neu = 0; offen = 0
for r in runs:
    sub = 'batches_mit' if r['messung'] == 'mit' else 'batches_ohne'; out = os.path.join(E, sub, r['kennung'] + '.csv'); log = os.path.join(E, 'protokoll', r['kennung'] + '.txt')
    if os.path.exists(out) and os.path.exists(log): continue
    est = r['eventlog_bytes'] / 25e6 + 5
    if time.time() - t0 + est > bud: offen += 1; continue
    tmp = out + '.tmp'
    if r['messung'] == 'mit':
        cmd = [sys.executable, os.path.join(H, 'extract_time_metrics.py'), '--format', r['format'], '--eventlog', L.pfad(r, 'eventlog'), '--metrics-csv', L.pfad(r, 'metrikdatei'), '--out', tmp]
    else:
        cmd = [sys.executable, os.path.join(H, 'extract_kontrolllauf.py'), L.pfad(r, 'eventlog'), tmp]
    s = time.time(); p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode or not os.path.exists(tmp): print('FEHLER', r['kennung'], p.stderr[-300:]); offen += 1; continue
    os.replace(tmp, out); open(log, 'w', encoding='utf-8').write('dauer_s=%.0f\n' % (time.time() - s) + p.stdout); neu += 1
fert = sum(1 for r in runs if os.path.exists(os.path.join(E, 'batches_mit' if r['messung'] == 'mit' else 'batches_ohne', r['kennung'] + '.csv')))
print('Laeufe', len(runs), 'neu gerechnet', neu, 'fertig', fert, 'offen', len(runs) - fert, 'Zeit %.0f s' % (time.time() - t0))
