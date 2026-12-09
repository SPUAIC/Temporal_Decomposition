#!/usr/bin/env python3
"""Liest fuer alle Laeufe Jobs und Stage-Aggregate neu aus den Event Logs (fortsetzbar, aufteilbar).
Ausgabe: results/jobs/<kennung>_jobs.csv.gz und <kennung>_stages.csv.gz
Aufruf: rechne_jobs.py [ZEITBUDGET_SEKUNDEN] [i/n]"""
import os, sys, time, subprocess
import laufliste as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); out = os.path.join(L.ERGEBNISSE, 'jobs'); os.makedirs(out, exist_ok=True)
runs = sorted(L.laeufe(), key=lambda r: r['eventlog_bytes']); fertig = lambda r: os.path.exists(os.path.join(out, r['kennung'] + '_stages.csv.gz'))
todo = [r for r in runs if not fertig(r)]
if len(sys.argv) > 2: i, n = map(int, sys.argv[2].split('/')); todo = todo[i::n]
neu = 0
for r in todo:
    if time.time() - t0 + r['eventlog_bytes'] / 28e6 + 3 > bud: continue
    p = subprocess.run([sys.executable, os.path.join(L.HIER, 'extract_jobs_stages.py'), L.pfad(r, 'eventlog'), os.path.join(out, r['kennung'])], capture_output=True, text=True); neu += 1
    if p.returncode: print('FEHLER', r['kennung'], p.stderr[-300:])
print('Laeufe', len(runs), 'neu', neu, 'offen', sum(1 for r in runs if not fertig(r)), 'Zeit %.0f s' % (time.time() - t0))
