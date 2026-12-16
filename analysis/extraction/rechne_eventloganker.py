#!/usr/bin/env python3
"""Wendet die Auswertung der Kontrolllaeufe (Anker nur aus dem Event Log, extract_eventloganker.py) auf die Laeufe MIT interner Messung bei SF 50 und bei SF 500 mit MOPT 160k an,
damit der Vergleich mit/ohne Messung (RQ3) auf denselben Ankerdefinitionen beruht.
Ausgabe: results/batches_mit_eventloganker/<kennung>.csv.   Aufruf: rechne_eventloganker.py [ZEITBUDGET]"""
import os, sys, time, subprocess
import laufliste as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); out = os.path.join(L.ERGEBNISSE, 'batches_mit_eventloganker'); os.makedirs(out, exist_ok=True); H = os.path.dirname(os.path.abspath(__file__))
for r in sorted([r for r in L.laeufe() if r['messung'] == 'mit' and (r['sf'] == 50 or (r['sf'] == 500 and r['mopt'] == 160000))], key=lambda r: r['eventlog_bytes']):
    of = os.path.join(out, r['kennung'] + '.csv')
    if os.path.exists(of) or time.time() - t0 > bud: continue
    tmp = of + '.tmp'; p = subprocess.run([sys.executable, os.path.join(H, 'extract_eventloganker.py'), L.pfad(r, 'eventlog'), tmp], capture_output=True, text=True)
    open(os.path.join(out, r['kennung'] + '.log'), 'w').write(p.stdout + p.stderr)
    if p.returncode == 0 and os.path.exists(tmp): os.replace(tmp, of)
    print(r['format'], r['mopt'], r['rep'], 'rc', p.returncode, '%.0f s' % (time.time() - t0), flush=True)
