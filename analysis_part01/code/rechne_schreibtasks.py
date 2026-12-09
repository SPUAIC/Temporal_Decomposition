#!/usr/bin/env python3
"""Ruft extract_schreibtasks.py fuer alle 90 Laeufe auf (kleinste zuerst). Laeufe mit grossem Event Log werden nur am Anfang gelesen (Zeitbudget je Lauf).
Ausgabe: results/schreibtasks/<kennung>.csv.gz und .log.   Aufruf: rechne_schreibtasks.py [BUDGET_JE_LAUF_S] [GESAMTBUDGET_S]"""
import os, sys, time, subprocess
import laufliste as L
bl = sys.argv[1] if len(sys.argv) > 1 else '150'; bg = float(sys.argv[2]) if len(sys.argv) > 2 else 1e9; t0 = time.time(); out = os.path.join(L.ERGEBNISSE, 'schreibtasks'); os.makedirs(out, exist_ok=True); H = os.path.dirname(os.path.abspath(__file__))
for r in sorted(L.laeufe(), key=lambda r: r['eventlog_bytes']):
    of = os.path.join(out, r['kennung'] + '.csv.gz')
    if os.path.exists(of) or time.time() - t0 > bg: continue
    p = subprocess.run([sys.executable, os.path.join(H, 'extract_schreibtasks.py'), L.pfad(r, 'eventlog'), of, bl], capture_output=True, text=True); open(of.replace('.csv.gz', '.log'), 'w').write(p.stdout + p.stderr)
    print(r['format'], r['messung'], r['sf'], r['mopt'], r['rep'], p.stdout.strip()[-60:], p.stderr.strip()[-200:], flush=True)
