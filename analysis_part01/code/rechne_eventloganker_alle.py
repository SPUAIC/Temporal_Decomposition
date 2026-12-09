#!/usr/bin/env python3
"""Wie rechne_eventloganker.py, aber fuer ALLE Laeufe mit interner Messung (Abgleich der Anker aus dem Prozess mit den Ankern
aus dem Event Log fuer alle 72 Laeufe). Vorhandene Ausgaben werden uebersprungen. Mehrere Event Logs gleichzeitig.
Ausgabe: results/batches_mit_eventloganker/<kennung>.csv, Fortschritt in _fortschritt.txt.   Aufruf: rechne_eventloganker_alle.py [PROZESSE]"""
import os, sys, time, subprocess
from multiprocessing import Pool
import laufliste as L
out = os.path.join(L.ERGEBNISSE, 'batches_mit_eventloganker'); os.makedirs(out, exist_ok=True); H = os.path.dirname(os.path.abspath(__file__)); FORT = os.path.join(out, '_fortschritt.txt'); T0 = time.time()
def einer(r):
    of = os.path.join(out, r['kennung'] + '.csv')
    if os.path.exists(of): return
    t = time.time(); tmp = of + '.tmp'; p = subprocess.run([sys.executable, os.path.join(H, 'extract_eventloganker.py'), L.pfad(r, 'eventlog'), tmp], capture_output=True, text=True)
    open(os.path.join(out, r['kennung'] + '.log'), 'w').write(p.stdout + p.stderr)
    if p.returncode == 0 and os.path.exists(tmp): os.replace(tmp, of)
    open(FORT, 'a').write('%s sf%s mopt%s r%s rc=%d %.0f s (seit Start %.0f s, %.0f MB)\n' % (r['format'], r['sf'], r['mopt'], r['rep'], p.returncode, time.time() - t, time.time() - T0, int(r['eventlog_bytes']) / 1e6))
if __name__ == '__main__':
    rs = sorted([r for r in L.laeufe() if r['messung'] == 'mit' and not os.path.exists(os.path.join(out, r['kennung'] + '.csv'))], key=lambda r: int(r['eventlog_bytes']))
    open(FORT, 'a').write('--- Start %s, offen %d\n' % (time.strftime('%Y-%m-%d %H:%M:%S'), len(rs)))
    with Pool(int(sys.argv[1]) if len(sys.argv) > 1 else 2) as p: p.map(einer, rs, chunksize=1)
    open(FORT, 'a').write('--- Ende %s\n' % time.strftime('%Y-%m-%d %H:%M:%S'))
