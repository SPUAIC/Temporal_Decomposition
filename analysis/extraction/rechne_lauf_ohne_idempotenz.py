#!/usr/bin/env python3
"""Lauf ohne die zwei Optionen der Idempotenz (Lauf vom 13.12.2026).
Fuehrt die unveraenderten Skripte der Auswertung fuer diesen einen Lauf aus und haelt seine Ergebnisse getrennt von den 96 Laeufen des
Artikels unter results/lauf_ohne_idempotenz/ (gleicher Aufbau wie results/: batches_ohne, jobs, jobklassen, driverlog/delta, protokoll).
Der Lauf-Ordner 'delta/repeat sf500 mopt 160 01 no metrics notxn' passt nicht auf das Muster von laufliste.py; er zaehlt deshalb nicht
zu den 96 Laeufen, und keine Auswertung des Artikels liest ihn.
Schritte: 1 extract_kontrolllauf.py   2 extract_jobs_stages.py   3 rechne_jobklassen.py   4 extract_driverlog_delta.py   5 analyse_driverlog_delta.py
Die Schritte 3 bis 5 laufen mit einer Laufliste, die nur diesen Lauf enthaelt, und mit dem eigenen Ergebnisordner; die Regeln sind die der
Referenzlaeufe. Die Kennung wird aus dem Driver-Log gelesen (Run ID und Spark application ID). Fortsetzbar: vorhandene Ausgaben bleiben.
Aufruf: rechne_lauf_ohne_idempotenz.py"""
import os, sys, re, io, gzip, time, runpy, subprocess, contextlib
import laufliste as L
ORDNER = 'delta/repeat sf500 mopt 160 01 no metrics notxn'
F = os.path.join(L.METRIKEN, *ORDNER.split('/')); EV = os.path.join(F, 'spark_eventlog.gz'); DL = os.path.join(F, 'driver.log.gz')
assert os.path.exists(EV) and os.path.exists(DL), F
assert not L.MUSTER.match(os.path.basename(F))   # laufliste.laeufe() nimmt nur Ordner auf, die auf MUSTER passen: dieser Lauf ist nicht Teil der 96 Laeufe
kopf = b''
with gzip.open(DL, 'rb') as g:
    for z in g:
        kopf += z
        if b'Processing Batch ID' in z or len(kopf) > 4_000_000: break
run_id = re.search(rb'Run ID:\s+(\S+)', kopf).group(1).decode(); app = re.search(rb'Spark application ID:\s+(\S+)', kopf).group(1).decode()
sf = int(re.search(rb'Dataset/SF:\s+\w+ / sf(\d+)', kopf).group(1)); mopt = int(re.search(rb'maxOffsetsPerTrigger:\s+(\d+)', kopf).group(1))
variante = re.search(rb'Variant:\s+(\S+)', kopf).group(1).decode(); K = run_id + '__' + app
E2 = os.path.join(L.ERGEBNISSE, 'lauf_ohne_idempotenz')
for d in ('batches_ohne', 'jobs', 'jobklassen', os.path.join('driverlog', 'delta'), 'protokoll'): os.makedirs(os.path.join(E2, d), exist_ok=True)
LAUF = dict(format='delta', messung='ohne', sf=sf, mopt=mopt, rep=int(re.search(r'_r(\d+)_', run_id).group(1)), kennung=K, ordner=ORDNER, eventlog='spark_eventlog.gz', eventlog_bytes=os.path.getsize(EV), metrikdatei='')
print('Lauf:', K, '| Variante', variante, '| SF', sf, '| MOPT', mopt, '| Event Log %.0f MB' % (LAUF['eventlog_bytes'] / 1e6))
def prot(name): return os.path.join(E2, 'protokoll', name)

# 1 Zeitmetriken je Micro-Batch aus dem Event Log (wie rechne_laeufe.py fuer Laeufe ohne interne Messung)
out = os.path.join(E2, 'batches_ohne', K + '.csv')
if not os.path.exists(out):
    s = time.time(); p = subprocess.run([sys.executable, os.path.join(L.HIER, 'extract_kontrolllauf.py'), EV, out + '.tmp'], capture_output=True, text=True)
    if p.returncode or not os.path.exists(out + '.tmp'): raise SystemExit('FEHLER Schritt 1: ' + p.stderr[-400:])
    os.replace(out + '.tmp', out); open(prot(K + '.txt'), 'w', encoding='utf-8').write('dauer_s=%.0f\n' % (time.time() - s) + p.stdout); print('1 gerechnet: batches_ohne (%.0f s)' % (time.time() - s))
else: print('1 vorhanden: batches_ohne')

# 2 Jobs und Stage-Aggregate (wie rechne_jobs.py)
if not os.path.exists(os.path.join(E2, 'jobs', K + '_stages.csv.gz')):
    s = time.time(); p = subprocess.run([sys.executable, os.path.join(L.HIER, 'extract_jobs_stages.py'), EV, os.path.join(E2, 'jobs', K)], capture_output=True, text=True)
    if p.returncode: raise SystemExit('FEHLER Schritt 2: ' + p.stderr[-400:])
    print('2 gerechnet: jobs (%.0f s) %s' % (time.time() - s, p.stdout.strip()))
else: print('2 vorhanden: jobs')

# 3 bis 5: die unveraenderten Skripte mit einer Laufliste aus diesem einen Lauf und dem eigenen Ergebnisordner
L.ERGEBNISSE = E2; L.laeufe = lambda: [dict(LAUF)]
def lauf(skript, protokoll):
    b = io.StringIO(); alt = sys.argv; sys.argv = [skript]
    try:
        with contextlib.redirect_stdout(b): runpy.run_path(os.path.join(L.HIER, skript), run_name='__main__')
    finally:
        sys.argv = alt; open(prot(protokoll), 'w', encoding='utf-8').write(b.getvalue())
    return b.getvalue()
print('3 jobklassen:', lauf('rechne_jobklassen.py', 'rechne_jobklassen_ausgabe.txt').strip().splitlines()[-1])
print('4 driverlog:', lauf('extract_driverlog_delta.py', 'extract_driverlog_delta_ausgabe.txt').strip().splitlines()[-1])
try:
    t = lauf('analyse_driverlog_delta.py', 'analyse_driverlog_delta_ausgabe.txt'); print('5 analyse_driverlog_delta:'); print(t)
except KeyError as e:
    # Dieser Lauf enthaelt keine Snapshot-Berechnung vor dem Write, also keine Groesse der dabei gelesenen Checkpoint-Datei: das unveraenderte Skript
    # schreibt driverlog_delta_laeufe.csv und bricht dann bei der Textausgabe ab, weil die Spalten cp_* fehlen. Die Kennwerte stehen in der CSV-Datei;
    # der Vergleich mit den Referenzlaeufen steht in analyse_lauf_ohne_idempotenz.py.
    print('5 analyse_driverlog_delta.py: driverlog_delta_laeufe.csv geschrieben; Textausgabe nicht moeglich (keine Snapshot-Berechnung vor dem Write):', str(e)[:120])
