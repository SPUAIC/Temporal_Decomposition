#!/usr/bin/env python3
"""Fassung mit Ankern aus dem Event Log in allen Laeufen (Weg a, 6.12.2026): erzeugt aus analyse_unsicherheit.py durch Ersetzen des Einlesens (daten_ev.lade) und der Ausgabenamen (Endung _ev). Rechnung unveraendert.
Unsicherheit der Anpassungen: jede Anpassung je Lauf bzw. je Wiederholung getrennt, berichtet als Spanne ueber die drei Laeufe.
a) RQ1: phys. Write gegen Datensaetze, je Wiederholung eine Anpassung ueber die 12 Zellen (Commits 1-55; alle Batches; ohne Batches mit langsamer Schreib-Task).
b) RQ2: Steigung gegen Commits je Lauf (SF 500 und SF 200), kleinste Quadrate und Theil-Sen auf Klassenmedianen; Delta ohne Position 9.
c) RQ2: Steigung des Zyklus-Batches (Position 9) je Lauf.
Schreibt results/unsicherheit_*.csv."""
import os, pandas as pd, numpy as np, itertools, warnings; warnings.filterwarnings('ignore')
import laufliste as L
import daten_ev as EV
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.ERGEBNISSE; W = {160000: 100, 640000: 25, 2560000: 10}
def ts(x, y):
    s = [(y[j] - y[i]) / (x[j] - x[i]) for i, j in itertools.combinations(range(len(x)), 2)]; return np.median(s)
A = []; S = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    d = EV.lade(r, usecols=['batch', 'rc', 'preWrite', 'physWrite', 'postWrite', 'append', 'd_A_v', 'd_A_n', 'w_max', 'w_med']); d = d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])]; k = dict(format=r['format'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'])
    A.append({**k, 'rc': d.rc.median(), 'phys_alle': d.physWrite.median(), 'phys_55': d[d.batch <= 55].physWrite.median(), 'phys_ohne': d[(d.w_max - d.w_med) <= 250].physWrite.median(), 'app_55': d[d.batch <= 55].append.median()})
    if r['sf'] in (200, 500):
        g = d[d.batch % 10 != 9] if r['format'] == 'delta' else d; w = W[r['mopt']]; c = g.assign(kk=g.batch // w * w + w / 2).groupby('kk')[['preWrite', 'physWrite', 'postWrite', 'd_A_v']].median(); n = g.assign(kk=g.batch // w * w + w / 2).groupby('kk').size(); c = c[n >= 0.8 * w]
        for y in c.columns: S.append({**k, 'groesse': y, 'pos': 'ohne 9', 'ols': np.polyfit(c.index, c[y].values, 1)[0] * 1000, 'theilsen': ts(c.index.values, c[y].values) * 1000, 'klassen': len(c)})
        if r['format'] == 'delta':
            g = d[d.batch % 10 == 9]; w = w * 10; c = g.assign(kk=g.batch // w * w + w / 2).groupby('kk')[['postWrite', 'd_A_n']].median()
            if len(c) >= 4:
                for y in c.columns: S.append({**k, 'groesse': y, 'pos': '9', 'ols': np.polyfit(c.index, c[y].values, 1)[0] * 1000, 'theilsen': ts(c.index.values, c[y].values) * 1000, 'klassen': len(c)})
A = pd.DataFrame(A); S = pd.DataFrame(S); F = []
for (f, rep), g in A.groupby(['format', 'rep']):
    for c in ['phys_55', 'phys_alle', 'phys_ohne', 'app_55']: b, a = np.polyfit(g.rc, g[c], 1); F.append(dict(format=f, rep=rep, auswahl=c, a_ms=a, b_us=b * 1000, r2=np.corrcoef(g.rc, g[c])[0, 1] ** 2))
F = pd.DataFrame(F); F.to_csv(os.path.join(E, 'unsicherheit_rq1_ev.csv'), index=False); S.to_csv(os.path.join(E, 'unsicherheit_rq2_ev.csv'), index=False)
print('=== a) RQ1: Anpassung je Wiederholung (12 Zellen): Achsenabschnitt ms, Steigung µs je Datensatz, R2 — Minimum, Median, Maximum der drei Wiederholungen')
print(F.groupby(['format', 'auswahl'])[['a_ms', 'b_us', 'r2']].agg(['min', 'median', 'max']).round(3).to_string())
print('\n=== b) RQ2: Steigung je Lauf, ms je 1000 Commits — Minimum, Median, Maximum der drei Laeufe; kleinste Quadrate (ols) und Theil-Sen')
print(S[S.pos == 'ohne 9'].groupby(['format', 'groesse', 'mopt', 'sf'])[['ols', 'theilsen']].agg(['min', 'median', 'max']).round(1).to_string())
print('\n=== c) Zyklus-Batch (Position 9, Delta): Steigung je Lauf, ms je 1000 Commits'); print(S[S.pos == '9'].groupby(['groesse', 'mopt', 'sf'])[['ols', 'theilsen', 'klassen']].agg(['min', 'median', 'max']).round(1).to_string())
