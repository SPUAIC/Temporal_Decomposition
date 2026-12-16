#!/usr/bin/env python3
"""Zustandsabfragen der Messung im Prozess, einzeln nach Abfrage (Lesepfad, RQ2).
Quelle: results/jobs/<kennung>_jobs.csv.gz (Jobs je Batch aus dem Event Log), Laeufe mit Messung.
Zuordnung ueber die Reihenfolge der SQL-Ausfuehrungen nach dem Append, wie sie der Collector ausloest:
 Iceberg: S | snapshots (letzter Snapshot) | entries (Dateien des Snapshots) | SHOW TBLPROPERTIES | S | S | snapshots (Zeile) | manifests | snapshots (Zeile) | snapshots (Zeile) | S | Metrikzeile
 Delta:   DESCRIBE HISTORY = Jobs mit einer Stage zu 80 Tasks vor dem Schreiben der Metrikzeile; je einer davon je Aufruf.
Batches, deren Jobfolge nicht dem Muster entspricht, werden gezaehlt und ausgelassen.
Schreibt results/zustandsabfragen_einzeln_batches.csv.gz, ..._laeufe.csv, ..._zellen.csv."""
import os, sys, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE; pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40); R = []; aus = []
MUST = [1, 1, 2, 2, 1, 1, 1, 2, 1, 1, 1]; NAME = ['S', 'snap_letzter', 'entries', 'tblprops', 'S', 'S', 'snap_zeile1', 'manifests', 'snap_zeile2', 'snap_zeile3', 'S']
for r in [r for r in L.laeufe() if r['messung'] == 'mit' and (len(sys.argv) < 2 or r['sf'] == int(sys.argv[1]))]:
    j = pd.read_csv(os.path.join(E, 'jobs', r['kennung'] + '_jobs.csv.gz')); j = j[j.batch.notna()].copy(); j['dur'] = j.end - j.submit; j['stages'] = j.stages.astype(str); j['desc'] = j.desc.astype(str); ok = 0; nein = 0
    for b, g in j.groupby('batch'):
        g = g.sort_values('submit'); o = dict(format=r['format'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], batch=int(b))
        if r['format'] == 'iceberg':
            w = np.flatnonzero(g.desc.str.contains('Iceberg Write').values)
            if len(w) != 1: nein += 1; continue
            q = g.iloc[w[0] + 1:]; q = q[~q.stages.str.contains('saveAsTable')]; cnt = q.groupby('sqlexec', sort=False).size().tolist()
            if cnt != MUST: nein += 1; continue
            d = q.groupby('sqlexec', sort=False).dur.sum().values; nt = q.groupby('sqlexec', sort=False).stages.first().values
            for n, v in zip(NAME, d):
                if n != 'S': o[n] = v
            o['entries_tasks'] = int(nt[2].split('|')[0].split(':')[1]); o['snap_summe'] = o['snap_letzter'] + o['snap_zeile1'] + o['snap_zeile2'] + o['snap_zeile3']
        else:
            m = np.flatnonzero(g.stages.str.contains('saveAsTable').values & ~g.desc.str.contains('Write').values)
            w = np.flatnonzero(g.desc.str.contains('Delta Write').values)
            if len(w) == 0: nein += 1; continue
            q = g.iloc[w[-1] + 1:]; s = np.flatnonzero(q.stages.str.contains('saveAsTable').values); q = q.iloc[:s[0]] if len(s) else q
            h = q[q.stages.str.match(r'^\d+:80:\$anonfun\$recordDeltaOper[^|]*$')]
            if len(h) != 2: nein += 1; continue
            o['history1'] = h.dur.iloc[0]; o['history2'] = h.dur.iloc[1]; o['history_summe'] = h.dur.sum(); o['pos'] = int(b) % 10
        R.append(o); ok += 1
    aus.append((r['format'], r['sf'], r['mopt'], r['rep'], ok, nein))
D = pd.DataFrame(R); D = D[D.batch > 0]; D.to_csv(os.path.join(E, 'zustandsabfragen_einzeln_batches.csv.gz'), index=False)
A = pd.DataFrame(aus, columns=['format', 'sf', 'mopt', 'rep', 'zugeordnet', 'ausgelassen']); print('Zuordnung: zugeordnet', A.zugeordnet.sum(), 'ausgelassen', A.ausgelassen.sum()); print(A.groupby('format')[['zugeordnet', 'ausgelassen']].sum())
def st(d, y, w=250):
    c = d.groupby(d.batch // w)[y].median().dropna()
    if len(c) < 3: return np.nan
    return np.polyfit(c.index * w + w / 2, c.values, 1)[0] * 1000
O = []
for (f, sf, mo, rep), g in D.groupby(['format', 'sf', 'mopt', 'rep']):
    cols = ['snap_letzter', 'snap_zeile1', 'snap_zeile2', 'snap_zeile3', 'snap_summe', 'entries', 'manifests', 'tblprops'] if f == 'iceberg' else ['history1', 'history2', 'history_summe']
    for c in cols:
        O.append(dict(format=f, sf=sf, mopt=mo, rep=rep, abfrage=c, n=len(g), commits=g.batch.max(), anfang=g[g.batch <= 100][c].median(), ende=g[g.batch > g.batch.max() - 100][c].median(), steigung=st(g, c), median=g[c].median()))
O = pd.DataFrame(O); O.to_csv(os.path.join(E, 'zustandsabfragen_einzeln_laeufe.csv'), index=False)
Z = O.groupby(['format', 'sf', 'mopt', 'abfrage']).agg(laeufe=('rep', 'size'), commits=('commits', 'median'), anfang=('anfang', 'median'), ende=('ende', 'median'), steigung=('steigung', 'median'), st_min=('steigung', 'min'), st_max=('steigung', 'max')).round(1)
Z.to_csv(os.path.join(E, 'zustandsabfragen_einzeln_zellen.csv')); print(Z.to_string())
