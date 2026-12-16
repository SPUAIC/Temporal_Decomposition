#!/usr/bin/env python3
"""Zeiten, die nur durch die Messung im Prozess entstehen, ueber alle 72 Laeufe mit Messung (Quelle: results/jobklassen und metrics_ingestion*.csv):
Q  = Summe der Job-Laufzeiten der Abfragen des Tabellenzustands je Batch;  S = Lesen des Batches aus Kafka (vor/nach dem Append);  D_rest = Zeit im Callback ohne laufenden Job.
Zellenwert = Median der Laufmediane; Spanne = Minimum und Maximum der Laeufe. Steigungen je Lauf aus Klassenmedianen (100 Commits). Schreibt results/interne_zeiten_q*.csv."""
import os, glob, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 300); E = L.ERGEBNISSE; W = E
while not os.path.isdir(os.path.join(W, 'iceberg')): W = os.path.dirname(W)
D = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'trig', 'append', 'd_S_pre', 'd_S_post', 'd_Q', 'd_M', 'n_Q', 'n_M', 'n_S_pre', 'n_S_post', 'D_rest', 'postWrite'])
    m = pd.read_csv(glob.glob(os.path.join(W, r['ordner'], 'metrics_ingestion*.csv'))[0], usecols=lambda c: c in ['micro_batch_id', 'manifest_file_count', 'manifest_total_size_mib', 'metrics_overhead_collect_ms']).rename(columns={'micro_batch_id': 'batch'})
    d = j.merge(m, on='batch', how='left'); d = d[(d.batch > 0) & (d.rc > 0.6 * int(r['mopt']))].copy()
    for k in ['format', 'sf', 'mopt', 'rep']: d[k] = r[k] if k == 'format' else int(r[k])
    D.append(d)
D = pd.concat(D, ignore_index=True); G = ['format', 'sf', 'mopt']; print('Laeufe', D.groupby(G + ['rep']).ngroups, 'Batches', len(D)); Y = ['d_Q', 'n_Q', 'd_S_pre', 'd_S_post', 'd_M', 'D_rest']
q = D.groupby(G + ['rep'])[Y + ['trig']].median(); g = q.groupby(level=[0, 1, 2]); Z = g.median(); Z['d_Q_min'] = g.d_Q.min(); Z['d_Q_max'] = g.d_Q.max(); Z['Q_anteil_trig_pct'] = 100 * Z.d_Q / Z.trig; Z.to_csv(os.path.join(E, 'interne_zeiten_q_zellen.csv')); print('\n=== Zellenwerte (ms)'); print(Z.round(1).to_string())
print('\n=== Abfragen des Tabellenzustands (Q): Steigung je Lauf, Laeufe ab 800 Commits; Median und Spanne der drei Laeufe'); S = []
for (f, sf, mopt, rep), h in D.groupby(G + ['rep']):
    if h.batch.max() < 800: continue
    o = dict(format=f, sf=sf, mopt=mopt, rep=rep, commits=h.batch.max())
    for y in ['d_Q', 'D_rest', 'd_S_post', 'd_M']:
        c = h.assign(k=h.batch // 100 * 100 + 50).groupby('k')[y].median(); s, a = np.polyfit(c.index, c.values, 1); o[y + '_a'] = a; o[y + '_b'] = s * 1000; o[y + '_r2'] = np.corrcoef(c.index, c.values)[0, 1] ** 2
    S.append(o)
S = pd.DataFrame(S); S.to_csv(os.path.join(E, 'interne_zeiten_q_steigungen.csv'), index=False); print(S.groupby(G)[['commits', 'd_Q_a', 'd_Q_b', 'd_Q_r2', 'D_rest_a', 'D_rest_b', 'd_S_post_b', 'd_M_b']].agg(['median', 'min', 'max']).round(1).to_string())
print('\n=== Q bei gleicher Zahl der Commits ueber Batchgroessen und Skalierungsfaktoren (Median je Commit-Fenster, alle Laeufe der Zelle)')
for lo, hi in [(1, 50), (150, 220), (800, 899), (1700, 1799), (3400, 3599), (8500, 8999)]:
    x = D[(D.batch >= lo) & (D.batch <= hi)]; t = x.groupby(G).d_Q.median().unstack(['sf', 'mopt']).round(0); print('  Commits %d-%d' % (lo, hi)); print(t.to_string())
print('\n=== Iceberg: Q gegen Zustandsgroessen je Lauf (SF 500): Q = a + b*MiB + c*Manifestzahl')
for (mopt, rep), h in D[(D.format == 'iceberg') & (D.sf == 500)].groupby(['mopt', 'rep']):
    h = h.dropna(subset=['manifest_total_size_mib']); X = np.column_stack([np.ones(len(h)), h.manifest_total_size_mib, h.manifest_file_count]); b, *_ = np.linalg.lstsq(X, h.d_Q, rcond=None); r2 = 1 - ((h.d_Q - X @ b) ** 2).sum() / ((h.d_Q - h.d_Q.mean()) ** 2).sum()
    print('  MOPT %7d r%d: a %.0f ms | %.1f ms je MiB | %.2f ms je Manifest | R2 %.2f | r(Q, Manifestzahl) %.2f | r(Q, MiB) %.2f' % (mopt, rep, b[0], b[1], b[2], r2, np.corrcoef(h.manifest_file_count, h.d_Q)[0, 1], np.corrcoef(h.manifest_total_size_mib, h.d_Q)[0, 1]))
x = D[(D.sf == 500) & (D.mopt == 160000)]; print('\n=== SF 500/160k je 1000 Commits (Median der Laeufe): Q und Zeit nach dem Write'); print(x.assign(k=x.batch // 1000).groupby(['format', 'rep', 'k'])[['d_Q', 'postWrite', 'D_rest']].median().groupby(level=[0, 2]).median().unstack('k').round(0).to_string())
print('\n=== Delta: Q nach Position im Zehnerzyklus (SF 500/160k)'); print(x[x.format == 'delta'].groupby(x.batch % 10)[['d_Q', 'n_Q']].median().round(0).T.to_string())
