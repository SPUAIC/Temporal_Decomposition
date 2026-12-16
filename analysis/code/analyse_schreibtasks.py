#!/usr/bin/env python3
"""Langsame Schreib-Tasks: Beschreibung aus den Task-Ereignissen aller 90 Laeufe (results/schreibtasks).
Abstand = Dauer der Task minus Median der 12 Schreib-Tasks desselben Micro-Batches. Langsam = Abstand > 250 ms (Definition wie im Artikel).
1) Verteilung des Abstands.  2) Woraus der Abstand besteht (CPU, GC, uebrige Laufzeit).  3) Bindung an Partition, Host, Datenmenge.  4) Haeufigkeit nach Kalendertag, Format, Messung.
Schreibt results/schreibtasks_*.csv und abbildungen/schreibtasks_abstand.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import laufliste as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 200); E = L.ERGEBNISSE; AB = os.path.join(E, 'abbildungen'); D = []
for r in L.laeufe():
    pfad = os.path.join(E, 'schreibtasks', r['kennung'] + '.csv.gz')
    if not os.path.exists(pfad): continue          # Task-Dateien liegen fuer 90 der 96 Laeufe vor
    d = pd.read_csv(pfad)
    for k in ['format', 'messung', 'sf', 'mopt', 'rep']: d[k] = r[k]
    D.append(d[(d.batch > 0) & (d.outrecs > 0.6 * r['mopt'] / 12)])
D = pd.concat(D, ignore_index=True); key = ['format', 'messung', 'sf', 'mopt', 'rep', 'batch']; g = D.groupby(key); D['wall'] = D.finish - D.launch; D['n'] = g.wall.transform('size'); D = D[D.n == 12]; g = D.groupby(key)
D['ex'] = D.wall - g.wall.transform('median'); D['lang'] = D.ex > 250; D['rest'] = D.run - D.cpu - D.gc
for c in ['cpu', 'gc', 'rest', 'deser', 'outrecs', 'outbytes']: D[c + '_ex'] = D[c] - g[c].transform('median')
D['tag'] = pd.to_datetime(D.launch, unit='ms').dt.strftime('%Y-%m-%d')
print('Laeufe', D.groupby(key[:-1]).ngroups, '| Micro-Batches', g.ngroups, '| Schreib-Tasks', len(D), '| fehlgeschlagen oder wiederholt', int(((D.reason != 'Success') | (D.attempt > 0)).sum()), '| Locality', D.locality.value_counts().to_dict())
bins = list(range(-100, 801, 50)); H = D.groupby(['format', 'mopt']).ex.apply(lambda x: pd.Series(np.histogram(x.clip(-100, 799), bins=bins)[0] / len(x) * 100, index=bins[:-1])).unstack(); H.to_csv(os.path.join(E, 'schreibtasks_verteilung_abstand.csv'))
print('\n=== 1 Verteilung des Abstands zur Median-Task: Anteil der Schreib-Tasks je Klasse von 50 ms (%), untere Klassengrenze'); print(H.round(1).to_string())
S = D[D.lang]; print('\n=== 2 Langsame Tasks: Quantile des Abstands (ms); Median der Anteile am Abstand: CPU, GC, uebrige Laufzeit im Executor, Deserialisierung')
q = S.groupby(['format', 'mopt']).ex.quantile([.1, .25, .5, .75, .9]).unstack()
for c in ['cpu', 'gc', 'rest', 'deser']: q['anteil_' + c] = (S[c + '_ex'] / S.ex).groupby([S.format, S.mopt]).median()
q['datensaetze_verh'] = (S.outrecs / (S.outrecs - S.outrecs_ex)).groupby([S.format, S.mopt]).median(); q['bytes_verh'] = (S.outbytes / (S.outbytes - S.outbytes_ex)).groupby([S.format, S.mopt]).median(); q.to_csv(os.path.join(E, 'schreibtasks_langsam_zusammensetzung.csv')); print(q.round(3).to_string())
print('\n=== 3 Bindung: Anteil der langsamen Tasks je Partition (%; gleichverteilt waeren 8,3) und je Host gegen Anteil aller Schreib-Tasks je Host (%)')
print((S.groupby('format')['index'].value_counts(normalize=True) * 100).round(1).unstack().to_string()); hh = pd.concat({'langsam': S.groupby('format').host.value_counts(normalize=True) * 100, 'alle': D.groupby('format').host.value_counts(normalize=True) * 100}, axis=1); print(hh.round(1).to_string())
B = D.groupby(key).agg(nl=('lang', 'sum'), tag=('tag', 'first')).reset_index(); print('    Zahl langsamer Tasks je betroffenem Micro-Batch (Anteil %)'); print((B[B.nl > 0].groupby(['format', 'mopt']).nl.apply(lambda x: x.clip(upper=4).value_counts(normalize=True) * 100)).round(0).unstack().to_string())
T = D.groupby(['format', 'messung', 'tag']).agg(tasks=('lang', 'size'), anteil=('lang', 'mean'), laeufe=('rep', lambda x: 0)).reset_index(); T['laeufe'] = D.groupby(['format', 'messung', 'tag']).apply(lambda d: d.groupby(['sf', 'mopt', 'rep']).ngroups).values; T['anteil'] *= 100; T.to_csv(os.path.join(E, 'schreibtasks_tage.csv'), index=False)
print('\n=== 4 Anteil langsamer Schreib-Tasks nach Kalendertag (UTC), %'); print(T.round(1).to_string(index=False))
print('    Spanne ueber die Tage:', T.groupby(['format', 'messung']).anteil.agg(['min', 'median', 'max']).round(1).to_dict('index'))
print('    nur MOPT 160k und 640k (Kriterium trennscharf):'); T2 = D[D.mopt < 2e6].groupby(['format', 'messung', 'tag']).lang.mean().mul(100); print(T2.groupby(level=[0, 1]).agg(['min', 'median', 'max']).round(1).to_string())
Z = (D.groupby(['format', 'messung', 'mopt', 'sf', 'rep']).lang.mean() * 100).groupby(level=[0, 1, 2, 3]).agg(['min', 'median', 'max']); Z.to_csv(os.path.join(E, 'schreibtasks_zellen.csv')); print('\n=== 5 Anteil langsamer Tasks je Zelle (Median und Spanne der drei Laeufe, %)'); print(Z.round(1).unstack('sf').to_string())
fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); x = np.array(bins[:-1]) + 25
for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
    for mo, ls, lab in [(160000, 'solid', '160k'), (640000, (0, (4, 2)), '640k'), (2560000, (0, (1, 1)), '2.56M')]: ax[i].plot(x, H.loc[(f, mo)].values, color='black', linestyle=ls, linewidth=0.9, label=lab)
    ax[i].set_yscale('log'); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('task duration minus median task of the micro-batch (ms)', fontsize=8); ax[i].tick_params(labelsize=8); ax[i].grid(linewidth=0.3)
ax[0].set_ylabel('share of write tasks (%)', fontsize=9); ax[0].legend(fontsize=8, frameon=False, title='MOPT', title_fontsize=8); fig.tight_layout(); fig.savefig(os.path.join(AB, 'schreibtasks_abstand.png'), dpi=300); plt.close(fig)
