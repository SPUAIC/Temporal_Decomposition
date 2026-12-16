#!/usr/bin/env python3
"""Slow write tasks: description from the task events of all 90 runs (results/write_tasks).
Distance = duration of the task minus median of the 12 write tasks of the same micro-batch. Slow = distance > 250 ms (definition as in the article).
1) Distribution of the distance.  2) What the distance consists of (CPU, GC, other run time).  3) Tie to partition, host, data volume.  4) Frequency by calendar day, format, instrumentation.
Writes results/write_tasks_*.csv and figures/write_tasks_distance.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import run_list as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 200); E = L.RESULTS; AB = os.path.join(E, 'figures'); D = []
for r in L.runs():
    path_of = os.path.join(E, 'write_tasks', r['run_key'] + '.csv.gz')
    if not os.path.exists(path_of): continue          # task files exist for 90 of the 96 runs
    d = pd.read_csv(path_of)
    for k in ['format', 'run_type', 'sf', 'mopt', 'rep']: d[k] = r[k]
    D.append(d[(d.batch > 0) & (d.outrecs > 0.6 * r['mopt'] / 12)])
D = pd.concat(D, ignore_index=True); key = ['format', 'run_type', 'sf', 'mopt', 'rep', 'batch']; g = D.groupby(key); D['wall'] = D.finish - D.launch; D['n'] = g.wall.transform('size'); D = D[D.n == 12]; g = D.groupby(key)
D['ex'] = D.wall - g.wall.transform('median'); D['long'] = D.ex > 250; D['rest'] = D.run - D.cpu - D.gc
for c in ['cpu', 'gc', 'rest', 'deser', 'outrecs', 'outbytes']: D[c + '_ex'] = D[c] - g[c].transform('median')
D['day'] = pd.to_datetime(D.launch, unit='ms').dt.strftime('%Y-%m-%d')
print('runs', D.groupby(key[:-1]).ngroups, '| Micro-Batches', g.ngroups, '| write tasks', len(D), '| failed or repeated', int(((D.reason != 'Success') | (D.attempt > 0)).sum()), '| Locality', D.locality.value_counts().to_dict())
bins = list(range(-100, 801, 50)); H = D.groupby(['format', 'mopt']).ex.apply(lambda x: pd.Series(np.histogram(x.clip(-100, 799), bins=bins)[0] / len(x) * 100, index=bins[:-1])).unstack(); H.to_csv(os.path.join(E, 'write_tasks_distribution_distance.csv'))
print('\n=== 1 Distribution of the distance to the median task: share of write tasks per bin of 50 ms (%), lower bin limit'); print(H.round(1).to_string())
S = D[D.long]; print('\n=== 2 Slow tasks: quantiles of the distance (ms); median of the shares in the distance: CPU, GC, other run time in the executor, deserialization')
q = S.groupby(['format', 'mopt']).ex.quantile([.1, .25, .5, .75, .9]).unstack()
for c in ['cpu', 'gc', 'rest', 'deser']: q['share_' + c] = (S[c + '_ex'] / S.ex).groupby([S.format, S.mopt]).median()
q['records_ratio'] = (S.outrecs / (S.outrecs - S.outrecs_ex)).groupby([S.format, S.mopt]).median(); q['bytes_ratio'] = (S.outbytes / (S.outbytes - S.outbytes_ex)).groupby([S.format, S.mopt]).median(); q.to_csv(os.path.join(E, 'write_tasks_slow_composition.csv')); print(q.round(3).to_string())
print('\n=== 3 Tie: share of slow tasks per partition (%; uniform would be 8.3) and per host against share of all write tasks per host (%)')
print((S.groupby('format')['index'].value_counts(normalize=True) * 100).round(1).unstack().to_string()); hh = pd.concat({'slow': S.groupby('format').host.value_counts(normalize=True) * 100, 'all': D.groupby('format').host.value_counts(normalize=True) * 100}, axis=1); print(hh.round(1).to_string())
B = D.groupby(key).agg(nl=('long', 'sum'), day=('day', 'first')).reset_index(); print('    number of slow tasks per affected micro-batch (share %)'); print((B[B.nl > 0].groupby(['format', 'mopt']).nl.apply(lambda x: x.clip(upper=4).value_counts(normalize=True) * 100)).round(0).unstack().to_string())
T = D.groupby(['format', 'run_type', 'day']).agg(tasks=('long', 'size'), share=('long', 'mean'), runs=('rep', lambda x: 0)).reset_index(); T['runs'] = D.groupby(['format', 'run_type', 'day']).apply(lambda d: d.groupby(['sf', 'mopt', 'rep']).ngroups).values; T['share'] *= 100; T.to_csv(os.path.join(E, 'write_tasks_days.csv'), index=False)
print('\n=== 4 Share of slow write tasks by calendar day (UTC), %'); print(T.round(1).to_string(index=False))
print('    range over the days:', T.groupby(['format', 'run_type']).share.agg(['min', 'median', 'max']).round(1).to_dict('index'))
print('    only MOPT 160k and 640k (criterion separates clearly):'); T2 = D[D.mopt < 2e6].groupby(['format', 'run_type', 'day']).long.mean().mul(100); print(T2.groupby(level=[0, 1]).agg(['min', 'median', 'max']).round(1).to_string())
Z = (D.groupby(['format', 'run_type', 'mopt', 'sf', 'rep']).long.mean() * 100).groupby(level=[0, 1, 2, 3]).agg(['min', 'median', 'max']); Z.to_csv(os.path.join(E, 'write_tasks_cells.csv')); print('\n=== 5 Share of slow tasks per cell (median and range of the three runs, %)'); print(Z.round(1).unstack('sf').to_string())
fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); x = np.array(bins[:-1]) + 25
for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
    for mo, ls, lab in [(160000, 'solid', '160k'), (640000, (0, (4, 2)), '640k'), (2560000, (0, (1, 1)), '2.56M')]: ax[i].plot(x, H.loc[(f, mo)].values, color='black', linestyle=ls, linewidth=0.9, label=lab)
    ax[i].set_yscale('log'); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('task duration minus median task of the micro-batch (ms)', fontsize=8); ax[i].tick_params(labelsize=8); ax[i].grid(linewidth=0.3)
ax[0].set_ylabel('share of write tasks (%)', fontsize=9); ax[0].legend(fontsize=8, frameon=False, title='MOPT', title_fontsize=8); fig.tight_layout(); fig.savefig(os.path.join(AB, 'write_tasks_distance.png'), dpi=300); plt.close(fig)
