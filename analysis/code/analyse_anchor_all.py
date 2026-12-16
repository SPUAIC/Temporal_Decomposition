#!/usr/bin/env python3
"""Comparison of the anchors from the process (batches_with) with the anchors determined from the event log alone
(batches_with_eventlog_anchors), for all 72 instrumented runs. Difference = event log minus process, per micro-batch, in ms.
A0: start of the SQL execution of the append against the timestamp before the call; A1, A2: start and end of the write stage; A3: end of the SQL execution against the timestamp after the return.
Writes results/anchor_all_runs.csv and anchor_all_cells.csv."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import run_list as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 400)
E = L.RESULTS; R = []; N = dict(batches=0, pairs=0, order=0)
for r in [r for r in L.runs() if r['run_type'] == 'instrumented']:
    i = pd.read_csv(os.path.join(E, 'batches_with', r['run_key'] + '.csv'), usecols=['micro_batch_id', 'record_count', 'status', 'A0_ms', 'A1_ms', 'A2_ms', 'A3_ms']).rename(columns={'micro_batch_id': 'b'}); i = i[i.status == 'ok']
    e = pd.read_csv(os.path.join(E, 'batches_with_eventlog_anchors', r['run_key'] + '.csv'), usecols=['b', 'x_start', 'x_end', 's_sub', 's_end'])
    N['batches'] += len(i[(i.b > 0) & (i.record_count > 0.6 * int(r['mopt']))]); d = i.merge(e, on='b'); d = d[(d.b > 0) & (d.record_count > 0.6 * int(r['mopt']))].dropna(subset=['x_start', 'x_end', 's_sub', 's_end']).sort_values('b'); N['pairs'] += len(d)
    N['order'] += int(((d.x_start > d.s_sub) | (d.s_sub > d.s_end) | (d.s_end > d.x_end)).sum())
    d['d0'] = d.x_start - d.A0_ms; d['d1'] = d.s_sub - d.A1_ms; d['d2'] = d.s_end - d.A2_ms; d['d3'] = d.x_end - d.A3_ms; n = len(d); k = max(5, n // 10)
    kl = d.groupby(d.b // 100 * 100).d0.median(); st = np.polyfit(kl.index, kl.values, 1)[0] * 1000 if len(kl) >= 5 else np.nan
    R.append(dict(format=r['format'], sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), n=n, commits=int(d.b.max()), d0_median=d.d0.median(), d0_p05=d.d0.quantile(.05), d0_p95=d.d0.quantile(.95), d0_start=d.d0.head(k).median(), d0_end=d.d0.tail(k).median(), d0_slope=st,
                  d1_unequal=int((d.d1 != 0).sum()), d1_maxabs=d.d1.abs().max(), d2_unequal=int((d.d2 != 0).sum()), d2_maxabs=d.d2.abs().max(), d3_median=d.d3.median(), d3_p05=d.d3.quantile(.05), d3_p95=d.d3.quantile(.95), d3_maxabs=d.d3.abs().max(), d3_over5=int((d.d3.abs() > 5).sum()), d3_over10=int((d.d3.abs() > 10).sum())))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'anchor_all_runs.csv'), index=False)
print('runs', len(R), '| evaluated micro-batches', N['batches'], '| with anchors from both sources', N['pairs'], '| order of the event log anchors violated', N['order'])
print('\n=== 1 Write stage (A1, A2): micro-batches with a difference and largest absolute value (ms), all runs')
print(R.groupby('format').agg(runs=('n', 'size'), batches=('n', 'sum'), d1_unequal=('d1_unequal', 'sum'), d1_maxabs=('d1_maxabs', 'max'), d2_unequal=('d2_unequal', 'sum'), d2_maxabs=('d2_maxabs', 'max')).to_string())
print('\n=== 2 End of the append (A3): median per run, 5th and 95th percentile, largest absolute value, micro-batches over 5 and over 10 ms')
print(R.groupby('format').agg(median_min=('d3_median', 'min'), median_max=('d3_median', 'max'), p05_min=('d3_p05', 'min'), p95_max=('d3_p95', 'max'), maxabs=('d3_maxabs', 'max'), over5=('d3_over5', 'sum'), over10=('d3_over10', 'sum'), batches=('n', 'sum')).round(1).to_string())
print('\n=== 3 Start of the append (A0): offset per cell (median of the three runs): median, start and end of the run, slope per 1000 commits (range of the runs)')
Z = R.groupby(['format', 'sf', 'mopt']).agg(commits=('commits', 'max'), median=('d0_median', 'median'), run_min=('d0_median', 'min'), run_max=('d0_median', 'max'), early=('d0_start', 'median'), late=('d0_end', 'median'), slope=('d0_slope', 'median'), st_min=('d0_slope', 'min'), st_max=('d0_slope', 'max'), p05=('d0_p05', 'median'), p95=('d0_p95', 'median')).reset_index()
Z.to_csv(os.path.join(E, 'anchor_all_cells.csv'), index=False); print(Z.round(1).to_string(index=False))
print('\n=== 4 Ranges over all cells'); print(Z.groupby('format').agg(median_min=('median', 'min'), median_max=('median', 'max'), start_min=('early', 'min'), start_max=('early', 'max'), end_max=('late', 'max')).round(1).to_string())
print('Slope in the cells with at least 1,700 commits:'); print(Z[Z.commits >= 1700][['format', 'sf', 'mopt', 'commits', 'early', 'late', 'slope', 'st_min', 'st_max']].round(1).to_string(index=False))
