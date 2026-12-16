#!/usr/bin/env python3
"""Anchors from the event log in all runs (read via data_ev.load).
Question: does the delay of about 0.4 s also occur in the time after the physical write (commit in the driver)?
Per micro-batch: excess = postWrite minus rolling median (101 batches) of the same run; for Delta Lake only positions 1 to 8.
Source: results/job_classes (all 96 runs). Writes results/delay_commit_runs.csv and ..._window.csv."""
import os, re, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import run_list as L
import data_ev as EV
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 400)
E = L.RESULTS; D = []
for r in L.runs():
    f = os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz')
    if not os.path.exists(f): print('fehlt', r['run_key']); continue
    d = EV.load(r, usecols=['batch', 'rc', 'postWrite', 'w_max', 'w_med']); d = d[(d.batch > 0) & (d.rc > 0.6 * int(r['mopt']))].sort_values('batch')
    if r['format'] == 'delta': d = d[~(d.batch % 10).isin([9, 0])]
    d['base'] = d.postWrite.rolling(101, center=True, min_periods=21).median(); d['over'] = d.postWrite - d.base
    m = re.search(r'_(\d{8})_\d{6}Z', r['run_key']); d['format'] = r['format']; d['run_type'] = r['run_type']; d['sf'] = int(r['sf']); d['mopt'] = int(r['mopt']); d['rep'] = int(r['rep']); d['date'] = m.group(1) if m else ''
    d['write_delay'] = (d.w_max - d.w_med) > 250; D.append(d)
D = pd.concat(D); D['q'] = (D.over >= 300) & (D.over <= 500); D['long'] = D.over > 500
print('Batches', len(D), '| runs', D.groupby(['format', 'run_type', 'sf', 'mopt', 'rep']).ngroups)
print('\n=== 1 Distribution of the excess (bins of 25 ms), share of the batches in per mille, per format and instrumentation')
kl = list(range(50, 801, 25)); H = {}
for (f, m), g in D.groupby(['format', 'run_type']):
    h = np.histogram(g.over.dropna(), bins=kl)[0] / len(g) * 1000; H[(f, m)] = h
print(pd.DataFrame(H, index=['%d-%d' % (a, a + 25) for a in kl[:-1]]).round(2).to_string())
print('\n=== 2 Batches with an excess of 300 to 500 ms: count, share, median and 10th/90th percentile of the excess')
Z = D.groupby(['format', 'run_type']).apply(lambda g: pd.Series(dict(batches=len(g), n_q=int(g.q.sum()), share_pct=100 * g.q.mean(), median=g.over[g.q].median(), p10=g.over[g.q].quantile(.1), p90=g.over[g.q].quantile(.9), n_long=int(g.long.sum()), share_long_pct=100 * g.long.mean(), n_200_300=int(((g.over >= 200) & (g.over < 300)).sum()), n_500_600=int(((g.over > 500) & (g.over <= 600)).sum()))))
print(Z.round(2).to_string())
print('\n=== 3 Share (%) per commit window, per format and instrumentation (all cells that reach the window)')
fen = [(1, 100), (101, 500), (501, 1000), (1001, 2000), (2001, 4500), (4501, 9000)]; R = []
for (f, m), g in D.groupby(['format', 'run_type']):
    for a, b in fen:
        x = g[(g.batch >= a) & (g.batch <= b)]
        if len(x): R.append(dict(format=f, run_type=m, window='%d-%d' % (a, b), batches=len(x), share_q_pct=100 * x.q.mean(), share_write_pct=100 * x.write_delay.mean()))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'delay_commit_window_ev.csv'), index=False); print(R.round(2).to_string(index=False))
print('\n=== 4 Coincidence with a delayed write task in the same micro-batch: share q (%) with and without')
print(D.groupby(['format', 'run_type', 'write_delay']).q.agg(['size', 'mean']).assign(mean=lambda x: 100 * x['mean']).round(2).to_string())
print('\n=== 5 Per run (SF 500, 160k): share q per window, median and mean of the time after the write at the start and at the end')
for (f, m, rep), g in D[(D.sf == 500) & (D.mopt == 160000)].groupby(['format', 'run_type', 'rep']):
    a = g[g.batch <= 500]; e = g[g.batch > g.batch.max() - 500]; ok = lambda x: x[~x.long]
    print(f, m, rep, g.date.iloc[0], '| q %% start %.1f end %.1f | median %.0f -> %.0f | mean without long %.0f -> %.0f | mean all %.0f -> %.0f' % (100 * a.q.mean(), 100 * e.q.mean(), a.postWrite.median(), e.postWrite.median(), ok(a).postWrite.mean(), ok(e).postWrite.mean(), a.postWrite.mean(), e.postWrite.mean()))
LA = D.groupby(['format', 'run_type', 'sf', 'mopt', 'rep', 'date']).agg(batches=('q', 'size'), share_q_pct=('q', lambda x: 100 * x.mean()), share_write_pct=('write_delay', lambda x: 100 * x.mean())).reset_index(); LA.to_csv(os.path.join(E, 'delay_commit_runs_ev.csv'), index=False)
print('\n=== 6 Per run: share q (%), Iceberg, by date'); print(LA[LA.format == 'iceberg'].sort_values('date').round(2).to_string(index=False))
print('\n=== 7 Iceberg, runs with share q of at least 3 %: share q per third of the run and coincidence in the same micro-batch')
I = D[D.format == 'iceberg']
for (m, sf, mo, rep), g in I.groupby(['run_type', 'sf', 'mopt', 'rep']):
    if g.q.mean() < 0.03: continue
    n = len(g); t = [g.iloc[:n // 3], g.iloc[n // 3:2 * n // 3], g.iloc[2 * n // 3:]]
    print(m, sf, mo, rep, '| n', n, '| q %% per third: %.1f / %.1f / %.1f' % tuple(100 * x.q.mean() for x in t), '| P(q | write task delayed) %.1f  P(q | not) %.1f' % (100 * g.q[g.write_delay].mean(), 100 * g.q[~g.write_delay].mean()))
g = I[I.run_type == 'instrumented']; high = g.groupby(['sf', 'mopt', 'rep']).q.mean(); hl = high[high >= 0.10].index; x = g.set_index(['sf', 'mopt', 'rep'])
print('    Iceberg with instrumentation: runs with a share of at least 10 %:', list(hl), '| q batches there', int(x.loc[hl].q.sum()), 'start_at', int(g.q.sum()))
print('\n=== 8 SF 500, 160k, Iceberg: slope of the time after the write (ms per 1000 commits) on bin medians and on bin means (without excess > 500 ms)')
for (m, rep), h in I[(I.sf == 500) & (I.mopt == 160000)].groupby(['run_type', 'rep']):
    h = h[~(h.over > 500)]; k = h.groupby(h.batch // 100 * 100).postWrite.agg(['median', 'mean'])
    print('   ', m, rep, 'median %.1f | mean %.1f' % (np.polyfit(k.index, k['median'], 1)[0] * 1000, np.polyfit(k.index, k['mean'], 1)[0] * 1000))
