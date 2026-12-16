#!/usr/bin/env python3
"""Anchors from the event log in all runs (read via data_ev.load).
Uncertainty of the fits: each fit separately per run or per repetition, reported as the range over the three runs.
a) RQ1: phys. write against records, one fit per repetition over the 12 cells (commits 1-55; all batches; without batches with a slow write task).
b) RQ2: slope against commits per run (SF 500 and SF 200), least squares and Theil-Sen on bin medians; Delta Lake without position 9.
c) RQ2: slope of the periodic batch (position 9) per run.
Writes results/uncertainty_*.csv."""
import os, pandas as pd, numpy as np, itertools, warnings; warnings.filterwarnings('ignore')
import run_list as L
import data_ev as EV
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.RESULTS; W = {160000: 100, 640000: 25, 2560000: 10}
def ts(x, y):
    s = [(y[j] - y[i]) / (x[j] - x[i]) for i, j in itertools.combinations(range(len(x)), 2)]; return np.median(s)
A = []; S = []
for r in [r for r in L.runs() if r['run_type'] == 'instrumented']:
    d = EV.load(r, usecols=['batch', 'rc', 'preWrite', 'physWrite', 'postWrite', 'append', 'd_A_v', 'd_A_n', 'w_max', 'w_med']); d = d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])]; k = dict(format=r['format'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'])
    A.append({**k, 'rc': d.rc.median(), 'phys_all': d.physWrite.median(), 'phys_55': d[d.batch <= 55].physWrite.median(), 'phys_without': d[(d.w_max - d.w_med) <= 250].physWrite.median(), 'app_55': d[d.batch <= 55].append.median()})
    if r['sf'] in (200, 500):
        g = d[d.batch % 10 != 9] if r['format'] == 'delta' else d; w = W[r['mopt']]; c = g.assign(kk=g.batch // w * w + w / 2).groupby('kk')[['preWrite', 'physWrite', 'postWrite', 'd_A_v']].median(); n = g.assign(kk=g.batch // w * w + w / 2).groupby('kk').size(); c = c[n >= 0.8 * w]
        for y in c.columns: S.append({**k, 'quantity': y, 'pos': 'without 9', 'ols': np.polyfit(c.index, c[y].values, 1)[0] * 1000, 'theilsen': ts(c.index.values, c[y].values) * 1000, 'n_bins': len(c)})
        if r['format'] == 'delta':
            g = d[d.batch % 10 == 9]; w = w * 10; c = g.assign(kk=g.batch // w * w + w / 2).groupby('kk')[['postWrite', 'd_A_n']].median()
            if len(c) >= 4:
                for y in c.columns: S.append({**k, 'quantity': y, 'pos': '9', 'ols': np.polyfit(c.index, c[y].values, 1)[0] * 1000, 'theilsen': ts(c.index.values, c[y].values) * 1000, 'n_bins': len(c)})
A = pd.DataFrame(A); S = pd.DataFrame(S); F = []
for (f, rep), g in A.groupby(['format', 'rep']):
    for c in ['phys_55', 'phys_all', 'phys_without', 'app_55']: b, a = np.polyfit(g.rc, g[c], 1); F.append(dict(format=f, rep=rep, selection=c, a_ms=a, b_us=b * 1000, r2=np.corrcoef(g.rc, g[c])[0, 1] ** 2))
F = pd.DataFrame(F); F.to_csv(os.path.join(E, 'uncertainty_rq1_ev.csv'), index=False); S.to_csv(os.path.join(E, 'uncertainty_rq2_ev.csv'), index=False)
print('=== a) RQ1: fit per repetition (12 cells): intercept ms, slope µs per record, R2 — minimum, median, maximum of the three repetitions')
print(F.groupby(['format', 'selection'])[['a_ms', 'b_us', 'r2']].agg(['min', 'median', 'max']).round(3).to_string())
print('\n=== b) RQ2: slope per run, ms per 1000 commits — minimum, median, maximum of the three runs; least squares (ols) and Theil-Sen')
print(S[S.pos == 'without 9'].groupby(['format', 'quantity', 'mopt', 'sf'])[['ols', 'theilsen']].agg(['min', 'median', 'max']).round(1).to_string())
print('\n=== c) Periodic batch (position 9, Delta Lake): slope per run, ms per 1000 commits'); print(S[S.pos == '9'].groupby(['quantity', 'mopt', 'sf'])[['ols', 'theilsen', 'n_bins']].agg(['min', 'median', 'max']).round(1).to_string())
