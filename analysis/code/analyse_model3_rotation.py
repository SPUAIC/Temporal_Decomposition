#!/usr/bin/env python3
"""Check of relation (3) in rotation over the runs.
analyse_model3_bins.py compares the bin medians of the three reference runs SF 500 / 160k with T0 + s*c, where s comes from the same
three runs. Here s comes in each case from the two other reference runs (median of the two slopes), T0 from the
three reference runs at SF 50 / 160k (extrapolated to commit 0 with this s); the third run is predicted.
Selection and definitions as in analyse_model3.py, variant without_delay: regular micro-batches (Delta Lake: positions 1 to 8;
Iceberg: without micro-batches whose time after the write lies more than 500 ms above the rolling median of 101), without
micro-batches with a delayed write task (slowest task more than 250 ms above the median task); bins of 100 commits.
For comparison, the calculation with s from all three runs is shown next to it.
Reads result files only (runs.csv, batches_without). Output: results/analyse_model3_rotation_output.txt and model3_rotation.csv."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_model3_rotation_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250)
L = pd.read_csv(os.path.join(E, 'runs.csv')); L = L[(L.run_type == 'reference') & (L.mopt == 160000)]
def load(r):
    d = pd.read_csv(os.path.join(E, 'batches_without', r['run_key'] + '.csv'), usecols=['b', 'rows', 'append', 'postWrite', 'maxw', 'medw'])
    d = d[(d.b > 0) & (d.rows > 0.6 * 160000)].sort_values('b'); pos = d.b % 10
    long = (d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()) > 500 if r['format'] == 'iceberg' else False
    reg = ~pos.isin([9, 0]) if r['format'] == 'delta' else ~long
    x = d[reg & ((d.maxw - d.medw) <= 250)].copy(); x['k'] = x.b // 100 * 100 + 50; return x
def n_bins(x): return x.groupby('k').append.median()
def slope(x): km = n_bins(x); return np.polyfit(km.index / 1000, km.values, 1)[0]
def T0(X50, s): return np.median([x.append.median() - s * x.b.median() / 1000 for x in X50.values()])
def dev(x, t0, s): km = n_bins(x); v = t0 + s * km.index / 1000; return (km - v) / v * 100
Z = []
for fmt in ('delta', 'iceberg'):
    X500 = {int(r['rep']): load(r) for _, r in L[(L.format == fmt) & (L.sf == 500)].iterrows()}; X50 = {int(r['rep']): load(r) for _, r in L[(L.format == fmt) & (L.sf == 50)].iterrows()}
    assert sorted(X500) == [1, 2, 3] and sorted(X50) == [1, 2, 3], (fmt, sorted(X500), sorted(X50))
    S = {rep: slope(x) for rep, x in X500.items()}; s3 = np.median(list(S.values())); t3 = T0(X50, s3)
    p('%s: slope per run (ms per 1000 commits) %s | from all three: s %.2f, T0 %.1f' % (fmt, {k: round(v, 2) for k, v in S.items()}, s3, t3))
    for rep, x in X500.items():
        s2 = np.median([S[k] for k in S if k != rep]); t2 = T0(X50, s2)
        for kind, t0, s in (('rotation', t2, s2), ('all_three', t3, s3)):
            fe = dev(x, t0, s)
            Z.append(dict(format=fmt, calc=kind, rep=rep, s=s, T0=t0, n_bins=len(fe), median=fe.median(), median_abs=fe.abs().median(), max_abs=fe.abs().max(), within_2=(fe.abs() <= 2).mean() * 100, within_5=(fe.abs() <= 5).mean() * 100, first_bin=fe.iloc[0], last_bin=fe.iloc[-1]))
Z = pd.DataFrame(Z); Z.to_csv(os.path.join(E, 'model3_rotation.csv'), index=False)
p('\nReference runs SF 500 / 160k: relative deviation of the bin medians (100 commits) from T0 + s*c, in %')
p('calc rotation: s from the two other runs; all_three: s from all three runs (as analyse_model3_bins.py)')
p(Z.round(2).to_string(index=False))
p('\nRanges over the three runs:')
for (fmt, kind), g in Z.groupby(['format', 'calc']):
    p('  %-7s %-9s | median of the absolute value %.2f to %.2f %% | bins within 2 %%: %.0f to %.0f %% | within 5 %%: %.0f to %.0f %% | first bin %+.1f to %+.1f %% | signed median %+.2f to %+.2f %%' % (fmt, kind, g.median_abs.min(), g.median_abs.max(), g.within_2.min(), g.within_2.max(), g.within_5.min(), g.within_5.max(), g.first_bin.min(), g.first_bin.max(), g['median'].min(), g['median'].max()))
out.close()
