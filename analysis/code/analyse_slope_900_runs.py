#!/usr/bin/env python3
"""Slope of TpreWrite in the first 900 commits per run (bins of 100 commits,
bin medians, positions 1 to 8, least-squares line), Delta Lake, 160k, SF 50 and SF 500, with in-process instrumentation
(batches_with_eventlog_anchors) and without (batches_without). Checks whether the difference "178 against 130" and "185 against 115" (4.4.1) lies above the
spread between the runs. Writes slope_900_runs.csv."""
import os, re, glob, pandas as pd, numpy as np
RES = os.environ.get('RES', os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results')) + os.sep
L = pd.read_csv(RES + 'runs.csv')
def slope(d, to=900, w=100):
    d = d[(d.batch <= to) & d.pos.between(1, 8)]; k = (d.batch // w) * w + w / 2
    b = d.groupby(k).preWrite.median(); n = d.groupby(k).size(); b = b[n >= 0.6 * w]
    s, a = np.polyfit(b.index, b.values, 1); return 1000 * s, len(b)
R = []
for r in L[(L.format == 'delta') & (L.run_type == 'instrumented') & (L.mopt == 160000) & L.sf.isin([50, 500])].itertuples():
    j = pd.read_csv(RES + 'job_classes/' + r.run_key + '.csv.gz', usecols=['batch', 'rc'])
    e = pd.read_csv(RES + 'batches_with_eventlog_anchors/' + r.run_key + '.csv', usecols=['b', 'preWrite'])
    d = j.merge(e, left_on='batch', right_on='b'); d = d[(d.batch > 0) & (d.rc > 0.6 * r.mopt)].copy(); d['pos'] = d.batch % 10
    s, n = slope(d); R.append(dict(sf=r.sf, group_name='instrumented', rep=r.rep, b_1_900=s, n_bins=n, run_key=r.run_key))
for f in sorted(glob.glob(RES + 'batches_without/*delta320_nometrics*mopt160000*.csv')):
    k = os.path.basename(f); sf = int(re.search(r'_sf(\d+)_', k).group(1)); rep = int(re.search(r'_r0(\d)_', k).group(1))
    d = pd.read_csv(f, usecols=['b', 'rows', 'preWrite']).rename(columns={'b': 'batch'}); d = d[(d.batch > 0) & (d.rows > 0.6 * 160000)].copy(); d['pos'] = d.batch % 10
    s, n = slope(d); R.append(dict(sf=sf, group_name='reference', rep=rep, b_1_900=s, n_bins=n, run_key=k))
R = pd.DataFrame(R).sort_values(['sf', 'group_name', 'rep']); print(R.drop(columns='run_key').round(1).to_string(index=False))
print(R.groupby(['sf', 'group_name']).b_1_900.agg(['median', 'min', 'max']).round(1).to_string())
R.to_csv(os.environ.get('SRC', RES) + 'slope_900_runs.csv', index=False)
