#!/usr/bin/env python3
"""Mechanisms from the driver log of the reference runs at SF 500, 160k (three runs per format):
joins results/driverlog/*.csv (extract_driverlog.py) with the intervals from results/batches_without.
Slopes: line through the medians of bins of 500 commits, in ms per 1,000 commits."""
import os, pandas as pd, numpy as np
import run_list as L
E = L.RESULTS; pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40)
def st(d, y, w=500):
    c = d.groupby(d.batch // w)[y].median().dropna(); s, a = np.polyfit(c.index * w + w / 2, c.values, 1); return s * 1000, a
O = []
for r in [r for r in L.runs() if r['run_type'] == 'reference' and r['sf'] == 500 and r['mopt'] == 160000]:
    d = pd.read_csv(os.path.join(E, 'batches_without', r['run_key'] + '.csv')).rename(columns={'b': 'batch'}); g = pd.read_csv(os.path.join(E, 'driverlog', '%s_sf500_160_r%02d.csv' % (r['format'], r['rep'])))
    d = d.merge(g, on='batch', how='left'); d = d[(d.batch > 0) & (d.rows > 0.6 * r['mopt'])].copy(); o = dict(format=r['format'], rep=r['rep'], n=len(d))
    if r['format'] == 'iceberg':
        d['rest'] = d.postWrite - d.commit_library_ms; med = d.postWrite.rolling(201, center=True, min_periods=20).median(); long = d.postWrite > 3 * med; n = d[~long]
        o.update(assigned=d.commit_library_ms.notna().mean(), post_med=d.postWrite.median(), lib_med=d.commit_library_ms.median(), rest_med=d.rest.median(), st_post=st(n, 'postWrite')[0], st_lib=st(n, 'commit_library_ms')[0], st_rest=st(n, 'rest')[0],
                 r_post_lib=np.corrcoef(d.postWrite, d.commit_library_ms)[0, 1], long_post_med=d[long].postWrite.median(), long_lib_med=d[long].commit_library_ms.median(), long_rest_med=d[long].rest.median())
    else:
        d['pos'] = (d.batch + 1) % 10; d['cp'] = pd.to_numeric(d.parquet_bytes, errors='coerce'); d['snap1'] = pd.to_numeric(d.snap1_ms, errors='coerce'); d['rest'] = d.preWrite - d.snap1; n = d[d.pos != 0]; z = d[d.pos == 0]; cp = d.dropna(subset=['cp'])
        o.update(assigned=d.snap1.notna().mean(), pre_med=n.preWrite.median(), snap_med=n.snap1.median(), rest_med=n.rest.median(), st_pre=st(n, 'preWrite')[0], st_snap=st(n, 'snap1')[0], st_rest=st(n, 'rest')[0], r_pre_snap=np.corrcoef(n.preWrite, n.snap1)[0, 1],
                 cp_mib_start=cp[cp.batch < 500].cp.median() / 2**20, cp_mib_end=cp[cp.batch >= 8500].cp.median() / 2**20, cp_kib_per_commit=np.polyfit(cp.batch, cp.cp, 1)[0] / 1024,
                 snap_start=n[n.batch <= 500].snap1.median(), snap_end=n[n.batch >= 8500].snap1.median(), tenth_snap_n=z.snap_n.median(), tenth_jobs_n=z.jobs_n.median(), other_jobs_n=n.jobs_n.median(),
                 tenth_extra_ms_start=(z[z.batch <= 500].jobs_ms.median() - n[n.batch <= 500].jobs_ms.median()), tenth_extra_ms_end=(z[z.batch >= 8500].jobs_ms.median() - n[n.batch >= 8500].jobs_ms.median()),
                 tenth_post_start=z[z.batch <= 500].postWrite.median(), tenth_post_end=z[z.batch >= 8500].postWrite.median())
    O.append(o)
O = pd.DataFrame(O); O.to_csv(os.path.join(E, 'driverlog_mechanisms.csv'), index=False)
for f, g in O.groupby('format'): print('\n===', f); print(g.dropna(axis=1, how='all').round(3).T.to_string())
