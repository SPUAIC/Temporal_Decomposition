#!/usr/bin/env python3
"""Driver logs of the Delta Lake runs (14 runs with a log: 12 without, 2 with instrumentation): snapshot job before the write, size of the checkpoint, tenth commit.
Input: results/driverlog/delta/<run_key>.csv.gz (extract_driverlog_delta.py), results/job_classes/<run_key>.csv.gz.
Slope per run: line through the bin medians (bins of 100 commits, of 10 with fewer than 800 commits), positions 1-8.  Output: driverlog_delta_runs.csv and text."""
import os, numpy as np, pandas as pd, warnings; warnings.filterwarnings('ignore')
import run_list as L
E = L.RESULTS; pd.set_option('display.width', 260); pd.set_option('display.max_columns', 60)
def fit(g, y):
    g = g[g[y].notna()]
    if len(g) < 20: return np.nan, np.nan, np.nan, np.nan
    n = g.batch.max(); w = 100 if n >= 800 else 10; c = g.assign(c=g.batch // w * w + w / 2).groupby('c')[y].median()
    if len(c) < 4: return np.nan, np.nan, np.nan, np.nan
    s, a = np.polyfit(c.index, c.values, 1); return s * 1000, np.corrcoef(c.index, c.values)[0, 1] ** 2, c.iloc[0], c.iloc[-1]
R = []
for r in sorted([r for r in L.runs() if r['format'] == 'delta'], key=lambda r: (r['run_type'], r['sf'], r['mopt'], r['rep'])):
    f = os.path.join(E, 'driverlog', 'delta', r['run_key'] + '.csv.gz')
    if not os.path.exists(f): continue
    D = pd.read_csv(f); J = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz'), usecols=['batch', 'rc', 'preWrite', 'postWrite', 'd_A_v', 'd_A_n', 'n_A_v', 'n_A_n'])
    m = J.merge(D, on='batch', how='left'); m = m[(m.batch > 0) & (m.rc > 0.6 * r['mopt'])].copy(); m['pos'] = m.batch % 10; a = m[m.pos.between(1, 8)]; p9 = m[m.pos == 9]
    d = dict(run_type=r['run_type'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], n=len(m), commits=int(m.batch.max()), with_log=float(m.v_n.notna().mean()),
             one_snapshot_before=float((m.v_n == 1).mean()), snapshot_after_pos9=float((p9.n_n == 1).mean()) if len(p9) else np.nan, snapshot_after_other=float((m[m.pos != 9].n_n > 0).mean()),
             diff_eventlog_median=float((a.v_ms - a.d_A_v).median()), diff_eventlog_p95=float((a.v_ms - a.d_A_v).abs().quantile(.95)), share_preWrite=float((a.v_ms / a.preWrite).median()), r_per_batch=float(np.corrcoef(a.v_ms, a.preWrite)[0, 1]))
    for y, k in (('v_ms', 'snap'), ('preWrite', 'pre')):
        b, r2, e, l = fit(a, y); d[k + '_b'] = b; d[k + '_r2'] = r2; d[k + '_first'] = e; d[k + '_last'] = l
    if len(p9) >= 20:
        b, r2, e, l = fit(p9, 'n_ms'); d.update(after_b=b, after_first=e, after_last=l); b, r2, e, l = fit(p9, 'postWrite'); d.update(post9_b=b)
    c = m[m.v_parquet.notna()]
    if len(c) >= 3: s, i = np.polyfit(c.batch, c.v_parquet, 1); d.update(cp_n=len(c), cp_bytes_per_commit=s, cp_axis=i, cp_r2=np.corrcoef(c.batch, c.v_parquet)[0, 1] ** 2, cp_first_kib=c.v_parquet.iloc[0] / 1024, cp_last_kib=c.v_parquet.iloc[-1] / 1024, cp_last_batch=int(c.batch.iloc[-1]))
    j = m[m.v_json_n.notna()]; d.update(json_n_max=float(j.v_json_n.max()) if len(j) else np.nan, json_bytes_per_file=float((j.v_json_bytes / j.v_json_n).median()) if len(j) else np.nan, load_checkpoint_distance_max=float((m.batch + 1 - m.load_checkpoint).max()))
    R.append(d)
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'driverlog_delta_runs.csv'), index=False)
print('Delta Lake runs with driver log:', R.groupby(['run_type', 'sf', 'mopt']).size().to_dict(), '| Micro-Batches', int(R.n.sum()))
print('\n=== 1 Assignment: share of the micro-batches with exactly one snapshot computation before the write; after the commit at position 9 and at the other positions; job duration according to the driver log minus job duration according to the event log (ms)')
print(R[['run_type', 'sf', 'mopt', 'rep', 'n', 'with_log', 'one_snapshot_before', 'snapshot_after_pos9', 'snapshot_after_other', 'diff_eventlog_median', 'diff_eventlog_p95', 'share_preWrite', 'r_per_batch']].round(3).to_string(index=False))
print('\n=== 2 Checkpoint file read by the snapshot computation: bytes per commit (line over all observations), first and last size (KiB); JSON commits per computation')
print(R[['run_type', 'sf', 'mopt', 'rep', 'cp_n', 'cp_bytes_per_commit', 'cp_axis', 'cp_r2', 'cp_first_kib', 'cp_last_kib', 'cp_last_batch', 'json_n_max', 'json_bytes_per_file', 'load_checkpoint_distance_max']].round(2).to_string(index=False))
print('    bytes per commit by cell (median):'); print(R.groupby(['run_type', 'sf', 'mopt']).cp_bytes_per_commit.median().round(1).to_string())
print('\n=== 3 Slope ms per 1000 commits, positions 1-8: snapshot job (driver log) and time before the write; first and last bin; position 9: snapshot job after the commit')
print(R[['run_type', 'sf', 'mopt', 'rep', 'commits', 'snap_b', 'pre_b', 'snap_r2', 'snap_first', 'snap_last', 'pre_first', 'pre_last', 'after_b', 'after_first', 'after_last', 'post9_b']].round(1).to_string(index=False))
z = R.groupby(['run_type', 'sf', 'mopt'])[['snap_b', 'pre_b', 'snap_first', 'snap_last', 'after_b', 'cp_bytes_per_commit', 'share_preWrite']].median(); z['runs'] = R.groupby(['run_type', 'sf', 'mopt']).size(); z['share_growth'] = z.snap_b / z.pre_b
print('    cells (median of the runs):'); print(z.round(2).to_string())
