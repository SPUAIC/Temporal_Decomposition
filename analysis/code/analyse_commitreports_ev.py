#!/usr/bin/env python3
"""Anchors from the event log in all runs (read via data_ev.load).
Commit duration that the Iceberg library reports in the driver log (CommitReport, totalDuration), against the reconstructed time after the write; all Iceberg runs with a complete driver log.
Input: results/driverlog/commitreports/<run_key>.csv.gz (extract_commitreports.py), results/job_classes/<run_key>.csv.gz.
Slope per run: line through the bin medians (bins of 100 commits, of 10 with fewer than 800 commits). Cell value: median of the runs of the cell.
Output: commitreports_runs.csv, commitreports_cells.csv and text."""
import os, numpy as np, pandas as pd, warnings; warnings.filterwarnings('ignore')
import run_list as L
import data_ev as EV
E = L.RESULTS; pd.set_option('display.width', 260); pd.set_option('display.max_columns', 60)
def fit(g, y):
    n = g.batch.max(); w = 100 if n >= 800 else 10; c = g.assign(c=g.batch // w * w + w / 2).groupby('c')[y].median()
    if len(c) < 4: return np.nan, np.nan, np.nan, np.nan, np.nan
    s, a = np.polyfit(c.index, c.values, 1); return a, s * 1000, np.corrcoef(c.index, c.values)[0, 1] ** 2, c.iloc[0], c.iloc[-1]
Z = pd.read_csv(os.path.join(E, 'process_iceberg_merges.csv')); zk = [c for c in Z.columns if c in ('batch', 'micro_batch_id', 'b')][0]
R = []; A = []; MT = []
for r in sorted([r for r in L.runs() if r['format'] == 'iceberg'], key=lambda r: (r['run_type'], r['sf'], r['mopt'], r['rep'])):
    f = os.path.join(E, 'driverlog', 'commitreports', r['run_key'] + '.csv.gz')
    if not os.path.exists(f): continue
    C = pd.read_csv(f); J = EV.load(r, usecols=['batch', 'rc', 'append', 'preWrite', 'physWrite', 'postWrite', 'D_app'])
    z = C[C.tab == 'target']; d = dict(run_type=r['run_type'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], commits_log=len(z), seq_equal_batch_plus_1=bool((z.seq == z.batch + 1).all()), duplicate=int(z.batch.duplicated().sum()), attempts_max=int(z.attempts.max()), files_new_min=int(z.files_new.min()), files_new_max=int(z.files_new.max()), files_new_median=float(z.files_new.median()))
    m = J.merge(z[['batch', 'commit_ms', 'files_new', 'files', 'bytes']], on='batch', how='inner'); m = m[(m.batch > 0) & (m.rc > 0.6 * r['mopt'])].copy(); m['diff'] = m.postWrite - m.commit_ms
    d.update(n=len(m), share=len(m) / max(1, ((J.batch > 0) & (J.rc > 0.6 * r['mopt'])).sum()), commit_median=m.commit_ms.median(), post_median=m.postWrite.median(), diff_median=m['diff'].median(), diff_p05=m['diff'].quantile(.05), diff_p95=m['diff'].quantile(.95), diff_min=m['diff'].min(), diff_max=m['diff'].max(), r_per_batch=np.corrcoef(m.commit_ms, m.postWrite)[0, 1], share_commit=(m.commit_ms / m.postWrite).median())
    for y in ('commit_ms', 'postWrite', 'diff'):
        a, b, r2, e, l = fit(m, y); d[y + '_a'] = a; d[y + '_b'] = b; d[y + '_r2'] = r2; d[y + '_first'] = e; d[y + '_last'] = l
    if r['run_type'] == 'instrumented':
        zz = Z[(Z.sf == r['sf']) & (Z.mopt == r['mopt']) & (Z.rep == r['rep'])]; mm = m[m.batch.isin(zz[zk])]
        d.update(merged=len(mm), merge_commit_median=mm.commit_ms.median() if len(mm) else np.nan, merge_post_median=mm.postWrite.median() if len(mm) else np.nan, merge_diff_median=mm['diff'].median() if len(mm) else np.nan, merge_diff_max=mm['diff'].abs().max() if len(mm) else np.nan)
        t = C[C.tab == 'metric']
        if len(t): MT.append(dict(sf=r['sf'], mopt=r['mopt'], rep=r['rep'], n=len(t), seq_of=t.seq.min(), seq_to=t.seq.max(), files_of=t.files.min(), files_to=t.files.max(), commit_median=t.commit_ms.median(), commit_p95=t.commit_ms.quantile(.95), tstamp=t.tstamp.iloc[0][:8]))
    R.append(d); m['run_type'] = r['run_type']; m['sf'] = r['sf']; m['mopt'] = r['mopt']; m['rep'] = r['rep']; A.append(m)
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'commitreports_runs_ev.csv'), index=False); A = pd.concat(A, ignore_index=True)
num = [c for c in R.columns if c not in ('run_type', 'sf', 'mopt', 'rep', 'seq_equal_batch_plus_1')]; Zc = R.groupby(['run_type', 'sf', 'mopt'])[num].median().reset_index(); Zc['runs'] = R.groupby(['run_type', 'sf', 'mopt']).size().values; Zc.to_csv(os.path.join(E, 'commitreports_cells_ev.csv'), index=False)
print('Runs with driver log and CommitReports:', R.groupby('run_type').size().to_dict(), '| micro-batches assigned:', A.groupby('run_type').size().to_dict())
print('\n=== 1 Assignment and content of the CommitReports of the target table')
print('    sequence number = batch + 1 in all runs:', bool(R.seq_equal_batch_plus_1.all()), '| duplicate batches:', int(R.duplicate.sum()), '| share of the evaluated batches with a CommitReport: minimum %.4f' % R.share.min(), '| attempts per commit, maximum:', int(R.attempts_max.max()), '| new data files per commit: minimum %d, median %.0f, maximum %d' % (R.files_new_min.min(), R.files_new_median.median(), R.files_new_max.max()))
print('    new data files per commit by batch size (share of the commits):'); print((A.groupby('mopt').files_new.value_counts(normalize=True).unstack(fill_value=0) * 100).round(2).to_string())
print('\n=== 2 Time after the write minus reported commit duration per micro-batch (ms), per cell (median of the runs): median, 5th and 95th percentile; correlation per batch; share of the commit duration in the time after the write')
print(Zc[['run_type', 'sf', 'mopt', 'runs', 'n', 'post_median', 'commit_median', 'diff_median', 'diff_p05', 'diff_p95', 'r_per_batch', 'share_commit']].round(3).to_string(index=False))
print('    over all runs: median of the difference per run %.1f to %.1f ms; by instrumentation:' % (R.diff_median.min(), R.diff_median.max()), R.groupby('run_type').diff_median.agg(['min', 'median', 'max']).round(1).to_dict('index'))
print('\n=== 3 Slope ms per 1000 commits, runs with at least 800 commits: reported commit duration and time after the write; first and last bin')
x = R[R.commits_log >= 800]; print(x[['run_type', 'sf', 'mopt', 'rep', 'commit_ms_b', 'postWrite_b', 'diff_b', 'commit_ms_r2', 'commit_ms_first', 'commit_ms_last', 'postWrite_first', 'postWrite_last']].round(2).to_string(index=False))
print('    cells:'); print(Zc[Zc.commits_log >= 800][['run_type', 'sf', 'mopt', 'runs', 'commit_ms_b', 'postWrite_b', 'diff_b', 'commit_ms_first', 'commit_ms_last']].round(2).to_string(index=False))
print('\n=== 4 Level with and without instrumentation at equal table state: median of the reported commit duration per commit window (median of the run medians), ms')
def fen(lo, hi, sel):
    g = A[(A.batch >= lo) & (A.batch <= hi) & sel]; return g.groupby(['run_type', 'sf', 'mopt', 'rep']).commit_ms.median().groupby(level=[0, 1, 2]).median()
for lo, hi in ((1, 55), (100, 220), (500, 899)):
    v = fen(lo, hi, A.sf == 50).unstack('run_type'); v['ratio'] = v['instrumented'] / v['reference']; v['diff'] = v['instrumented'] - v['reference']; print('  SF 50, Commits %d-%d' % (lo, hi)); print(v.round(3).to_string())
for lo, hi in ((1, 899), (900, 2999), (3000, 5999), (6000, 8999)):
    v = fen(lo, hi, (A.sf == 500) & (A.mopt == 160000)).unstack('run_type'); print('  SF 500/160k, Commits %d-%d:' % (lo, hi), v.round(1).to_dict('index'))
print('    all instrumented cells, commits 1-55 (cell medians):'); print(fen(1, 55, A.run_type == 'instrumented').unstack('mopt').round(1).to_string())
print('\n=== 5 Commits that merge manifests (instrumented runs): reported commit duration and time after the write, ms')
x = R[(R.run_type == 'instrumented') & (R.merged > 0)]; print(x[['sf', 'mopt', 'rep', 'merged', 'merge_commit_median', 'merge_post_median', 'merge_diff_median', 'merge_diff_max']].round(1).to_string(index=False))
print('\n=== 6 Metric table of the instrumentation (one commit per micro-batch): sequence number, number of data files, reported commit duration (ms)')
print(pd.DataFrame(MT).sort_values('tstamp').round(1).to_string(index=False))
print('\n=== 7 Metric table: reported commit duration within a run against the sequence number; slope ms per 1000 commits (bin medians as above), first and last bin; runs with at least 400 commits')
M7 = []
for r in sorted([r for r in L.runs() if r['format'] == 'iceberg' and r['run_type'] == 'instrumented'], key=lambda r: (r['sf'], r['mopt'], r['rep'])):
    f = os.path.join(E, 'driverlog', 'commitreports', r['run_key'] + '.csv.gz')
    if not os.path.exists(f): continue
    C = pd.read_csv(f); t = C[C.tab == 'metric'].copy(); z = C[C.tab == 'target'].copy()
    if len(t) < 400: continue
    t['batch'] = t.seq - t.seq.min(); a, b, r2, e, l = fit(t, 'commit_ms'); a2, b2, r22, e2, l2 = fit(z, 'commit_ms')
    long = t.commit_ms > 3 * t.commit_ms.rolling(201, center=True, min_periods=50).median()
    M7.append(dict(sf=r['sf'], mopt=r['mopt'], rep=r['rep'], day=t.tstamp.iloc[0][:8], n=len(t), seq_of=t.seq.min(), files_of=t.files.min(), files_new=t.files_new.median(), metric_b=b, metric_r2=r2, metric_first=e, metric_last=l, target_b=b2, target_r2=r22, target_first=e2, target_last=l2, metric_long=int(long.sum()), metric_long_distance=float(np.median(np.diff(t.batch[long].values))) if long.sum() > 2 else np.nan, metric_long_median=t.commit_ms[long].median()))
M7 = pd.DataFrame(M7).sort_values(['day', 'seq_of']); M7.to_csv(os.path.join(E, 'commitreports_metric_table_ev.csv'), index=False); print(M7.round(2).to_string(index=False))
