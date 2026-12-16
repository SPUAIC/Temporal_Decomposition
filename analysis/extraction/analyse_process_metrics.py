#!/usr/bin/env python3
"""Added value of the in-process instrumentation: (1) state quantities of the table against the intervals of the append (RQ2),
(2) self-reported cost and adjusted batch duration against the reference runs (RQ3, RQ4).
Sources: metrics_ingestion*.csv per instrumented run, results/job_classes (decomposition), results/batches_without (reference runs).
Cell value = median of the run values; range = minimum and maximum of the runs. Writes results/process_*.csv."""
import os, glob, sys, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import run_list as L
pd.set_option('display.width', 260); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 300); E = L.RESULTS; ROOT = os.path.dirname(os.path.dirname(E)) if os.path.isdir(os.path.join(os.path.dirname(os.path.dirname(E)), 'iceberg')) else os.path.dirname(E)
while not os.path.isdir(os.path.join(ROOT, 'iceberg')): ROOT = os.path.dirname(ROOT)
ONLY = sys.argv[1] if len(sys.argv) > 1 else 'all'
M = ['manifest_file_count', 'manifest_total_size_mib', 'metadata_commit_duration_ms', 'data_write_duration_ms', 'commit_overhead_ratio', 'spark_duration_triggerExecution_ms', 'spark_duration_addBatch_ms', 'spark_net_triggerExec_ms', 'spark_net_addBatch_ms', 'spark_internal_overhead_ms', 'metrics_overhead_ms', 'metrics_overhead_in_foreachBatch_ms', 'metrics_function_wall_ms', 'metrics_alignment_wait_ms', 'trigger_total_wall_ms', 'processed_records_per_sec', 'input_records_per_sec', 'batch_scheduling_delay_ms', 'avg_file_size_mib', 'file_count_output', 'compression_ratio', 'record_count']
D = []
for r in [r for r in L.runs() if r['run_type'] == 'instrumented']:
    r = dict(r, sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']))
    if ONLY == 'core' and not (r['sf'] == 50 or (r['sf'] == 500 and r['mopt'] == 160000)): continue
    f = glob.glob(os.path.join(ROOT, r['run_folder'], 'metrics_ingestion*.csv'))
    if not f: print('no metrics file', r['run_folder']); continue
    m = pd.read_csv(f[0], usecols=lambda c: c in M + ['micro_batch_id']).rename(columns={'micro_batch_id': 'batch'})
    j = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz'), usecols=['batch', 'rc', 'trig', 'addBatch', 'append', 'preWrite', 'physWrite', 'postWrite', 'w_max', 'w_med'])
    d = j.merge(m, on='batch', how='left'); d = d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])].sort_values('batch').copy()
    for k in ['format', 'sf', 'mopt', 'rep']: d[k] = r[k]
    d['long'] = d.postWrite > 3 * d.postWrite.rolling(201, center=True, min_periods=20).median(); d['dmf'] = d.manifest_file_count.diff(); D.append(d)
D = pd.concat(D, ignore_index=True); G = ['format', 'sf', 'mopt']; print('instrumented runs', D.groupby(G + ['rep']).ngroups, '| Batches', len(D), '| without metrics row', int(D.record_count.isna().sum()))
def med3(x, cols, by=G): q = x.groupby(by + ['rep'])[cols].median().groupby(level=list(range(len(by)))); return q.median()
print('\n=== 1 State quantities: range of values per format (all runs)'); print(D.groupby('format')[['manifest_file_count', 'manifest_total_size_mib', 'avg_file_size_mib', 'file_count_output', 'compression_ratio']].agg(['min', 'median', 'max', 'nunique']).round(3).T.to_string())
print('\n=== 1a Iceberg: time after the write against state quantities, per run (batches without a long commit)')
R = []
for (sf, mopt, rep), g in D[D.format == 'iceberg'].groupby(['sf', 'mopt', 'rep']):
    h = g[~g.long & g.manifest_total_size_mib.notna()]
    if len(h) < 50: continue
    X = np.column_stack([np.ones(len(h)), h.manifest_total_size_mib, h.manifest_file_count]); b, *_ = np.linalg.lstsq(X, h.postWrite, rcond=None); r2 = 1 - ((h.postWrite - X @ b) ** 2).sum() / ((h.postWrite - h.postWrite.mean()) ** 2).sum()
    R.append(dict(sf=sf, mopt=mopt, rep=rep, n=len(h), commits=g.batch.max(), mib_end=g.manifest_total_size_mib.max(), mib_per_1000_commits=np.polyfit(h.batch, h.manifest_total_size_mib, 1)[0] * 1000, a=b[0], ms_per_mib=b[1], ms_per_manifest=b[2], r2=r2, r_size=np.corrcoef(h.manifest_total_size_mib, h.postWrite)[0, 1], r_commits=np.corrcoef(h.batch, h.postWrite)[0, 1], long=int(g.long.sum()), long_with_drop=int((g.long & (g.dmf < -20)).sum()), drops=int((g.dmf < -20).sum()), mf_before_long=g.manifest_file_count.shift(1)[g.long].median(), mf_at_long=g.manifest_file_count[g.long].median()))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'process_iceberg_state.csv'), index=False); print(R.round(3).to_string(index=False))
print('    median per cell:'); print(R.groupby(['sf', 'mopt'])[['mib_end', 'mib_per_1000_commits', 'a', 'ms_per_mib', 'ms_per_manifest', 'r2', 'long', 'long_with_drop', 'drops']].median().round(3).to_string())
x = D[(D.format == 'iceberg') & (D.sf == 500) & (D.mopt == 160000) & (D.rep == 1)]
print('\n    Iceberg SF 500/160k r1: long commits and number of manifests before/during (first 12, then around 2863-3150):'); print(x[x.long].assign(before=x.manifest_file_count.shift(1))[['batch', 'postWrite', 'before', 'manifest_file_count', 'manifest_total_size_mib', 'metadata_commit_duration_ms']].iloc[list(range(12)) + list(range(22, 44))].round(1).to_string(index=False))
print('    time after the write of the long commits against the total size of the manifests: r =', round(np.corrcoef(x[x.long].manifest_total_size_mib, x[x.long].postWrite)[0, 1], 3), '| slope ms per MiB', round(np.polyfit(x[x.long].manifest_total_size_mib, x[x.long].postWrite, 1)[0], 1))
print('\n=== 1b Delta Lake: what the state quantities contain (SF 500/160k r1), position in the period of ten commits'); y = D[(D.format == 'delta') & (D.sf == 500) & (D.mopt == 160000) & (D.rep == 1)]
print(y.groupby(y.batch % 10)[['manifest_file_count', 'manifest_total_size_mib', 'postWrite', 'metadata_commit_duration_ms', 'data_write_duration_ms']].median().round(2).to_string()); print('    per 1000 commits:', y.assign(k=y.batch // 1000).groupby('k')[['manifest_file_count', 'manifest_total_size_mib', 'preWrite']].median().round(2).to_dict('list'))
# reference runs
C = []
for r in [r for r in L.runs() if r['run_type'] == 'reference']:
    r = dict(r, sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep'])); c = pd.read_csv(os.path.join(E, 'batches_without', r['run_key'] + '.csv')).rename(columns={'b': 'batch'}); c = c[(c.batch > 0) & (c.rows > 0.6 * r['mopt'])].copy()
    for k in ['format', 'sf', 'mopt', 'rep']: c[k] = r[k]
    C.append(c)
C = pd.concat(C, ignore_index=True)
print('\n=== 2 Self-reported cost and adjusted batch duration against the reference runs (medians, ms)')
Z = med3(D, ['trig', 'addBatch', 'append', 'spark_duration_triggerExecution_ms', 'spark_net_triggerExec_ms', 'spark_net_addBatch_ms', 'metrics_overhead_ms', 'metrics_overhead_in_foreachBatch_ms', 'metrics_alignment_wait_ms', 'trigger_total_wall_ms', 'processed_records_per_sec', 'input_records_per_sec', 'rc']); K = med3(C, ['trig', 'addBatch', 'append', 'rows']).add_suffix('_without')
V = Z.join(K, how='inner'); V['cost_actual'] = V.trig - V.trig_without; V['ratio_adjusted_trig'] = V.spark_net_triggerExec_ms / V.trig_without; V['ratio_adjusted_addBatch'] = V.spark_net_addBatch_ms / V.addBatch_without; V['ratio_cost'] = V.metrics_overhead_in_foreachBatch_ms / V.cost_actual; V['krec_without'] = V.rows_without / V.trig_without; V['krec_processed'] = V.processed_records_per_sec / 1000; V['krec_input'] = V.input_records_per_sec / 1000; V['krec_adjusted'] = V.rc / V.spark_net_triggerExec_ms
V.to_csv(os.path.join(E, 'process_adjustment.csv')); print(V[['trig', 'trig_without', 'cost_actual', 'metrics_overhead_ms', 'metrics_overhead_in_foreachBatch_ms', 'ratio_cost', 'spark_net_triggerExec_ms', 'ratio_adjusted_trig', 'spark_net_addBatch_ms', 'addBatch_without', 'ratio_adjusted_addBatch', 'append', 'append_without', 'krec_without', 'krec_adjusted', 'krec_processed', 'krec_input']].round(2).to_string())
print('\n=== 2a SF 500/160k per commit window'); W = []
for lo, hi in [(1, 899), (900, 2999), (3000, 5999), (6000, 8999)]:
    z = med3(D[(D.sf == 500) & (D.mopt == 160000) & (D.batch >= lo) & (D.batch <= hi)], ['trig', 'spark_net_triggerExec_ms', 'metrics_overhead_in_foreachBatch_ms', 'metrics_overhead_ms'], ['format']); k = med3(C[(C.sf == 500) & (C.batch >= lo) & (C.batch <= hi)], ['trig'], ['format']).add_suffix('_without'); w = z.join(k); w['window'] = '%d-%d' % (lo, hi); w['cost_actual'] = w.trig - w.trig_without; w['ratio_adjusted'] = w.spark_net_triggerExec_ms / w.trig_without; W.append(w.reset_index())
W = pd.concat(W); W.to_csv(os.path.join(E, 'process_adjustment_sf500.csv'), index=False); print(W.sort_values(['format', 'window']).round(2).to_string(index=False))
print('\n=== 3 Reported split against decomposition (all cells, median of the batch differences, ms)'); D['d_write'] = D.data_write_duration_ms - D.physWrite; D['d_write_pp'] = D.data_write_duration_ms - D.preWrite - D.physWrite; D['d_commit'] = D.metadata_commit_duration_ms - D.postWrite; print(D.groupby('format')[['d_write', 'd_write_pp', 'd_commit', 'metadata_commit_duration_ms', 'postWrite']].describe(percentiles=[.05, .5, .95]).round(1).T.to_string())
print('\n=== 4 Iceberg, all runs: commits with a drop of the manifest count (merge) - time after the write against the total size of the manifests')
I = D[D.format == 'iceberg'].copy(); I['mf_before'] = I.groupby(['sf', 'mopt', 'rep']).manifest_file_count.shift(1); I['mib_before'] = I.groupby(['sf', 'mopt', 'rep']).manifest_total_size_mib.shift(1); Z4 = I[I.dmf < -20]
print('    drops in total', len(Z4), '| of which recognised as a long commit', int(Z4.long.sum()), '| manifest count before: share = 99:', round((Z4.mf_before == 99).mean(), 3), '| after, median', Z4.manifest_file_count.median())
print('    drops per run relative to commits/99:', (I.groupby(['sf', 'mopt', 'rep']).apply(lambda g: (g.dmf < -20).sum() / (g.batch.max() / 99))).groupby(level=[0, 1]).median().round(2).to_dict())
for mopt, g in Z4.groupby('mopt'):
    s, a = np.polyfit(g.mib_before, g.postWrite, 1); print('    MOPT %7d: n %4d | time after the write = %.0f ms + %.0f ms per MiB (r %.2f) | median %.0f ms, range %.0f to %.0f | size before %.2f to %.2f MiB' % (mopt, len(g), a, s, np.corrcoef(g.mib_before, g.postWrite)[0, 1], g.postWrite.median(), g.postWrite.min(), g.postWrite.max(), g.mib_before.min(), g.mib_before.max()))
g = Z4[Z4.mf_before == 99]; s, a = np.polyfit(g.mib_before, g.postWrite, 1); print('    only drops from 99 (all cells): n %d | %.0f ms + %.0f ms per MiB (r %.2f)' % (len(g), a, s, np.corrcoef(g.mib_before, g.postWrite)[0, 1]))
g = Z4[Z4.mf_before < 99]; print('    drops from fewer than 99: n %d | size before median %.2f MiB, 5%%-95%%: %.2f to %.2f | time after the write median %.0f ms' % (len(g), g.mib_before.median(), g.mib_before.quantile(.05), g.mib_before.quantile(.95), g.postWrite.median()))
N4 = I[~(I.dmf < -20) & ~I.long]; q = N4.assign(k=(N4.manifest_total_size_mib // 2) * 2 + 1).groupby(['mopt', 'k']).postWrite.median().unstack('mopt').round(0); print('    time after the write without merge, median per size bin of the manifests (MiB) and MOPT:'); print(q.to_string())
Z4[['sf', 'mopt', 'rep', 'batch', 'mf_before', 'mib_before', 'manifest_file_count', 'manifest_total_size_mib', 'postWrite']].to_csv(os.path.join(E, 'process_iceberg_merges.csv'), index=False)
