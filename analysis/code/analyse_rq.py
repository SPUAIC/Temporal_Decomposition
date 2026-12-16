#!/usr/bin/env python3
"""Analysis along the research questions RQ1 to RQ4.
Reads only results/batches_with and results/batches_without (produced by compute_runs.py from the run folders).
Writes results/rq_runs.csv (per run), results/rq_cells.csv (per cell, median of the three runs) and prints the evaluation.
Selection of the batches: status ok, without the first batch, only full batches (records > 0.6 x MOPT)."""
import os, glob, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import run_list as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.RESULTS
runs = [r for r in L.runs() if r['run_type'] == 'instrumented']; R = []; B = []; cov = []
T = ['T_latestOffset', 'T_walCommit', 'T_getBatch', 'T_queryPlanning', 'T_addBatch', 'T_commitOffsets']
for r in runs:
    a = pd.read_csv(os.path.join(E, 'batches_with', r['run_key'] + '.csv')); n_all = len(a)
    d = a[(a.status == 'ok') & (a.micro_batch_id > 0) & (a.record_count > 0.6 * r['mopt'])].copy()
    cov.append(dict(format=r['format'], batches=n_all, ok=int((a.status == 'ok').sum()), missing_not_last=int(((a.status != 'ok') & (a.micro_batch_id < a.micro_batch_id.max())).sum()), evaluated=len(d)))
    d['id_add'] = d.B1_preAppend + d.B2_append + d.B3_postAppend - d.T_addBatch; d['id_app'] = d.A1_preWrite + d.A2_physicalWrite + d.A3_postWrite - d.B2_append
    d['id_trig'] = d[T].sum(axis=1) - d.T_trigger
    for c in T: d['sT_' + c[2:]] = d[c] / d.T_trigger
    for c in ['B1_preAppend', 'B2_append', 'B3_postAppend']: d['sB_' + c[3:]] = d[c] / d.T_addBatch
    for c in ['A1_preWrite', 'A2_physicalWrite', 'A3_postWrite']: d['sA_' + c[3:]] = d[c] / d.B2_append
    d['shift_pos'] = (d.A4_boundaryShift > 0).astype(float); d['shift_rel'] = d.A4_boundaryShift / d.A3_postWrite.replace(0, np.nan)
    d['format'] = r['format']; d['sf'] = r['sf']; d['mopt'] = r['mopt']; d['rep'] = r['rep']; n = len(d); m = d.T_trigger.median()
    row = dict(format=r['format'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], n=n)
    for c in ['T_trigger'] + T + ['B1_preAppend', 'B2_append', 'B3_postAppend', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite', 'A4_boundaryShift', 'shift_rel'] + [c for c in d.columns if c[:3] in ('sT_', 'sB_', 'sA_')]: row[c] = d[c].median()
    row.update(shift_pos=d.shift_pos.mean(), shift_min=d.A4_boundaryShift.min(), p95_p50=d.T_trigger.quantile(.95) / m, share_gt2=(d.T_trigger > 2 * m).mean(), time_gt2=d[d.T_trigger > 2 * m].T_trigger.sum() / d.T_trigger.sum(),
               id_add_max=d.id_add.abs().max(), id_app_max=d.id_app.abs().max(), id_trig_med=d.id_trig.median(), cons_max=d.append_consistency_delta.abs().max(), cons_gt1=int((d.append_consistency_delta.abs() > 1).sum()))
    for c in ['T_trigger', 'B2_append', 'A2_physicalWrite', 'A3_postWrite', 'A1_preWrite', 'B3_postAppend']: row['trend_' + c] = d.iloc[9 * n // 10:][c].median() / d.iloc[n // 10:2 * n // 10][c].median()
    row['n_append_jobs'] = '/'.join(str(int(x)) for x in sorted(d.n_append_jobs.unique()))
    R.append(row); B.append(d[['format', 'sf', 'mopt', 'rep', 'micro_batch_id', 'T_trigger', 'B2_append', 'A2_physicalWrite', 'A3_postWrite', 'A4_boundaryShift', 'n_append_jobs']])
R = pd.DataFrame(R); B = pd.concat(B); key = ['format', 'mopt', 'sf']; num = [c for c in R.columns if c not in ('format', 'sf', 'mopt', 'rep', 'n_append_jobs')]
Z = R.groupby(key)[num].median(); R.to_csv(os.path.join(E, 'rq_runs.csv'), index=False); Z.to_csv(os.path.join(E, 'rq_cells.csv'))
def sp(s, f=1, nd=0): return '%.*f-%.*f' % (nd, s.min() * f, nd, s.max() * f)
print('DATA: %d runs, %d cells, %d evaluated batches' % (len(R), len(Z), len(B)))
print('\n=== RQ1 Decomposability and consistency')
C = pd.DataFrame(cov).groupby('format').sum(); print(C.to_string())
print('identity addBatch (B1+B2+B3-addBatch), max |deviation| ms per format:', R.groupby('format').id_add_max.max().to_dict())
print('identity append (A1+A2+A3-append), max |deviation| ms:', R.groupby('format').id_app_max.max().to_dict())
print('sum of the trigger phases minus trigger, median ms (range of the runs):', {f: sp(g.id_trig_med) for f, g in R.groupby('format')})
print('append reconstructed against measured: max |deviation| ms', R.groupby('format').cons_max.max().to_dict(), '| batches with more than 1 ms', R.groupby('format').cons_gt1.sum().to_dict())
print('append jobs per batch:', R.groupby('format').n_append_jobs.unique().apply(list).to_dict())
print('\n=== RQ2 Composition (cell values; range over SF), shares in %')
for (f, mo), g in Z.groupby(level=[0, 1]):
    print('%-8s %7d | trigger: latestOffset %s wal %s planning %s addBatch %s commitOffsets %s | addBatch: before %s append %s after %s | append: preWrite %s write %s postWrite %s' % (f, mo, sp(g.sT_latestOffset, 100, 1), sp(g.sT_walCommit, 100, 1), sp(g.sT_queryPlanning, 100, 1), sp(g.sT_addBatch, 100, 1), sp(g.sT_commitOffsets, 100, 1), sp(g.sB_preAppend, 100), sp(g.sB_append, 100), sp(g.sB_postAppend, 100), sp(g.sA_preWrite, 100), sp(g.sA_physicalWrite, 100), sp(g.sA_postWrite, 100)))
print('\n=== RQ3a Dependence on MOPT: cell values in ms, median over SF')
print(Z.groupby(level=[0, 1])[['T_trigger', 'B1_preAppend', 'B2_append', 'B3_postAppend', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite']].median().round(0).to_string())
print('\n=== RQ3b Dependence on SF: cell values in ms')
for c in ['T_trigger', 'B2_append', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite', 'B3_postAppend']: print(c); print(Z[c].unstack('sf').round(0).to_string())
print('share of append in addBatch in % per SF'); print((Z.sB_append.unstack('sf') * 100).round(1).to_string())
print('\n=== RQ3c Trend within the run: last tenth / second tenth (cell values)')
for c in ['T_trigger', 'B2_append', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite', 'B3_postAppend']: print(c); print(Z['trend_' + c].unstack('sf').round(2).to_string())
print('\n=== RQ3d stability')
print('within the runs: p95/p50 of the trigger, quantiles over the runs'); print(R.groupby('format').p95_p50.describe()[['min', '25%', '50%', '75%', 'max']].round(2).to_string())
print('share of batches above twice the run median (all batches per format):', {f: round((g.T_trigger > 2 * g.groupby(['sf', 'mopt', 'rep']).T_trigger.transform('median')).mean() * 100, 1) for f, g in B.groupby('format')})
print('runs without such a batch:', R[R.share_gt2 == 0].groupby('format').size().to_dict(), 'of 36 each')
g = R.groupby(key); 
for c in ['T_trigger', 'B2_append', 'A2_physicalWrite', 'A3_postWrite']:
    s = (g[c].max() / g[c].min() - 1); print('between the runs (max/min-1) %-18s median %.3f | cells over 10 %%: %d of %d' % (c, s.median(), (s > .1).sum(), len(s)))
def vz(x, c):
    x = x.copy(); x['y'] = np.log(x[c].clip(lower=1)); x['cell'] = x.sf.astype(str) + '_' + x.mopt.astype(str); x['run'] = x.cell + '_' + x.rep.astype(str)
    tot = ((x.y - x.y.mean()) ** 2).sum(); mz = x.groupby('cell').y.transform('mean'); ml = x.groupby('run').y.transform('mean')
    return ((mz - x.y.mean()) ** 2).sum() / tot, ((ml - mz) ** 2).sum() / tot, ((x.y - ml) ** 2).sum() / tot
print('variance decomposition of log(time): cells / repetitions / within the run')
for f, x in B.groupby('format'):
    for c in ['T_trigger', 'B2_append', 'A2_physicalWrite']: print('  %-8s %-18s %.2f / %.2f / %.2f' % ((f, c) + vz(x, c)))
print('\n=== RQ4 Boundary: shift L - A2 (ms), cell values; range over SF')
for (f, mo), g2 in Z.groupby(level=[0, 1]):
    print('%-8s %7d | shift %s ms | share of batches with shift > 0: %s %% | minimum %s ms | shift / time after the write %s' % (f, mo, sp(g2.A4_boundaryShift), sp(g2.shift_pos, 100), sp(g2.shift_min), sp(g2.shift_rel, 1, 2)))
print('Delta Lake by number of append jobs (all batches): median shift / time after the write'); print(B[B.format == 'delta'].groupby(['mopt', 'n_append_jobs'])[['A4_boundaryShift', 'A3_postWrite']].median().round(0).to_string())
print('\n=== SUPPLEMENT runs without in-process instrumentation (SF50), median of the three run medians in ms; next to it with instrumentation')
K = []
for r in [r for r in L.runs() if r['run_type'] == 'reference']:
    d = pd.read_csv(os.path.join(E, 'batches_without', r['run_key'] + '.csv')); d = d[(d.b > 0) & (d.rows > 0.6 * r['mopt'])]
    K.append(dict(format=r['format'], mopt=r['mopt'], rep=r['rep'], n=len(d), T_trigger=d.trig.median(), B2_append=d.append.median(), A1_preWrite=d.preWrite.median(), A2_physicalWrite=d.physWrite.median(), A3_postWrite=d.postWrite.median()))
K = pd.DataFrame(K); K.to_csv(os.path.join(E, 'rq_runs_without_instr.csv'), index=False); k = K.groupby(['format', 'mopt']).median(numeric_only=True); z50 = Z.xs(50, level='sf')
for c in ['T_trigger', 'B2_append', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite']:
    print(c); print(pd.DataFrame({'reference': k[c].round(0), 'instrumented': z50[c].round(0), 'without/with': (k[c] / z50[c]).round(2)}).to_string())
