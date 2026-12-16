#!/usr/bin/env python3
"""Stage metrics of the jobs that depend on the table state, all 96 runs (input: results/stage_metrics/<run_key>.csv.gz from compute_stage_metrics.py).
Per run: fit of a line to the bin medians (bins of 100 commits; bins of 10 with fewer than 800 commits) against the commit number.
Cell value: median of the three runs.  Output: stage_metrics_runs.csv, stage_metrics_cells.csv and text."""
import os, numpy as np, pandas as pd, warnings; warnings.filterwarnings('ignore')
import run_list as L
E = L.RESULTS; pd.set_option('display.width', 260); pd.set_option('display.max_columns', 60)
def fit(g, y):
    g = g[g[y].notna()]; n = g.batch.max()
    if len(g) < 20: return np.nan, np.nan, np.nan, np.nan, np.nan
    w = 100 if n >= 800 else 10; c = g.assign(c=g.batch // w * w + w / 2).groupby('c')[y].median()
    if len(c) < 4: return np.nan, np.nan, np.nan, np.nan, np.nan
    s, a = np.polyfit(c.index, c.values, 1); r = np.corrcoef(c.index, c.values)[0, 1] if c.std() > 0 else np.nan
    return a, s, r * r, c.iloc[0], c.iloc[-1]
R = []
def line(r, what, g, cols):
    d = dict(format=r['format'], run_type=r['run_type'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], what=what, commits=int(g.batch.max()) if len(g) else 0, n=len(g))
    for y in cols:
        a, s, r2, e, l = fit(g, y); d[y + '_a'] = a; d[y + '_b'] = s * 1000 if y != 'inrecs' else s; d[y + '_r2'] = r2; d[y + '_first'] = e; d[y + '_last'] = l
    R.append(d)
for r in sorted(L.runs(), key=lambda r: (r['format'], r['run_type'], r['sf'], r['mopt'], r['rep'])):
    K = pd.read_csv(os.path.join(E, 'stage_metrics', r['run_key'] + '.csv.gz')); K = K[(K.batch > 0) & (K.rc > 0.6 * r['mopt'])].copy(); K['pos'] = K.batch % 10
    K['rest'] = K.wall - K.run - K.deser      # sum of the task durations outside run time and deserialization in the executor
    if r['format'] == 'delta':
        av = K[(K.cls == 'A_v') & (K.k == 0)]
        line(r, 'D1 job before the write', av[av.pos.between(1, 8)], ['inrecs', 'dur', 's_in', 's_50', 's_1', 'cpu', 'run', 's_in_cpu', 's_50_cpu', 'shw', 'ntasks'])
        p9 = K[(K.cls == 'A_n') & (K.pos == 9)]
        line(r, 'D2 pos. 9: second snapshot job', p9[p9.k == 1], ['inrecs', 'dur', 's_in', 's_50', 'cpu'])
        line(r, 'D3 pos. 9: writing the checkpoint', p9[p9.k == 2], ['inrecs', 'dur', 's_1', 's_1_cpu', 'cpu', 'shw'])
        line(r, 'D4 job after the write (pos. 1-8)', K[(K.cls == 'A_n') & K.pos.between(1, 8) & (K.k == 0)], ['inrecs', 'dur', 'cpu'])
        if r['run_type'] == 'instrumented':
            q = K[(K.cls == 'Q') & (K.ntasks == 80)].copy(); q['i'] = q.groupby('batch').cumcount()
            for i in (0, 1): line(r, 'D5 history, call %d' % (i + 1), q[q.i == i], ['inrecs', 'dur', 'run', 'cpu', 'deser', 'wall', 'rest'])
    else:
        if r['run_type'] == 'instrumented':
            q = K[K.cls == 'Q'].copy(); q['v'] = q.inrecs / (q.batch + 1)
            en = q[(q.v > 6) & (q.v < 20)].sort_values('inrecs').groupby('batch').tail(1); line(r, 'I1 .entries', en, ['inrecs', 'dur', 's_in', 'run', 'cpu', 'deser', 'wall', 'rest', 'ntasks'])
            sn = q[(q.ntasks == 1) & (q.v > 0.5) & (q.v < 2)].copy(); sn['i'] = sn.groupby('batch').cumcount(); sn['nj'] = sn.groupby('batch').job.transform('count')
            for i in range(4): line(r, 'I2 .snapshots, query %d' % (i + 1), sn[(sn.i == i) & (sn.nj == 4)], ['inrecs', 'dur', 'run', 'cpu', 'deser', 'wall', 'rest'])
    aw = K[(K.cls == 'A_w') & (K.k == 0)]; line(r, 'W Write-Job', aw[aw.pos.between(1, 8)], ['inrecs', 'outrecs'] if False else ['dur', 'cpu', 'run'])
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'stage_metrics_runs.csv'), index=False)
num = [c for c in R.columns if c not in ('format', 'run_type', 'sf', 'mopt', 'rep', 'what')]
Z = R.groupby(['format', 'what', 'run_type', 'sf', 'mopt'])[num].median().reset_index(); Z.to_csv(os.path.join(E, 'stage_metrics_cells.csv'), index=False)
print('runs', R[['format', 'run_type', 'sf', 'mopt', 'rep']].drop_duplicates().shape[0], '| rows', len(R))
def tab(what, cols, long=True, fmt=None):
    x = Z[Z.what == what]; x = x[x.commits >= 800] if long else x
    print(x[['run_type', 'sf', 'mopt', 'commits'] + cols].round(2).to_string(index=False))
print('\n=== 1 Delta Lake, job before the write (positions 1-8): records read per commit (inrecs_b), all 48 runs; cell medians')
x = Z[Z.what == 'D1 job before the write']; print(x.pivot_table(index=['run_type', 'sf'], columns='mopt', values='inrecs_b').round(2).to_string()); y = R[R.what == 'D1 job before the write']
print('    per run: minimum %.3f, maximum %.3f, median %.3f | intercept median %.1f | R2 minimum %.4f | runs %d' % (y.inrecs_b.min(), y.inrecs_b.max(), y.inrecs_b.median(), y.inrecs_a.median(), y.inrecs_r2.min(), len(y)))
print('\n=== 1a Delta Lake, job before the write, runs with at least 800 commits: slope in ms per 1000 commits (duration of the job, stage that reads the log [s_in], stage with 50 tasks [s_50], stage with one task [s_1], CPU sum), first and last bin')
tab('D1 job before the write', ['dur_b', 's_in_b', 's_50_b', 's_1_b', 'cpu_b', 's_in_cpu_b', 's_50_cpu_b', 'dur_first', 'dur_last', 's_in_first', 's_in_last', 's_50_first', 's_50_last', 'inrecs_last', 'shw_last', 'ntasks_last'])
x = Z[(Z.what == 'D1 job before the write') & (Z.commits >= 800)].copy(); x['share_s_in'] = x.s_in_b / x.dur_b; x['share_s_50'] = x.s_50_b / x.dur_b; x['us_per_ds'] = x.dur_b / x.inrecs_b; x['bytes_per_ds'] = x.shw_last / x.inrecs_last; x['cpu_share_s_in'] = x.s_in_cpu_b / x.s_in_b
print('    shares in the growth of the job, microseconds of job duration per record read, shuffle bytes per record, CPU time of the reading stage / its duration (slopes):'); print(x[['run_type', 'sf', 'mopt', 'share_s_in', 'share_s_50', 'us_per_ds', 'bytes_per_ds', 'cpu_share_s_in']].round(2).to_string(index=False))
y = R[(R.what == 'D1 job before the write') & (R.commits >= 800)]; print('    per run (n=%d): slope of job duration %.0f to %.0f; s_in %.0f to %.0f; s_50 %.0f to %.0f ms per 1000 commits' % (len(y), y.dur_b.min(), y.dur_b.max(), y.s_in_b.min(), y.s_in_b.max(), y.s_50_b.min(), y.s_50_b.max()))
print('\n=== 2 Delta Lake, position 9, runs with at least 800 commits: second snapshot job and writing the checkpoint (slope ms per 1000 commits; s_1 = stage with one task)')
tab('D2 pos. 9: second snapshot job', ['inrecs_b', 'dur_b', 's_in_b', 's_50_b', 'dur_first', 'dur_last'])
tab('D3 pos. 9: writing the checkpoint', ['inrecs_b', 'dur_b', 's_1_b', 's_1_cpu_b', 'dur_first', 'dur_last', 's_1_first', 's_1_last', 'shw_last'])
print('\n=== 3 Delta Lake, job after the write at positions 1-8, runs with at least 800 commits'); tab('D4 job after the write (pos. 1-8)', ['inrecs_b', 'dur_b', 'dur_first', 'dur_last', 'inrecs_last'])
print('\n=== 4 Delta Lake, queries of the history (jobs with 80 tasks), instrumented runs: records per commit; slope ms per 1000 commits for job duration, run time and CPU time in the executor (sum over the tasks); last bin')
for i in (1, 2): print('  call', i); tab('D5 history, call %d' % i, ['inrecs_b', 'dur_b', 'run_b', 'cpu_b', 'deser_b', 'dur_first', 'dur_last', 'run_first', 'run_last', 'cpu_last', 'deser_last', 'inrecs_last'])
print('  all 36 runs, records per commit:'); x = Z[Z.what.str.startswith('D5')]; print(x.pivot_table(index=['what', 'sf'], columns='mopt', values='inrecs_b').round(3).to_string())
print('\n=== 5 Iceberg, query .entries, instrumented runs: records per commit (all 36 runs)'); x = Z[Z.what == 'I1 .entries']; print(x.pivot_table(index='sf', columns='mopt', values='inrecs_b').round(2).to_string())
print('    with at least 800 commits: slopes ms per 1000 commits'); tab('I1 .entries', ['inrecs_b', 'dur_b', 's_in_b', 'run_b', 'cpu_b', 'dur_first', 'dur_last', 'run_last', 'cpu_last', 'ntasks_first', 'ntasks_last', 'inrecs_last'])
print('\n=== 6 Iceberg, queries on .snapshots (jobs with one task, records read about equal to the number of commits), instrumented runs')
x = Z[Z.what.str.startswith('I2')]; print('  records per commit, all runs:'); print(x.pivot_table(index=['what', 'sf'], columns='mopt', values='inrecs_b').round(3).to_string())
for i in range(1, 5): print('  query', i); tab('I2 .snapshots, query %d' % i, ['dur_b', 'wall_b', 'run_b', 'cpu_b', 'deser_b', 'rest_b', 'dur_first', 'dur_last', 'run_first', 'run_last', 'deser_first', 'deser_last', 'rest_first', 'rest_last'])
print('\n=== 7 Write job (positions 1-8), runs with at least 800 commits: slope ms per 1000 commits'); x = Z[(Z.what == 'W Write-Job') & (Z.commits >= 800)]; print(x[['format', 'run_type', 'sf', 'mopt', 'dur_b', 'cpu_b', 'dur_first', 'dur_last']].round(1).to_string(index=False))
print('\n=== 8 Ranges of the three runs, SF 500/160k (minimum, median, maximum)')
def sp(what, cols, meas):
    x = R[(R.what == what) & (R.sf == 500) & (R.mopt == 160000) & (R.run_type == meas)]
    if len(x): print('  %-36s %-4s ' % (what, meas) + ' | '.join('%s %.4g / %.4g / %.4g' % (c, x[c].min(), x[c].median(), x[c].max()) for c in cols))
for m in ('instrumented', 'reference'):
    sp('D1 job before the write', ['inrecs_b', 'dur_b', 's_in_b', 's_50_b', 'cpu_b', 's_in_cpu_b', 'dur_first', 'dur_last', 's_in_first', 's_in_last', 's_50_first', 's_50_last', 'cpu_first', 'cpu_last', 'shw_last'], m)
    sp('D2 pos. 9: second snapshot job', ['inrecs_b', 'dur_b', 'dur_first', 'dur_last'], m); sp('D3 pos. 9: writing the checkpoint', ['inrecs_b', 'dur_b', 's_1_b', 's_1_cpu_b', 'dur_first', 'dur_last', 's_1_first', 's_1_last'], m)
    sp('D4 job after the write (pos. 1-8)', ['dur_b', 'dur_first', 'dur_last'], m); sp('W Write-Job', ['run_first', 'run_last', 'cpu_first', 'cpu_last', 'dur_first', 'dur_last'], m)
for w in ('D5 history, call 1', 'D5 history, call 2'): sp(w, ['inrecs_b', 'dur_b', 'run_b', 'cpu_b', 'dur_first', 'dur_last', 'run_first', 'run_last', 'cpu_first', 'cpu_last', 'deser_last'], 'instrumented')
sp('I1 .entries', ['inrecs_b', 'dur_b', 'run_b', 'cpu_b', 'dur_first', 'dur_last', 'run_first', 'run_last', 'cpu_first', 'cpu_last'], 'instrumented')
for i in range(1, 5): sp('I2 .snapshots, query %d' % i, ['inrecs_b', 'dur_b', 'run_b', 'deser_b', 'rest_b', 'dur_first', 'dur_last', 'run_first', 'run_last', 'deser_first', 'deser_last', 'rest_first', 'rest_last'], 'instrumented')
x = R[(R.what == 'D1 job before the write') & (R.commits >= 800)].copy(); x['us'] = x.dur_b / x.inrecs_b; x['a_in'] = x.s_in_b / x.dur_b; x['a_50'] = x.s_50_b / x.dur_b; x['par'] = x.s_in_cpu_b / x.s_in_b; x['bytes'] = x.shw_last / x.inrecs_last
print('  job before the write, all 24 runs with at least 800 commits: microseconds per record %.1f to %.1f (median %.1f) | share reading stage %.2f to %.2f | share stage with 50 tasks %.2f to %.2f | CPU/duration of the reading stage %.2f to %.2f | shuffle bytes per record %.0f to %.0f' % (x.us.min(), x.us.max(), x.us.median(), x.a_in.min(), x.a_in.max(), x.a_50.min(), x.a_50.max(), x.par.min(), x.par.max(), x.bytes.min(), x.bytes.max()))
print(x.groupby(['run_type', 'sf', 'mopt'])[['us', 'a_in', 'a_50', 'par']].agg(['min', 'max']).round(2).to_string())

print('\n=== 9 Records read per commit, direct fit per run over all micro-batches (without bins): slope and R2, all runs')
D = []
for r in sorted(L.runs(), key=lambda r: (r['format'], r['run_type'], r['sf'], r['mopt'], r['rep'])):
    K = pd.read_csv(os.path.join(E, 'stage_metrics', r['run_key'] + '.csv.gz')); K = K[(K.batch > 0) & (K.rc > 0.6 * r['mopt'])].copy(); K['pos'] = K.batch % 10; G = {}
    if r['format'] == 'delta':
        G['D1 job before the write'] = K[(K.cls == 'A_v') & (K.k == 0)]; p9 = K[(K.cls == 'A_n') & (K.pos == 9)]; G['D2 pos. 9: second snapshot job'] = p9[p9.k == 1]; G['D3 pos. 9: writing the checkpoint'] = p9[p9.k == 2]
        if r['run_type'] == 'instrumented':
            q = K[(K.cls == 'Q') & (K.ntasks == 80)].copy(); q['i'] = q.groupby('batch').cumcount(); G['D5 history, call 1'] = q[q.i == 0]; G['D5 history, call 2'] = q[q.i == 1]
    elif r['run_type'] == 'instrumented':
        q = K[K.cls == 'Q'].copy(); q['nq'] = q.groupby('batch').job.transform('count'); q = q[q.nq == 10]; G['I1 .entries'] = q[q.k == 1]
        for i, k in enumerate((0, 5, 8, 9)): G['I2 .snapshots, query %d' % (i + 1)] = q[q.k == k]
        G['I3 .manifests'] = q[q.k == 6]
    for what, g in G.items():
        if len(g) < 10: continue
        s, a = np.polyfit(g.batch, g.inrecs, 1); D.append(dict(format=r['format'], run_type=r['run_type'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], what=what, n=len(g), share=len(g) / K.batch.nunique(), b=s, a=a, r2=np.corrcoef(g.batch, g.inrecs)[0, 1] ** 2, max_dev=(g.inrecs - (a + s * g.batch)).abs().max()))
D = pd.DataFrame(D); D.to_csv(os.path.join(E, 'stage_metrics_records.csv'), index=False)
print(D.groupby('what').agg(runs=('b', 'size'), b_min=('b', 'min'), b_median=('b', 'median'), b_max=('b', 'max'), a_median=('a', 'median'), r2_min=('r2', 'min'), max_dev=('max_dev', 'max'), share_min=('share', 'min')).round(4).to_string())
x = D[D.what == 'D1 job before the write']; print('  D1 by instrumentation:', x.groupby('run_type').b.agg(['size', 'min', 'max']).round(4).to_dict('index'))
