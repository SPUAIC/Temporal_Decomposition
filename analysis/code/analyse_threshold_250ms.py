#!/usr/bin/env python3
"""How many micro-batches of a run show the feature "delayed write task" (slowest task of the write stage more than
250 ms above the median task), per format and MOPT? And on how many micro-batches per run does T0 in Table 8 rest
(reference runs SF 50, regular micro-batches without delayed write task; selection as in analyse_model3.py)?
Reads result files only (runs.csv, batches_without, batches_with_eventlog_anchors).
Output: results/analyse_threshold_250ms_output.txt. Changes nothing."""
import os, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_threshold_250ms_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 200)
L = pd.read_csv(os.path.join(E, 'runs.csv')); R = []
for _, r in L.iterrows():
    f = os.path.join(E, 'batches_with_eventlog_anchors' if r['run_type'] == 'instrumented' else 'batches_without', r['run_key'] + '.csv')
    d = pd.read_csv(f, usecols=['b', 'rows', 'postWrite', 'maxw', 'medw']); mo = int(r['mopt'])
    if r['run_type'] == 'instrumented': d['rows'] = d['rows'] / 6.0
    d = d[(d.b > 0) & (d.rows > 0.6 * mo)].sort_values('b'); g = d.maxw - d.medw
    long = (d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()) > 500 if r['format'] == 'iceberg' else pd.Series(False, index=d.index)
    reg = ~(d.b % 10).isin([9, 0]) if r['format'] == 'delta' else ~long
    R.append(dict(format=r['format'], run_type=r['run_type'], sf=int(r['sf']), mopt=mo, rep=int(r['rep']), n=len(d), mean_task_ms=d.medw.median(), distance_median_ms=g.median(), over_250_pct=100 * (g > 250).mean(), between_350_450_pct=100 * ((g > 350) & (g < 450)).mean(), regular=int(reg.sum()), regular_without_delay=int((reg & (g <= 250)).sum())))
R = pd.DataFrame(R)
p('=== Share of micro-batches with a distance over 250 ms between the slowest and the median write task, per format and MOPT (range and median of the runs, percent)')
p(R.groupby(['format', 'mopt']).agg(runs=('n', 'size'), mean_task_min=('mean_task_ms', 'min'), mean_task_max=('mean_task_ms', 'max'), distance_min=('distance_median_ms', 'min'), distance_median=('distance_median_ms', 'median'), distance_max=('distance_median_ms', 'max'), over_250_min=('over_250_pct', 'min'), over_250_median=('over_250_pct', 'median'), over_250_max=('over_250_pct', 'max'), z350_450_min=('between_350_450_pct', 'min'), z350_450_max=('between_350_450_pct', 'max')).round(1).to_string())
p('\n=== The same separately for runs with and without in-process instrumentation')
p(R.groupby(['format', 'mopt', 'run_type']).agg(runs=('n', 'size'), over_250_min=('over_250_pct', 'min'), over_250_median=('over_250_pct', 'median'), over_250_max=('over_250_pct', 'max')).round(1).to_string())
x = R[R.mopt == 2560000]; p('\n2.56M, all %d runs: median write task %.0f to %.0f ms | share over 250 ms %.1f to %.1f %% | median Iceberg %.1f %%, Delta %.1f %%' % (len(x), x.mean_task_ms.min(), x.mean_task_ms.max(), x.over_250_pct.min(), x.over_250_pct.max(), x[x.format == 'iceberg'].over_250_pct.median(), x[x.format == 'delta'].over_250_pct.median()))
p('\n=== Reference runs SF 50 (basis of T0 in Table 8): evaluated, regular, and regular micro-batches without delayed write task per run')
p(R[(R.run_type == 'reference') & (R.sf == 50)][['format', 'mopt', 'rep', 'n', 'regular', 'regular_without_delay', 'over_250_pct']].sort_values(['format', 'mopt', 'rep']).round(1).to_string(index=False))
out.close()
