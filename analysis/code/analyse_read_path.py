#!/usr/bin/env python3
"""Statements on the read path of the state queries from the result files:
1 slope of the run time of the state queries per cell (internal_times_q_slopes.csv: per run from bin medians of 100 commits, runs with at least 800 commits);
2 run time at an equal number of commits (state_queries_window_runs.csv: median of the three run medians per cell and commit window), first and last values at SF 500 / 160k;
3 single queries (state_queries_single_cells.csv);
4 records read per commit (stage_metrics_records.csv, column b);
5 source scans and number of jobs of the state queries (internal_times_q_cells.csv); slope of the scans before and after the append per run from job_classes
  (bin medians of 100 commits, runs with at least 800 commits, filter as in analyse_internal_times2.py).
Reads result files only. Output: results/analyse_read_path_output.txt. Changes nothing."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_read_path_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40); pd.set_option('display.max_rows', 200)
G = ['format', 'sf', 'mopt']
S = pd.read_csv(os.path.join(E, 'internal_times_q_slopes.csv'))
p('=== 1 Slope of the run time of the state queries (ms per 1,000 commits): cell value = median of the three runs; R2 of the line')
z = S.groupby(G).agg(commits=('commits', 'median'), slope=('d_Q_b', 'median'), slope_min=('d_Q_b', 'min'), slope_max=('d_Q_b', 'max'), r2=('d_Q_r2', 'median'), runs=('d_Q_b', 'size')); p(z.round(2).to_string())
for f, g in z.groupby(level=0): p('%s: cell medians %.2f to %.2f ms per 1,000 commits | R2 (median per cell) %.2f to %.2f | cells %d' % (f, g.slope.min(), g.slope.max(), g.r2.min(), g.r2.max(), len(g)))
T = pd.read_csv(os.path.join(E, 'state_queries_window_runs.csv'))
p('\n=== 2 Run time at an equal number of commits (ms): range of the cell medians per commit window')
for (fen, f), g in T.groupby(['window', 'format'], sort=False): p('  %-10s %-8s cells %2d | %6.1f to %6.1f | (max - min) / min %.1f %%' % (fen, f, len(g), g['median'].min(), g['median'].max(), 100 * (g['median'].max() - g['median'].min()) / g['median'].min()))
p('  SF 500 / 160k, first and last window:'); p(T[(T.sf == 500) & (T.mopt == 160000) & T.window.isin(['1-50', '8500-8999'])][['format', 'window', 'median', 'min', 'max']].to_string(index=False))
Q = pd.read_csv(os.path.join(E, 'state_queries_single_cells.csv'))
p('\n=== 3 Single queries, SF 500: median of the first and the last 100 commits (ms), slope (ms per 1,000 commits)'); p(Q.to_string(index=False))
X = pd.read_csv(os.path.join(E, 'stage_metrics_records.csv')); X = X[X.run_type == 'instrumented']
p('\n=== 4 Records read per commit (slope b of the line records against commits), instrumented runs')
p(X.groupby(['format', 'what']).agg(runs=('b', 'size'), b_min=('b', 'min'), b_median=('b', 'median'), b_max=('b', 'max'), r2_min=('r2', 'min')).round(4).to_string())
C = pd.read_csv(os.path.join(E, 'internal_times_q_cells.csv'))
p('\n=== 5 Source scans (cell medians, ms) and jobs of the state queries per micro-batch')
p(C[G + ['d_S_pre', 'd_S_post', 'n_Q']].to_string(index=False)); k = C[C.mopt == 160000]
p('at 160k: scan before the append %.0f to %.0f ms | scans after the append %.0f to %.0f ms' % (k.d_S_pre.min(), k.d_S_pre.max(), k.d_S_post.min(), k.d_S_post.max()))
L = pd.read_csv(os.path.join(E, 'runs.csv')); R = []
for _, r in L[L.run_type == 'instrumented'].iterrows():
    j = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz'), usecols=['batch', 'rc', 'd_S_pre', 'd_S_post']); j = j[(j.batch > 0) & (j.rc > 0.6 * int(r['mopt']))]
    if j.batch.max() < 800: continue
    o = dict(format=r['format'], sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), commits=int(j.batch.max()))
    for y in ('d_S_pre', 'd_S_post'):
        c = j.assign(k=j.batch // 100 * 100 + 50).groupby('k')[y].median(); o[y + '_b'] = np.polyfit(c.index, c.values, 1)[0] * 1000; o[y + '_first'] = c.iloc[0]; o[y + '_last'] = c.iloc[-1]
    R.append(o)
R = pd.DataFrame(R); p('Slope of the scans per cell (median of the three runs, ms per 1,000 commits), first and last bin (ms):')
p(R.groupby(G)[['commits', 'd_S_pre_b', 'd_S_pre_first', 'd_S_pre_last', 'd_S_post_b', 'd_S_post_first', 'd_S_post_last']].median().round(1).to_string())
p('largest slope of a run: scan before the append %.1f, scans after the append %.1f ms per 1,000 commits' % (R.d_S_pre_b.max(), R.d_S_post_b.max()))
out.close()
