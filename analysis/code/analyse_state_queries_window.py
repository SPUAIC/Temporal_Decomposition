# Table of the state queries (run time of the state queries at equal table state) per run.
# The table takes per cell the median over the micro-batches of all three runs in the commit window (analyse_internal_times2.py).
# Question: does a single run (in particular Iceberg SF 100 / 2.56M run 1, app-20261110182640-1105) shift a value?
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import run_list as L
E = L.RESULTS; D = []
for r in [r for r in L.runs() if r['run_type'] == 'instrumented']:
    j = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz'), usecols=['batch', 'rc', 'd_Q'])
    d = j[(j.batch > 0) & (j.rc > 0.6 * int(r['mopt']))].copy()
    for k in ['format', 'sf', 'mopt', 'rep']: d[k] = r[k] if k == 'format' else int(r[k])
    D.append(d)
D = pd.concat(D, ignore_index=True); G = ['format', 'sf', 'mopt']; out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 300); Z = []
for lo, hi in [(1, 50), (150, 220), (800, 899), (1700, 1799), (3400, 3599), (8500, 8999)]:
    x = D[(D.batch >= lo) & (D.batch <= hi)]
    pool = x.groupby(G).d_Q.median().rename('pooled'); lm = x.groupby(G + ['rep']).d_Q.median().groupby(level=[0, 1, 2]).agg(['median', 'min', 'max', 'count'])
    t = pd.concat([pool, lm], axis=1).reset_index(); t['window'] = '%d-%d' % (lo, hi); t['dev_pct'] = (t.pooled / t['median'] - 1) * 100; t['range_pct'] = (t['max'] / t['min'] - 1) * 100
    t = t[t['count'] == 3] if lo > 1 else t; Z.append(t)
    for f in ('iceberg', 'delta'):
        y = t[t.format == f]
        p('Commits %-10s %-7s cells %2d | pooled %4.0f-%4.0f | median of the run medians %4.0f-%4.0f | largest deviation pooled against median of the runs %.1f %% | largest range of the three runs %.1f %%'
          % ('%d-%d' % (lo, hi), f, len(y), y.pooled.min(), y.pooled.max(), y['median'].min(), y['median'].max(), y.dev_pct.abs().max(), y.range_pct.max()))
Z = pd.concat(Z); Z.to_csv(os.path.join(E, 'state_queries_window_runs.csv'), index=False)
p(); p('Iceberg SF 100 / 2.56M, window 1-50, per run:'); x = D[(D.format == 'iceberg') & (D.sf == 100) & (D.mopt == 2560000) & (D.batch <= 50)]
p(x.groupby('rep').d_Q.agg(['median', 'mean', 'count']).round(1).to_string()); p('pooled: %.1f | without run 1: %.1f' % (x.d_Q.median(), x[x.rep != 1].d_Q.median()))
p(); p('Cells with a range of the three runs over 5 % or a deviation pooled against median of the runs over 2 %:')
p(Z[(Z.range_pct > 5) | (Z.dev_pct.abs() > 2)].round(1).to_string(index=False))
open(os.path.join(E, 'analyse_state_queries_window_output.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
