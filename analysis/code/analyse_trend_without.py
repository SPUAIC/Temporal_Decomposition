#!/usr/bin/env python3
"""Trend without instrumentation over 9,000 commits (reference runs SF 500 / 160k, both formats), per run and as the median of the three runs:
append (mean, median), trigger (mean, median), throughput (records / trigger time), share of the append in the trigger, in the first and the last 500 commits.
Anchors from the event log (results/batches_without). Writes results/trend_without_runs.csv."""
import os, pandas as pd, numpy as np
import run_list as L
E = L.RESULTS; out = []
for r in L.runs():
    if not (r['run_type'] == 'reference' and int(r['sf']) == 500 and int(r['mopt']) == 160000): continue
    f = os.path.join(E, 'batches_without', r['run_key'] + '.csv')
    if not os.path.exists(f): continue
    d = pd.read_csv(f, usecols=['b', 'rows', 'trig', 'append']); n_all = len(d); d = d[(d.b > 0) & (d.rows > 0.6 * 160000)].sort_values('b')
    for name, h in (('early', d[d.b <= 500]), ('late', d[d.b >= 8500]), ('total', d)):
        out.append(dict(format=r['format'], rep=int(r['rep']), window=name, n=len(h), b_min=int(h.b.min()), b_max=int(h.b.max()), rows_med=h.rows.median(), rows_min=h.rows.min(), append_mean=h.append.mean(), append_median=h.append.median(),
                        trig_mean=h.trig.mean(), trig_median=h.trig.median(), throughput=h.rows.sum() / h.trig.sum(), share_append=h.append.sum() / h.trig.sum() * 100, rest_mean=(h.trig - h.append).mean()))
o = pd.DataFrame(out); o.to_csv(os.path.join(E, 'trend_without_runs.csv'), index=False); pd.set_option('display.width', 250)
print(o.round(1).to_string(index=False))
print('\nMedian of the three runs (minimum to maximum):')
for (f, fe), g in o.groupby(['format', 'window']):
    print('  %-8s %-7s ' % (f, fe) + ' | '.join('%s %.1f (%.1f to %.1f)' % (c, g[c].median(), g[c].min(), g[c].max()) for c in ('append_mean', 'append_median', 'trig_mean', 'trig_median', 'throughput', 'share_append', 'rest_mean')))
print('\nDecrease of the throughput per run (%):')
for f, g in o.groupby('format'):
    p = g.pivot(index='rep', columns='window', values='throughput'); x = (p.late / p.early - 1) * 100; print('  ', f, [round(v, 1) for v in x], '| Median %.1f' % x.median(), '| append median increase %:', [round(v, 1) for v in ((g.pivot(index='rep', columns='window', values='append_median').late / g.pivot(index='rep', columns='window', values='append_median').early - 1) * 100)])
