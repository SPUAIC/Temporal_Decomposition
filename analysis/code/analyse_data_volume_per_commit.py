#!/usr/bin/env python3
"""Checks the statement on the design of the experiment: the scale factor determines the length of a run, not the size of a micro-batch;
tables with the same number of commits have received the same data volume at every scale factor.
Per MOPT level and scale factor: number of records per micro-batch (without batch 0 and the last one) and sum of the records of
commits 1 to the end of the window of Table A3 (160k: 800, 640k: 220, 2.56M: 55), over all runs with and without in-process instrumentation.
Reads result files only (runs.csv, batches_with_eventlog_anchors, batches_without). Output: results/analyse_data_volume_per_commit_output.txt. Changes nothing."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_data_volume_per_commit_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40)
L = pd.read_csv(os.path.join(E, 'runs.csv')); END = {160000: 800, 640000: 220, 2560000: 55}; Z = []
for _, r in L.iterrows():
    instrumented = r['run_type'] == 'instrumented'
    d = pd.read_csv(os.path.join(E, 'batches_with_eventlog_anchors' if instrumented else 'batches_without', r['run_key'] + '.csv'), usecols=['b', 'rows']).sort_values('b')
    if instrumented: d['rows'] = d['rows'] / 6.0                                    # with in-process instrumentation the engine counts each of the six reads
    n = int(d.b.max()); full = d[(d.b >= 1) & (d.b < n)]; e = END[int(r['mopt'])]
    Z.append(dict(format=r['format'], run_type=r['run_type'], sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), last_batch=n, min_per_batch=full.rows.min(), max_per_batch=full.rows.max(),
                  sum_to_55=d[(d.b >= 1) & (d.b <= 55)].rows.sum(), sum_to_window_end=d[(d.b >= 1) & (d.b <= e)].rows.sum() if n > e else np.nan))
Z = pd.DataFrame(Z); p('runs:', len(Z))
p('\n=== Records per micro-batch (without batch 0 and the last one), smallest and largest value over all runs')
p(Z.groupby('mopt').agg(smallest=('min_per_batch', 'min'), largest=('max_per_batch', 'max')).to_string())
for sp, caption in (('sum_to_55', 'commits 1 to 55'), ('sum_to_window_end', 'Commits 1 to the end of the window of Table A3 (160k: 800, 640k: 220, 2.56M: 55)')):
    p('\n=== Sum of the records,', caption + ': smallest and largest value per MOPT and scale factor (all runs of the cell, both formats)')
    t = Z.dropna(subset=[sp]).groupby(['mopt', 'sf'])[sp].agg(['min', 'max', 'count']); p(t.to_string())
    g = Z.dropna(subset=[sp]).groupby('mopt')[sp].agg(['min', 'max']); g['difference_records'] = g['max'] - g['min']; g['difference_percent'] = 100 * (g['max'] - g['min']) / g['min']
    p('largest difference between two runs of one MOPT level:'); p(g.to_string(float_format=lambda v: '%.5f' % v if abs(v) < 1 else '%.0f' % v))
out.close()
