#!/usr/bin/env python3
"""Note below Table 4: cell Iceberg, SF 200, 160k, with in-process instrumentation. Median of the append against the sum of the medians of the
three intervals; share of micro-batches with a delayed write task (slowest task of the write stage more than 250 ms above the
median task; Section 3.5), with a delay in the commit (time after the write 300 to 500 ms above its rolling median of 101
micro-batches; rule from analyse_delay_commit_ev.py, Section 4.3.3) and with a longer commit (more than 500 ms above it).
For comparison all twelve instrumented Iceberg runs at 160k.
Section 4.3.2: Delta Lake, SF 500, 160k, with in-process instrumentation, position 9: time after the write in the first and in the last
1,000 commits and slope of the bin medians.
Reads result files only (runs.csv, batches_with_eventlog_anchors). Output: results/analyse_cell_iceberg_sf200_output.txt. Changes nothing."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_cell_iceberg_sf200_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40); pd.set_option('display.max_rows', 200)
L = pd.read_csv(os.path.join(E, 'runs.csv'))
def load(r, col_list):
    d = pd.read_csv(os.path.join(E, 'batches_with_eventlog_anchors', r['run_key'] + '.csv'), usecols=col_list); d['rows'] = d['rows'] / 6.0
    return d[(d.b > 0) & (d.rows > 0.6 * int(r['mopt']))].sort_values('b')

p('=== Iceberg, 160k, with in-process instrumentation, per run: medians (ms) and shares of the micro-batches (percent)')
Z = []; G = {}
for _, r in L[(L.format == 'iceberg') & (L.run_type == 'instrumented') & (L.mopt == 160000)].sort_values(['sf', 'rep']).iterrows():
    d = load(r, ['b', 'rows', 'append', 'preWrite', 'physWrite', 'postWrite', 'maxw', 'medw'])
    exc = d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()
    w = (d.maxw - d.medw) > 250; q = (exc >= 300) & (exc <= 500); long = exc > 500; G[(int(r['sf']), int(r['rep']))] = (d, w | q | long)
    Z.append(dict(sf=int(r['sf']), rep=int(r['rep']), n=len(d), append=d['append'].median(), pre=d.preWrite.median(), phys=d.physWrite.median(), post=d.postWrite.median(),
                  sum_intervalle=d.preWrite.median() + d.physWrite.median() + d.postWrite.median(), write_task_delay=100 * w.mean(), commit_300_500=100 * q.mean(),
                  commit_over_500=100 * long.mean(), write_task_or_commit_300_500=100 * (w | q).mean(), write_task_or_commit_ab_300=100 * (w | q | long).mean(), both=100 * (w & q).mean()))
Z = pd.DataFrame(Z); p(Z.round(1).to_string(index=False))
p('\n=== Cells (median of the three run medians, ms)')
C = Z.groupby('sf')[['append', 'pre', 'phys', 'post']].median(); C['sum_intervalle'] = C.pre + C.phys + C.post; p(C.round(1).to_string())
x = Z[Z.sf == 200]
p('\nCell SF 200: append %.0f ms against %.0f + %.0f + %.0f = %.0f ms' % (C.loc[200, 'append'], C.loc[200, 'pre'], C.loc[200, 'phys'], C.loc[200, 'post'], C.loc[200, 'sum_intervalle']))
p('Cell SF 200, range of the three runs: delayed write task %.1f to %.1f %% | delay in the commit (300 to 500 ms) %.1f to %.1f %% | longer commit (over 500 ms) %.1f to %.1f %%' % (x.write_task_delay.min(), x.write_task_delay.max(), x.commit_300_500.min(), x.commit_300_500.max(), x.commit_over_500.min(), x.commit_over_500.max()))
p('Cell SF 200, range of the three runs: write task or commit (300 to 500 ms) %.1f to %.1f %% | write task or commit (from 300 ms) %.1f to %.1f %%' % (x.write_task_or_commit_300_500.min(), x.write_task_or_commit_300_500.max(), x.write_task_or_commit_ab_300.min(), x.write_task_or_commit_ab_300.max()))
for rep in (1, 2, 3):
    d, v = G[(200, rep)]; p('   run %d: median of the append without delay %.0f ms (n = %d), with a delay in the write or in the commit %.0f ms (n = %d)' % (rep, d['append'][~v].median(), int((~v).sum()), d['append'][v].median(), int(v.sum())))

p('\n=== Delta Lake, SF 500, 160k, with in-process instrumentation, position 9: time after the write (ms)')
D = []
for _, r in L[(L.format == 'delta') & (L.run_type == 'instrumented') & (L.mopt == 160000) & (L.sf == 500)].sort_values('rep').iterrows():
    d = load(r, ['b', 'rows', 'postWrite']); d['rep'] = int(r['rep']); D.append(d)
D = pd.concat(D); p9 = D[D.b % 10 == 9]
for w in (1000, 100):
    m = p9.groupby(p9.b // w * w).postWrite.median(); xs = (m.index + w / 2) / 1000.0; st, ac = np.polyfit(xs, m.values, 1)
    p('bins of %d commits: %d bins | first %.0f ms, last %.0f ms | fit %.1f ms per 1,000 commits, intercept %.0f ms, R2 %.3f' % (w, len(m), m.iloc[0], m.iloc[-1], st, ac, np.corrcoef(xs, m.values)[0, 1] ** 2))
p('median in the first 1,000 commits %.0f ms, in the last 1,000 commits (from 8,000) %.0f ms' % (p9[p9.b < 1000].postWrite.median(), p9[p9.b >= 8000].postWrite.median()))
for rep, g in p9.groupby('rep'): p('   run %d: first 1,000 commits %.0f ms, last 1,000 commits %.0f ms' % (rep, g[g.b < 1000].postWrite.median(), g[g.b >= 8000].postWrite.median()))
out.close()
