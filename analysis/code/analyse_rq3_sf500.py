#!/usr/bin/env python3
"""RQ3 and RQ2 over 9,000 commits: Delta Lake, SF 500, MOPT 160k, three runs each with and without in-process instrumentation, both groups with anchors from the event log
(without: batches_without; with: batches_with_eventlog_anchors). Cell value = median of the three run medians; range = minimum and maximum of the three runs.
1) Intervals of the append per commit window (equal table state), with/without, ratio.  2) Slopes per run.  3) Period of ten commits (positions 9 and 0).
4) Trend of the difference with minus without.  5) Trigger, throughput and share of the period without instrumentation.  6) Slope per section of the run.  7) Short phases with longer time before the write.
Writes results/rq3_sf500_*.csv and figures/rq3_sf500_*.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import run_list as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 300); E = L.RESULTS; AB = os.path.join(E, 'figures'); D = []
for r in [r for r in L.runs() if r['format'] == 'delta' and r['sf'] == 500 and r['mopt'] == 160000]:
    d = pd.read_csv(os.path.join(E, 'batches_without' if r['run_type'] == 'reference' else 'batches_with_eventlog_anchors', r['run_key'] + '.csv')).rename(columns={'b': 'batch'})
    rc = d.rows / (6 if r['run_type'] == 'instrumented' else 1); d = d[(d.batch > 0) & (rc > 0.6 * r['mopt'])].copy(); d['rc'] = rc
    d['run_type'] = r['run_type']; d['rep'] = r['rep']; d['pos'] = d.batch % 10; d['D_app'] = d.append - d.jobs_pre - d.jobdur - d.jobs_post; d['nonappend'] = d.addBatch - d.append; d['long'] = (d.maxw - d.medw) > 250; D.append(d)
D = pd.concat(D, ignore_index=True); print('runs', D.groupby(['run_type', 'rep']).ngroups, '| Batches', D.groupby('run_type').size().to_dict(), '| D_app negative:', int((D.D_app < -2).sum()), '| numInputRows/records:', D.groupby('run_type').apply(lambda x: (x.rows / x.rc).median()).to_dict())
N = D[~D.pos.isin([9, 0])]; FEN = [(1, 899), (900, 2999), (3000, 5999), (6000, 8999), (1, 8999)]; Y = ['append', 'preWrite', 'physWrite', 'postWrite', 'jobs_pre', 'jobs_post', 'D_app', 'medw', 'maxw']
def cell(x, y): m = x.groupby(['run_type', 'rep'])[y].median().groupby(level=0); return m.median(), m.min(), m.max()
V = []
for lo, hi in FEN:
    x = N[(N.batch >= lo) & (N.batch <= hi)]
    for y in Y + ['physWrite_nodelay']:
        xx = x[~x.long] if y == 'physWrite_nodelay' else x; yy = 'physWrite' if y == 'physWrite_nodelay' else y; me, mi, ma = cell(xx, yy)
        V.append(dict(window='%d-%d' % (lo, hi), quantity=y, instrumented=me['instrumented'], reference=me['reference'], diff=me['instrumented'] - me['reference'], ratio=me['instrumented'] / me['reference'] if me['reference'] else np.nan, with_min=mi['instrumented'], with_max=ma['instrumented'], without_min=mi['reference'], without_max=ma['reference'], overlaps=(mi['instrumented'] <= ma['reference']) and (mi['reference'] <= ma['instrumented'])))
V = pd.DataFrame(V); V.to_csv(os.path.join(E, 'rq3_sf500_window.csv'), index=False)
print('\n=== 1 Intervals of the append per commit window, positions 1-8 (ms): with, without, difference, ratio; ranges of the three runs'); print(V.round(3).to_string(index=False))
print('    share of batches with a delayed write task per run:', D.groupby(['run_type', 'rep']).long.mean().round(3).to_dict())
def slope(g, y, w=100):
    c = g.assign(k=g.batch // w * w + w / 2).groupby('k')[y].median(); s, a = np.polyfit(c.index, c.values, 1); return a, s * 1000, np.corrcoef(c.index, c.values)[0, 1] ** 2
S = []
for (m, rep), g in N.groupby(['run_type', 'rep']):
    for y in ['preWrite', 'jobs_pre', 'D_app', 'physWrite', 'postWrite', 'jobs_post', 'append', 'trig', 'nonappend']:
        a, b, r2 = slope(g, y); S.append(dict(run_type=m, rep=rep, quantity=y, pos='1-8', a=a, b=b, r2=r2))
for (m, rep), g in D[D.pos == 9].groupby(['run_type', 'rep']):
    for y in ['postWrite', 'jobs_post', 'append']:
        a, b, r2 = slope(g, y, 1000); S.append(dict(run_type=m, rep=rep, quantity=y, pos='9', a=a, b=b, r2=r2))
S = pd.DataFrame(S); S.to_csv(os.path.join(E, 'rq3_sf500_slopes.csv'), index=False)
print('\n=== 2 Slope per run (ms per 1000 commits) and intercept: median, minimum, maximum of the three runs'); print(S.groupby(['pos', 'quantity', 'run_type'])[['a', 'b', 'r2']].agg(['median', 'min', 'max']).round(2).to_string())
print('\n=== 3 Period of ten commits per commit window: median (of the three run medians), ms')
Z = []
for lo, hi in FEN:
    x = D[(D.batch >= lo) & (D.batch <= hi)]
    for nm, sel, y in [('postWrite pos 9', x.pos == 9, 'postWrite'), ('postWrite pos 1-8', x.pos.between(1, 8), 'postWrite'), ('preWrite pos 0', x.pos == 0, 'preWrite'), ('preWrite pos 1-8', x.pos.between(1, 8), 'preWrite'), ('jobs_pre pos 0', x.pos == 0, 'jobs_pre'), ('jobs_pre pos 1-8', x.pos.between(1, 8), 'jobs_pre'), ('append pos 9', x.pos == 9, 'append'), ('append pos 1-8', x.pos.between(1, 8), 'append')]:
        me, mi, ma = cell(x[sel], y); Z.append(dict(window='%d-%d' % (lo, hi), quantity=nm, instrumented=me['instrumented'], reference=me['reference'], ratio=me['instrumented'] / me['reference'], with_min=mi['instrumented'], with_max=ma['instrumented'], without_min=mi['reference'], without_max=ma['reference']))
Z = pd.DataFrame(Z); Z.to_csv(os.path.join(E, 'rq3_sf500_period.csv'), index=False); print(Z.round(3).to_string(index=False))
print('    jobs per batch (median) by position:'); print(D.groupby(['run_type', 'pos']).njobs.median().unstack().to_string())
print('\n=== 4 Difference with minus without per bin of 500 commits (median of the run medians), ms')
K = N.assign(k=N.batch // 500 * 500 + 250).groupby(['run_type', 'rep', 'k'])[['preWrite', 'jobs_pre', 'D_app', 'physWrite', 'postWrite', 'append', 'trig', 'nonappend']].median().groupby(level=[0, 2]).median(); U = (K.loc['instrumented'] - K.loc['reference']); U.to_csv(os.path.join(E, 'rq3_sf500_difference.csv')); print(U.round(0).to_string())
for y in ['preWrite', 'jobs_pre', 'D_app', 'nonappend', 'trig']: s, a = np.polyfit(U.index, U[y].values, 1); print('    difference %-12s = %.0f ms + %.1f ms per 1000 commits (R2 %.2f)' % (y, a, s * 1000, np.corrcoef(U.index, U[y].values)[0, 1] ** 2))
print('\n=== 5 Without instrumentation: trigger, throughput and period over the run (all positions), per window; median of the three runs')
T = []
for lo, hi in [(1, 500), (2000, 2500), (4000, 4500), (6000, 6500), (8500, 8999), (1, 8999)]:
    x = D[(D.batch >= lo) & (D.batch <= hi)]
    for m, g in x.groupby('run_type'):
        q = g.groupby('rep').apply(lambda h: pd.Series(dict(trig_median=h.trig.median(), trig_mean=h.trig.mean(), append_median=h.append.median(), append_mean=h.append.mean(), krec_per_s=h.rc.sum() / h.trig.sum(), share_time_pos9=h[h.pos == 9].trig.sum() / h.trig.sum(), append_share_trig=h.append.sum() / h.trig.sum()))).median(); T.append(dict(window='%d-%d' % (lo, hi), run_type=m, **q.to_dict()))
T = pd.DataFrame(T); T.to_csv(os.path.join(E, 'rq3_sf500_trigger.csv'), index=False); print(T.round(3).to_string(index=False))
A = D.assign(k=D.batch // 500 * 500 + 250).groupby(['run_type', 'rep', 'k']).append.mean().groupby(level=[0, 2]).median()
for m in ['instrumented', 'reference']: s, a = np.polyfit(A.loc[m].index, A.loc[m].values, 1); print('    mean append (all positions) %s: %.0f ms + %.1f ms per 1000 commits' % (m, a, s * 1000))
print('\n=== 6 Slope of the time before the write per section of the run (ms per 1000 commits), median and range of the three runs')
G = []
for lo, hi in [(1, 899), (900, 1799), (1800, 3599), (3600, 5399), (5400, 7199), (7200, 8999)]:
    for (m, rep), g in N[(N.batch >= lo) & (N.batch <= hi)].groupby(['run_type', 'rep']):
        for y in ['preWrite', 'jobs_pre']: G.append(dict(interval='%d-%d' % (lo, hi), lo=lo, run_type=m, rep=rep, quantity=y, b=slope(g, y)[1]))
G = pd.DataFrame(G); G.to_csv(os.path.join(E, 'rq3_sf500_slope_intervals.csv'), index=False); print(G.groupby(['quantity', 'lo', 'interval', 'run_type']).b.agg(['median', 'min', 'max']).round(1).unstack('run_type').to_string())
print('\n=== 7 Short phases: batches (pos. 1-8) with time before the write above 1.8 times the rolling median')
for (m, rep), g in N.groupby(['run_type', 'rep']):
    g = g.sort_values('batch'); rel = g.preWrite / g.preWrite.rolling(201, center=True, min_periods=50).median(); h = g[rel > 1.8]
    print('  %s r%d: %d Batches' % (m, rep, len(h)), '| Commits', h.batch.min() if len(h) else '-', 'to', h.batch.max() if len(h) else '-', '| time UTC', pd.to_datetime(h.P0.min(), unit='ms').strftime('%m-%d %H:%M') if len(h) else '-', 'to', pd.to_datetime(h.P0.max(), unit='ms').strftime('%H:%M') if len(h) else '-', '| largest', h.preWrite.nlargest(3).astype(int).tolist(), '| Commits', h.batch.tolist()[:12])
# figure: time before the write and position 9 with/without
fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0))
for m, ls, lab in [('instrumented', 'solid', 'with instrumentation'), ('reference', (0, (4, 2)), 'without instrumentation')]:
    for rep in [1, 2, 3]:
        g = N[(N.run_type == m) & (N.rep == rep)]; c = g.assign(k=g.batch // 100 * 100 + 50).groupby('k').preWrite.median(); ax[0].plot(c.index, c.values, color='black', linestyle=ls, linewidth=0.7, label=lab if rep == 1 else None)
        g = D[(D.run_type == m) & (D.rep == rep) & (D.pos == 9)]; c = g.assign(k=g.batch // 500 * 500 + 250).groupby('k').postWrite.median(); ax[1].plot(c.index, c.values, color='black', linestyle=ls, linewidth=0.7)
ax[0].set_title('Time before the physical write', fontsize=9); ax[1].set_title('Time after the physical write, every tenth commit', fontsize=9)
for a in ax: a.set_xlabel('commits on the target table', fontsize=9); a.set_ylabel('time (ms)', fontsize=9); a.tick_params(labelsize=8); a.grid(linewidth=0.3); a.set_ylim(bottom=0)
ax[0].legend(fontsize=8, frameon=False); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq3_sf500_with_without.png'), dpi=300); plt.close(fig)
# 8 Offset of the anchors: in-process start of the append against start of the SQL execution in the event log, instrumented runs (Delta Lake and Iceberg, SF 500, 160k)
print('\n=== 8 Instrumented runs: offset = time before the write (in-process anchor) minus time before the write (event log anchor), per commit bin; median of the three runs, ms')
O = []
for r in [r for r in L.runs() if r['run_type'] == 'instrumented' and r['sf'] == 500 and r['mopt'] == 160000]:
    j = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz'), usecols=['batch', 'rc', 'preWrite', 'physWrite', 'postWrite', 'append', 'preAppend', 'd_A_v', 'd_A_n', 'D_app']); e = pd.read_csv(os.path.join(E, 'batches_with_eventlog_anchors', r['run_key'] + '.csv')).rename(columns={'b': 'batch'})[['batch', 'preWrite', 'physWrite', 'postWrite', 'append', 'preAppend']]
    m = j.merge(e, on='batch', suffixes=('_p', '_e')); m = m[(m.batch > 0) & (m.rc > 0.6 * r['mopt'])]; m['offset'] = m.preWrite_p - m.preWrite_e; m['format'] = r['format']; m['rep'] = r['rep']; m['pos'] = m.batch % 10; O.append(m)
O = pd.concat(O, ignore_index=True); print('    phys. write and time after the write: largest deviation of the two determinations (ms):', O.groupby('format').apply(lambda x: pd.Series(dict(phys=(x.physWrite_p - x.physWrite_e).abs().max(), post=(x.postWrite_p - x.postWrite_e).abs().max()))).to_dict('index'))
k = O[~O.pos.isin([9, 0])].assign(k=lambda d: d.batch // 1000 * 1000 + 500).groupby(['format', 'rep', 'k']).offset.median().groupby(level=[0, 2]).median().unstack('k'); print(k.round(0).to_string())
for f in ['delta', 'iceberg']:
    for (rep), g in O[(O.format == f) & ~O.pos.isin([9, 0])].groupby('rep'):
        a, b, r2 = slope(g, 'offset'); a2, b2, _ = slope(g, 'preWrite_p'); a3, b3, _ = slope(g, 'D_app'); a4, b4, _ = slope(g, 'd_A_v'); print('    %-8s r%d: offset %.0f ms + %.1f ms per 1000 commits (R2 %.2f) | time before the write in the process: slope %.1f | job before the write %.1f | without running job %.1f' % (f, rep, a, b, r2, b2, b4, b3))
print('    offset by position (Delta Lake), median:', O[O.format == 'delta'].groupby('pos').offset.median().round(0).to_dict())
print('\n=== 9 Without instrumentation (Delta Lake): time between the start of the callback and the start of the SQL execution of the append (preAppend), per commit bin and by position; ms')
C = D[D.run_type == 'reference']; print(C[~C.pos.isin([9, 0])].assign(k=lambda d: d.batch // 1000 * 1000 + 500).groupby(['rep', 'k']).preAppend.median().groupby(level=1).median().round(0).to_dict())
for rep, g in C[~C.pos.isin([9, 0])].groupby('rep'): a, b, r2 = slope(g, 'preAppend'); print('    r%d: %.0f ms + %.1f ms per 1000 commits (R2 %.2f)' % (rep, a, b, r2))
print('    by position, median:', C.groupby('pos').preAppend.median().round(0).to_dict(), '| jobs before the write stage (jobs_pre) by position:', C.groupby('pos').jobs_pre.median().round(0).to_dict())
x = C.assign(k=lambda d: d.batch // 3000 * 3000); print('    preAppend position 0 minus positions 1-8 per third of the run:', (x[x.pos == 0].groupby('k').preAppend.median() - x[x.pos.between(1, 8)].groupby('k').preAppend.median()).round(0).to_dict())
print('    sum preAppend + time before the write (without instrumentation), slope per run:', [round(slope(g.assign(s=g.preAppend + g.preWrite), 's')[1], 1) for _, g in C[~C.pos.isin([9, 0])].groupby('rep')], '| with instrumentation, time before the write in the process:', [round(slope(g, 'preWrite_p')[1], 1) for _, g in O[(O.format == 'delta') & ~O.pos.isin([9, 0])].groupby('rep')])
