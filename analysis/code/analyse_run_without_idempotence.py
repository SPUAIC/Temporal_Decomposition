#!/usr/bin/env python3
"""Run without the two options of the idempotent write (txnAppId, txnVersion) against the three Delta Lake reference runs with the options:
Delta Lake, SF 500, MOPT 160k, without in-process instrumentation (run of 13 December 2026).
Input: results/run_without_idempotence/ (compute_run_without_idempotence.py) and for the reference runs results/batches_without, job_classes, driverlog/delta
(selected via runs.csv). Both groups with the same rules: anchors from the event log, micro-batches with batch > 0 and more than 0.6 x MOPT records are evaluated.
Definitions as in the scripts of the article: windows and slopes as analyse_rq3_sf500.py (bins of 100 commits, position 9: 1000),
relation (3) as analyse_model3.py (regular = positions 1 to 8; delayed write task = maxw - medw > 250 ms), trigger and throughput as Section 4.3.5.
Reference = median (minimum to maximum) of the three runs; the run without the options is a single run.
Writes results/run_without_idempotence/analyse_run_without_idempotence_output.txt and comparison_*.csv. Changes nothing else."""
import os, glob, numpy as np, pandas as pd, warnings; warnings.filterwarnings('ignore')
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results'); E2 = os.path.join(E, 'run_without_idempotence'); MOPT = 160000
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 80); pd.set_option('display.max_rows', 300)
out = open(os.path.join(E2, 'analyse_run_without_idempotence_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
L = pd.read_csv(os.path.join(E, 'runs.csv')); L = L[(L.format == 'delta') & (L.run_type == 'reference') & (L.sf == 500) & (L.mopt == MOPT)].sort_values('rep'); assert len(L) == 3
new = glob.glob(os.path.join(E2, 'batches_without', '*.csv')); assert len(new) == 1; KN = os.path.basename(new[0])[:-4]
def load(root_exec, run_key, name):
    d = pd.read_csv(os.path.join(root_exec, 'batches_without', run_key + '.csv')).rename(columns={'b': 'batch'}); raw = len(d)
    j = pd.read_csv(os.path.join(root_exec, 'job_classes', run_key + '.csv.gz'), usecols=['batch', 'n_A_v', 'n_A_w', 'n_A_n', 'n_V', 'n_Q', 'd_A_v', 'd_A_n', 'D_app']); d = d.merge(j, on='batch', how='left')
    f = os.path.join(root_exec, 'driverlog', 'delta', run_key + '.csv.gz')
    if os.path.exists(f): d = d.merge(pd.read_csv(f, usecols=['batch', 'v_n', 'v_ms', 'n_n', 'n_ms']), on='batch', how='left')
    else: d['v_n'] = np.nan; d['n_n'] = np.nan
    d = d[(d.batch > 0) & (d.rows > 0.6 * MOPT)].copy(); d['run'] = name; d['pos'] = d.batch % 10; d['delay'] = (d.maxw - d.medw) > 250; d['raw'] = raw; return d
REF = ['with options %d' % r for r in L.rep]; NEW = 'without options'
A = pd.concat([load(E, k, n) for k, n in zip(L.run_key, REF)] + [load(E2, KN, NEW)], ignore_index=True); G = dict(tuple(A.groupby('run'))); N = A[A.pos.between(1, 8)]
def ref(f):
    v = [f(G[r]) for r in REF]; return np.median(v), min(v), max(v)
def line(name, f, fmt='%.0f'):
    m, lo, hi = ref(f); return '  %-52s without options %s | with options %s (%s to %s)' % (name, fmt % f(G[NEW]), fmt % m, fmt % lo, fmt % hi)
V = []
def merk(group_name, quantity, f):
    m, lo, hi = ref(f); V.append(dict(group_name=group_name, quantity=quantity, without_options=f(G[NEW]), with_options_median=m, with_options_min=lo, with_options_max=hi))

p('=== 1 runs'); p('  Run without the options:', KN)
for n, g in G.items(): p('  %-16s micro-batches in the event log %d, evaluated %d | records %d | start %s | end %s (UTC)' % (n, g.raw.iloc[0], len(g), g.rows.sum(), pd.to_datetime(g.x_start.min(), unit='ms').strftime('%d.%m.%Y %H:%M:%S'), pd.to_datetime(g.x_end.max(), unit='ms').strftime('%d.%m.%Y %H:%M:%S')))

p('\n=== 2 Jobs per micro-batch by position (median) and job before the write job')
p(A.groupby(['run', 'pos']).njobs.median().unstack().astype(int).to_string())
p('  Jobs of the append before the write stage (event log, class A_v), number of micro-batches per count, positions 1 to 8:'); p(N.groupby('run').n_A_v.value_counts().unstack(fill_value=0).to_string())
p('  likewise all positions:'); p(A.groupby('run').n_A_v.value_counts().unstack(fill_value=0).to_string())
p('  Driver log, number of micro-batches with "Compute snapshot for version" of the target table before the write (v) and after the commit (n), per position:')
p(A.groupby(['run', 'pos']).agg(v=('v_n', lambda x: int((x > 0).sum())), n=('n_n', lambda x: int((x > 0).sum())), batches=('batch', 'count')).unstack(0).swaplevel(axis=1).sort_index(axis=1).to_string())

p('\n=== 3 Long triggers and executor count (all evaluated micro-batches)')
p(A.groupby('run').apply(lambda g: pd.Series(dict(trig_over_10s=int((g.trig > 10000).sum()), trig_over_20s=int((g.trig > 20000).sum()), trig_over_60s=int((g.trig > 60000).sum()), sum_trig_over_10s_s=round(g[g.trig > 10000].trig.sum() / 1000), trig_max_ms=int(g.trig.max()), tasks_failed_or_repeated=int(g.fail.sum()), batches_with_4_executors=int((g.nexec == 4).sum()), share_delayed_write_task=round(g.delay.mean(), 3)))).to_string())
g = G[NEW]; x = g[g.trig > 10000].batch.values; br = np.split(x, np.where(np.diff(x) > 20)[0] + 1)
p('  Run without the options: micro-batches with a trigger over 10 s in groups (first, last, count, sum of trigger in s):', [(int(b[0]), int(b[-1]), len(b), int(g[g.batch.isin(b)].trig.sum() / 1000)) for b in br])
p('  Run without the options: four instead of five writing executors in micro-batches %d to %d (%d); failed or repeated tasks in micro-batch %s' % (g[g.nexec == 4].batch.min(), g[g.nexec == 4].batch.max(), (g.nexec == 4).sum(), g[g.fail > 0].batch.tolist()))
p('  Share of micro-batches with a delayed write task per 1000 commits:'); p(A.assign(k=(A.batch - 1) // 1000 * 1000 + 500).groupby(['run', 'k']).delay.mean().unstack().round(3).to_string())

p('\n=== 4 Positions 1 to 8: medians per commit window (ms)')
for lo, hi in [(1, 899), (900, 2999), (3000, 5999), (6000, 8999), (1, 1000), (8000, 8999), (1, 8999)]:
    p('  window %d to %d' % (lo, hi))
    for y in ['append', 'preWrite', 'physWrite', 'postWrite', 'jobs_pre', 'D_app', 'preAppend', 'trig']:
        f = lambda d, y=y, lo=lo, hi=hi: d[d.pos.between(1, 8) & d.batch.between(lo, hi)][y].median(); p(line('  ' + y, f)); merk('positions 1-8, median, window %d-%d' % (lo, hi), y, f)

def slope(d, y, w=100):
    c = d.assign(k=d.batch // w * w + w / 2).groupby('k')[y].median(); s, a = np.polyfit(c.index, c.values, 1); return a, s * 1000, np.corrcoef(c.index, c.values)[0, 1] ** 2
p('\n=== 5 Slopes: line through the bin medians; ms per 1000 commits (intercept in ms; R2)')
for sel, w, nm, ys in ((lambda d: d[d.pos.between(1, 8)], 100, 'positions 1 to 8, bins of 100 commits', ['preWrite', 'jobs_pre', 'D_app', 'physWrite', 'postWrite', 'append', 'trig', 'preAppend']), (lambda d: d[d.pos == 9], 1000, 'position 9, bins of 1000 commits', ['postWrite', 'jobs_post', 'append'])):
    p('  ' + nm)
    for y in ys:
        t = {n: slope(sel(g), y, w) for n, g in G.items()}; r = np.array([t[n] for n in REF])
        p('    %-10s without options %7.1f (intercept %6.0f; R2 %.2f) | with options %7.1f (%.1f to %.1f; intercept %.0f; R2 %.2f to %.2f)' % (y, t[NEW][1], t[NEW][0], t[NEW][2], np.median(r[:, 1]), r[:, 1].min(), r[:, 1].max(), np.median(r[:, 0]), r[:, 2].min(), r[:, 2].max()))
        merk('slope ms per 1000 commits, ' + nm, y, lambda d, y=y, sel=sel, w=w: slope(sel(d), y, w)[1])

p('\n=== 6 Relation (3) for regular micro-batches (positions 1 to 8): T_append = intercept + s * commits/1000, bins of 100 commits')
for var, sel in (('all', lambda d: d[d.pos.between(1, 8)]), ('without delayed write task', lambda d: d[d.pos.between(1, 8) & ~d.delay])):
    def fit(d, sel=sel):
        c = sel(d).assign(k=lambda x: x.batch // 100 * 100 + 50).groupby('k').append.median(); return np.polyfit(c.index / 1000, c.values, 1)
    t = {n: fit(g) for n, g in G.items()}; r = np.array([t[n] for n in REF])
    p('  %-30s without options: s = %.2f, intercept %.0f | with options: s = %.2f (%.2f to %.2f), intercept %.0f (%.0f to %.0f)' % (var, t[NEW][0], t[NEW][1], np.median(r[:, 0]), r[:, 0].min(), r[:, 0].max(), np.median(r[:, 1]), r[:, 1].min(), r[:, 1].max()))
    merk('relation (3), ' + var, 's', lambda d, fit=fit: fit(d)[0]); merk('relation (3), ' + var, 'intercept', lambda d, fit=fit: fit(d)[1])
f = lambda d: d[d.pos.between(1, 8) & ~d.delay & d.batch.between(501, 1000)].append.median(); p(line('median append, regular without delay, commits 501-1000', f))
f = lambda d: d[d.pos.between(1, 8) & ~d.delay & d.batch.between(8500, 8999)].append.median(); p(line('median append, regular without delay, commits 8500-8999', f))

p('\n=== 7 Every tenth commit (position 9) and the following one (position 0): medians in the first and last 1000 commits (ms)')
for lo, hi in [(1, 1000), (8000, 8999)]:
    for pos, y in ((9, 'postWrite'), (9, 'jobs_post'), (9, 'append'), (9, 'trig'), (0, 'preAppend'), (0, 'preWrite'), (0, 'append')):
        f = lambda d, pos=pos, y=y, lo=lo, hi=hi: d[(d.pos == pos) & d.batch.between(lo, hi)][y].median(); p(line('Commits %d-%d, Position %d, %s' % (lo, hi, pos, y), f)); merk('position %d, median, window %d-%d' % (pos, lo, hi), y, f)

p('\n=== 8 All positions per window (definitions of Section 4.3.5): trigger, append, throughput = records / sum of the trigger durations (thousand per s)')
K = [('trig_median', lambda h: h.trig.median(), '%.0f'), ('trig_mean', lambda h: h.trig.mean(), '%.0f'), ('append_median', lambda h: h.append.median(), '%.0f'), ('append_mean', lambda h: h.append.mean(), '%.0f'), ('throughput_k_per_s', lambda h: h.rows.sum() / h.trig.sum(), '%.1f'), ('share_time_position9', lambda h: h[h.pos == 9].trig.sum() / h.trig.sum(), '%.3f'), ('share_append_of_trigger', lambda h: h.append.sum() / h.trig.sum(), '%.3f')]
for lo, hi in [(1, 500), (501, 1000), (8500, 8999), (1, 8999)]:
    p('  window %d to %d' % (lo, hi))
    for nm, fk, fmt in K:
        f = lambda d, fk=fk, lo=lo, hi=hi: fk(d[d.batch.between(lo, hi)]); p(line('  ' + nm, f, fmt)); merk('all positions, window %d-%d' % (lo, hi), nm, f)
for nm, a, b in (('window 1-500 -> 8500-8999', (1, 500), (8500, 8999)), ('window 501-1000 -> 8500-8999', (501, 1000), (8500, 8999))):
    f = lambda d, a=a, b=b: (1 - (d[d.batch.between(*b)].rows.sum() / d[d.batch.between(*b)].trig.sum()) / (d[d.batch.between(*a)].rows.sum() / d[d.batch.between(*a)].trig.sum())) * 100
    p(line('decrease of the throughput in %, ' + nm, f, '%.1f')); merk('all positions', 'decrease of throughput %, ' + nm, f)
p('  Throughput per 500 commits (thousand per s); last columns: run without the options without micro-batches with a trigger over 10 s, and their count')
T = A.assign(k=(A.batch - 1) // 500 * 500 + 250); t = T.groupby(['run', 'k']).apply(lambda h: h.rows.sum() / h.trig.sum()).unstack(0)
g = T[T.run == NEW]; t['without opt., trigger up to 10 s'] = g[g.trig <= 10000].groupby('k').apply(lambda h: h.rows.sum() / h.trig.sum()); t['count over 10 s'] = g.groupby('k').apply(lambda h: int((h.trig > 10000).sum())); p(t.round(1).to_string())
t.to_csv(os.path.join(E2, 'comparison_throughput_per_500.csv'))

p('\n=== 9 Duration of the run (hours)')
for nm, f in (('first to last micro-batch', lambda d: (d.x_end.max() - d.x_start.min()) / 3.6e6), ('sum of trigger', lambda d: d.trig.sum() / 3.6e6), ('sum of append', lambda d: d.append.sum() / 3.6e6), ('sum of time before the write', lambda d: d.preWrite.sum() / 3.6e6), ('sum of jobs before the write job', lambda d: d.jobs_pre.sum() / 3.6e6), ('sum of trigger at position 9', lambda d: d[d.pos == 9].trig.sum() / 3.6e6), ('sum of trigger over 10 s', lambda d: d[d.trig > 10000].trig.sum() / 3.6e6)):
    p(line(nm, f, '%.2f')); merk('duration in hours', nm, f)
pd.DataFrame(V).to_csv(os.path.join(E2, 'comparison_key_figures.csv'), index=False); out.close()
