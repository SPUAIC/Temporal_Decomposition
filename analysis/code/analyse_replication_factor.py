#!/usr/bin/env python3
# Statements of the article on the replication factor of the runs.
# Sources: results/replication_runs.csv (from extract_replication_factor.py), results/delay_commit_runs_ev.csv.
# share = micro-batches of a run with a delayed write task (rule of 3.5); commit = share of micro-batches with 300 to 500 ms excess in T_postWrite.
# Changes nothing. Output: results/analyse_replication_factor_output.txt
import os, pandas as pd, numpy as np, run_list as L
E = L.RESULTS; out = open(os.path.join(E, 'analyse_replication_factor_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
R = pd.read_csv(os.path.join(E, 'replication_runs.csv')); assert len(R) == 96
F = R[R.repl.notna()].copy(); F['repl'] = F.repl.astype(int)
# 3.1 and Table A1
z2 = F[F.repl == 2]; z3 = F[F.repl == 3]; ref = R[R.run_type == 'reference']
p('3.1: replication 2: %d runs (instrumented %d; Delta Lake %d, Iceberg %d) | replication 3: %d runs | reference runs with 3: %d of %d | not determined: %s' % (
  len(z2), (z2.run_type == 'instrumented').sum(), (z2.format == 'delta').sum(), (z2.format == 'iceberg').sum(), len(z3), (ref.repl == 3).sum(), len(ref), R[R.repl.isna()][['format', 'run_type', 'sf', 'mopt', 'rep']].values.tolist()))
assert (len(z2), (z2.run_type == 'instrumented').sum(), (z2.format == 'delta').sum(), (z2.format == 'iceberg').sum(), len(z3), (ref.repl == 3).sum(), len(ref)) == (43, 43, 34, 9, 50, 21, 24)
# 4.3.3: share of micro-batches with a delayed write task
for mo in (160000, 640000):
    a = F[(F.mopt == mo) & (F.repl == 2)].delay_mb_pct; b = F[(F.mopt == mo) & (F.repl == 3)].delay_mb_pct
    p('4.3.3 MOPT %d: replication 2 %.1f to %.1f %% (%d runs) -> %.0f to %.0f | replication 3 %.1f to %.1f %% (%d runs) -> %.0f to %.0f' % (mo, a.min(), a.max(), len(a), a.min(), a.max(), b.min(), b.max(), len(b), b.min(), b.max()))
a = F[(F.mopt == 160000) & (F.repl == 2)].delay_mb_pct; b = F[(F.mopt == 160000) & (F.repl == 3)].delay_mb_pct
assert (round(a.min()), round(a.max()), len(a), round(b.min()), round(b.max()), len(b)) == (37, 64, 14, 2, 14, 19)
a = F[(F.mopt == 640000) & (F.repl == 2)].delay_mb_pct; b = F[(F.mopt == 640000) & (F.repl == 3)].delay_mb_pct
assert (round(a.min()), round(a.max()), len(a), round(b.min()), round(b.max()), len(b)) == (77, 89, 15, 11, 30, 15)
# within one replication factor: format and in-process instrumentation (statement "more than with the format, the scale factor or the instrumentation")
p('4.3.3 within one factor at 160k (format, instrumentation: min to max):', {k: (round(g.delay_mb_pct.min(), 1), round(g.delay_mb_pct.max(), 1), len(g)) for k, g in F[F.mopt == 160000].groupby(['repl', 'format', 'run_type'])})
# 4.3.3: delay in the Iceberg commit
V = pd.read_csv(os.path.join(E, 'delay_commit_runs_ev.csv')); I = V[(V.format == 'iceberg') & (V.run_type == 'instrumented')]
p('4.3.3 commit: share over the 36 instrumented Iceberg runs %.2f %% (article: 6.2 %%)' % (100 * (I.share_q_pct * I.batches).sum() / 100 / I.batches.sum())); assert round(100 * (I.share_q_pct * I.batches).sum() / 100 / I.batches.sum(), 1) == 6.2
c2 = F[(F.format == 'iceberg') & (F.mopt == 160000) & (F.repl == 2)].commit_04s_pct; c3 = F[(F.format == 'iceberg') & (F.mopt == 160000) & (F.repl == 3)].commit_04s_pct
p('4.3.3 commit 160k: replication 2 %.2f to %.2f %% (%d runs) | replication 3 at most %.2f %% (%d runs)' % (c2.min(), c2.max(), len(c2), c3.max(), len(c3)))
assert (round(c2.min()), round(c2.max()), len(c2), round(c3.max(), 1), len(c3)) == (14, 21, 4, 1.9, 14)
# 4.4.1: cells at SF 50 and Delta Lake SF 500 / 160k
def cell(f, ms, sf, mo): g = R[(R.format == f) & (R.run_type == ms) & (R.sf == sf) & (R.mopt == mo)].sort_values('rep'); return [None if x != x else int(x) for x in g.repl], [round(x, 1) for x in g.delay_mb_pct]
for k in (('delta', 50, 640000), ('delta', 50, 160000), ('iceberg', 50, 160000), ('iceberg', 50, 640000), ('iceberg', 50, 2560000), ('delta', 500, 160000)):
    p('4.4.1 %s SF %d MOPT %d: with %s | without %s' % (k + (cell(k[0], 'instrumented', *k[1:]), cell(k[0], 'reference', *k[1:]))))
assert cell('delta', 'instrumented', 50, 640000)[0] == [2, 2, 2] and cell('delta', 'reference', 50, 640000)[0] == [3, 3, 3]
assert cell('delta', 'instrumented', 50, 160000)[0] == [2, 3, 3] and cell('delta', 'reference', 50, 160000)[0] == [3, 3, 3] and round(cell('delta', 'instrumented', 50, 160000)[1][0]) == 37
assert all(cell('iceberg', m, 50, mo)[0] == [3, 3, 3] for m in ('instrumented', 'reference') for mo in (160000, 640000, 2560000))
assert cell('delta', 'instrumented', 500, 160000)[0] == [2, 2, 2]
p('all checks passed'); out.close()
