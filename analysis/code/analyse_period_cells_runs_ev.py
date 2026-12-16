#!/usr/bin/env python3
"""Table 7: values in the period of ten commits (4.3.2) and table of the state queries with the
rule of 3.8 (run median, then median of the three runs per cell). Data as analyse_rq2_ev.py (data_ev.load): job_classes + batches_with_eventlog_anchors of the 36 instrumented Delta Lake runs; control:
the pooled values agree with rq2_period_cells_ev.csv. Rounding half up.
Writes rq2_period_cells_runs_ev.csv (cell values per position group) and the output."""
import os, glob, pandas as pd, numpy as np
from decimal import Decimal, ROUND_HALF_UP
RES = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results') + os.sep
def z(v, nd=0):
    q = Decimal(repr(float(v))).quantize(Decimal(1).scaleb(-nd), rounding=ROUND_HALF_UP); return format(q, ',')
OUT = []
def p(*a): s = ' '.join(str(x) for x in a); print(s); OUT.append(s)
D = []
for f in sorted(glob.glob(RES + 'job_classes/*delta320_r0*.csv.gz')):
    k = os.path.basename(f)[:-len('.csv.gz')]
    if 'nometrics' in k: continue
    sf = int(k.split('_sf')[1].split('_')[0]); mo = int(k.split('_mopt')[1].split('_')[0]); rep = int(k.split('_r0')[1][0])
    j = pd.read_csv(f, usecols=['batch', 'rc', 'n_A_n']); e = pd.read_csv(RES + 'batches_with_eventlog_anchors/' + k + '.csv', usecols=['b', 'append', 'preWrite', 'physWrite', 'postWrite'])
    d = j.merge(e, left_on='batch', right_on='b', how='left').drop(columns='b'); d = d[(d.batch > 0) & (d.rc > 0.6 * mo)].copy(); d['sf'] = sf; d['mopt'] = mo; d['rep'] = rep; D.append(d)
D = pd.concat(D, ignore_index=True); D['pos'] = D.batch % 10; D['g'] = np.where(D.pos == 9, 'p9', np.where(D.pos == 0, 'p0', 'p1_8'))
Y = ['preWrite', 'physWrite', 'postWrite', 'append']
old = pd.read_csv(RES + 'rq2_period_cells_ev.csv'); old = old[old.format == 'delta'].set_index(['mopt', 'sf']); P = D.groupby(['mopt', 'sf', 'g'])[Y].median().unstack('g')
p('runs', D.groupby(['sf', 'mopt', 'rep']).ngroups, '| Micro-Batches', len(D), '| control pooled against rq2_period_cells_ev.csv, largest deviation:', max(abs(P[(y, g)] - old[y + '_' + {'p1_8': 'other', 'p9': 'p9', 'p0': 'p0'}[g]]).max() for y in Y for g in ['p1_8', 'p9', 'p0']))
Z = D.groupby(['mopt', 'sf', 'rep', 'g'])[Y].median().groupby(level=['mopt', 'sf', 'g']).median().unstack('g')
Z.columns = ['%s_%s' % c for c in Z.columns]; Z.reset_index().to_csv(RES + 'rq2_period_cells_runs_ev.csv', index=False)
p('\n=== Table 7: median over the SF of the cell values (range over the SF); columns positions 1 to 8 | position 9 | (position 0, text only)')
for mo, lab in [(160000, '160k'), (640000, '640k'), (2560000, '2.56M')]:
    for y, n in [('preWrite', 'TpreWrite'), ('postWrite', 'TpostWrite'), ('append', 'Tappend')]:
        cells = []
        for g in ['p1_8', 'p9', 'p0']:
            v = Z.loc[mo, y + '_' + g]; cells.append('%s (%s–%s)' % (z(v.median()), z(v.min()), z(v.max())))
        p('  %-6s %-11s %s | %s | (%s)' % (lab, n, *cells))
p('\n=== 4.3.2, sentences on position 9 (cell values)')
p('  TpostWrite position 9: %s to %s s | positions 1-8: %s to %s s' % (z(Z.postWrite_p9.min() / 1000, 1), z(Z.postWrite_p9.max() / 1000, 1), z(Z.postWrite_p1_8.min() / 1000, 2), z(Z.postWrite_p1_8.max() / 1000, 2)))
q = (Z.append_p9 / Z.append_p1_8).groupby(level='mopt').agg(['min', 'max'])
for mo in q.index: p('  Tappend position 9 / positions 1-8 at %d: %s to %s (unrounded %.3f to %.3f)' % (mo, z(q.loc[mo, 'min'], 2), z(q.loc[mo, 'max'], 2), q.loc[mo, 'min'], q.loc[mo, 'max']))
p('\n=== Position 0 minus positions 1-8 (cell values, ms)')
d0 = pd.DataFrame({y: Z[y + '_p0'] - Z[y + '_p1_8'] for y in ['preWrite', 'postWrite', 'append']}); p(d0.to_string())
p('  TpreWrite %s to %s | TpostWrite %s to %s | Tappend %s to %s' % (z(d0.preWrite.min()), z(d0.preWrite.max()), z(d0.postWrite.min()), z(d0.postWrite.max()), z(d0.append.min()), z(d0.append.max())))
p('\n=== Table of the state queries (median of the run medians from state_queries_window_runs.csv), rounded half up')
t = pd.read_csv(RES + 'state_queries_window_runs.csv')
for w in ['1-50', '150-220', '800-899', '1700-1799', '3400-3599', '8500-8999']:
    row = []
    for f in ['iceberg', 'delta']:
        y = t[(t.window == w) & (t.format == f)]
        if w == '1-50' and f == 'delta':
            a = y[~((y.sf == 100) & (y.mopt == 2560000))]; row.append('%s–%s (one cell %s)' % (z(a['median'].min()), z(a['median'].max()), z(y[(y.sf == 100) & (y.mopt == 2560000)]['median'].iloc[0])))
        else:
            lo, hi = z(y['median'].min()), z(y['median'].max()); row.append(lo if lo == hi else '%s–%s' % (lo, hi))
    p('  %-10s cells %2d | Iceberg %-14s | Delta Lake %s' % (w, len(y), *row))
sp = {}
for w in ['150-220', '800-899', '1700-1799', '3400-3599']:
    for f in ['iceberg', 'delta']:
        y = t[(t.window == w) & (t.format == f)]; sp[(w, f)] = 100 * (y['median'].max() / y['median'].min() - 1)
p('  largest range from 150 commits: %.1f %% | first window: Iceberg %.1f %%, Delta Lake without the exception %.1f %%' % (max(sp.values()), 100 * (t[(t.window == '1-50') & (t.format == 'iceberg')]['median'].max() / t[(t.window == '1-50') & (t.format == 'iceberg')]['median'].min() - 1), 100 * (284 / 264 - 1)))
