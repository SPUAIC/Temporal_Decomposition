#!/usr/bin/env python3
"""RQ3: Which intervals stay unchanged under in-process instrumentation? Comparison of the runs with and without in-process instrumentation at SF 50 (9 runs per format each).
Both groups with the same anchors from the event log (without: batches_without; with: batches_with_eventlog_anchors). Cell value = median of the three run medians.
0) Comparison of the event log anchors with the in-process anchors in the instrumented runs.
1) Levels trigger/addBatch/append and phases outside addBatch.  2) Intervals of the append, jobs in the append.  3) Slowest write task.
4) Period of ten commits (Delta Lake).  5) Dependence on the state per run.  6) What the instrumentation adds: jobs, reads, job classes outside the append.
Writes results/rq3_*.csv and figures/rq3_*.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import run_list as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.RESULTS; AB = os.path.join(E, 'figures'); D = []; K0 = []
EV = ['trig', 'addBatch', 'preAppend', 'append', 'postAppend', 'preWrite', 'physWrite', 'postWrite', 'latestOffset', 'wal', 'plan', 'commitOff', 'getBatch', 'maxw', 'medw']
JK = ['batch', 'rc', 'd_A_v', 'd_A_w', 'd_A_n', 'd_S_pre', 'd_S_post', 'd_V', 'd_Q', 'd_M', 'n_A_v', 'n_A_n', 'n_jobs', 'D_app', 'D_rest', 'reads', 'tasks']
for r in [r for r in L.runs() if r['sf'] == 50]:
    j = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz')); j = j[(j.batch > 0) & (j.rc > 0.6 * r['mopt'])]
    e = pd.read_csv(os.path.join(E, 'batches_without' if r['run_type'] == 'reference' else 'batches_with_eventlog_anchors', r['run_key'] + '.csv')).rename(columns={'b': 'batch'})
    d = j[JK].merge(e[['batch'] + EV], on='batch', how='inner'); assert len(d) == len(j), (r['run_key'], len(d), len(j))
    if r['run_type'] == 'instrumented':
        m = j[['batch', 'append', 'preWrite', 'physWrite', 'postWrite', 'preAppend', 'postAppend']].merge(e[['batch', 'append', 'preWrite', 'physWrite', 'postWrite', 'preAppend', 'postAppend']], on='batch', suffixes=('_p', '_e'))
        K0.append(dict(format=r['format'], mopt=r['mopt'], rep=r['rep'], **{c: (m[c + '_e'] - m[c + '_p']).median() for c in ['append', 'preWrite', 'physWrite', 'postWrite', 'preAppend', 'postAppend']}, **{c + '_max': (m[c + '_e'] - m[c + '_p']).abs().max() for c in ['physWrite', 'postWrite']}))
    d['outside'] = d.trig - d.addBatch; d['nonappend'] = d.addBatch - d.append; d['ex'] = d.maxw - d.medw; d['long'] = d.ex > 250; d['pos'] = d.batch % 10
    for k in ['format', 'run_type', 'mopt', 'rep']: d[k] = r[k]
    D.append(d)
D = pd.concat(D, ignore_index=True); key = ['format', 'mopt', 'run_type']; K0 = pd.DataFrame(K0)
print('SF 50: runs', D.groupby(['format', 'run_type', 'mopt', 'rep']).ngroups, 'Batches', len(D), D.groupby('run_type').size().to_dict())
print('\n=== 0 Instrumented runs: event log anchors minus in-process anchors, median per batch (ms), median over the three runs'); print(K0.groupby(['format', 'mopt']).median(numeric_only=True).drop(columns='rep').round(1).to_string())
def cell(cols, sel=None):
    x = D if sel is None else D[sel]; R = x.groupby(key + ['rep'])[cols].median(); return R, R.groupby(level=[0, 1, 2]).median()
def comparison(cols, caption, fname, sel=None):
    R, Z = cell(cols, sel); out = []
    for (f, mo), z in Z.groupby(level=[0, 1]):
        for c in cols:
            a = z.loc[(f, mo, 'instrumented'), c]; b = z.loc[(f, mo, 'reference'), c]; ra = R.loc[(f, mo, 'instrumented'), c]; rb = R.loc[(f, mo, 'reference'), c]
            out.append(dict(format=f, mopt=mo, quantity=c, instrumented=a, reference=b, diff=a - b, ratio=a / b if b else np.nan, with_min=ra.min(), with_max=ra.max(), without_min=rb.min(), without_max=rb.max(), overlaps=(ra.min() <= rb.max()) and (rb.min() <= ra.max())))
    out = pd.DataFrame(out); out.to_csv(os.path.join(E, fname), index=False); print('\n=== ' + caption); print(out.round(3).to_string(index=False)); return out
V1 = comparison(['trig', 'addBatch', 'outside', 'preAppend', 'append', 'postAppend', 'nonappend', 'latestOffset', 'wal', 'plan', 'commitOff', 'getBatch'], '1 Levels (ms): with / without instrumentation; overlaps = ranges of the three run medians overlap', 'rq3_levels.csv')
V2 = comparison(['append', 'preWrite', 'physWrite', 'postWrite', 'd_A_v', 'd_A_w', 'd_A_n', 'D_app', 'n_A_v', 'n_A_n', 'medw', 'maxw'], '2 Intervals of the append (ms), Delta Lake without periodic batches (pos 9) and without pos 0', 'rq3_append.csv', sel=~((D.format == 'delta') & D.pos.isin([9, 0])))
V2a = comparison(['append', 'preWrite', 'physWrite', 'postWrite'], '2a Intervals of the append (ms), all batches', 'rq3_append_all.csv')
print('\n=== 3 Slowest write task: share of batches (slowest > median task + 250 ms) per run; phys. write without such batches')
a = D.groupby(key + ['rep']).long.mean().unstack('rep'); print(a.round(2).to_string())
V3 = comparison(['physWrite', 'medw'], '3a phys. write and median task only in batches without slow task', 'rq3_physwrite_without_slow_task.csv', sel=~D.long)
print('\n=== 4 Delta Lake period of ten commits: median by position (pos 1-8, 9, 0), ms')
x = D[D.format == 'delta'].assign(p=lambda d: np.where(d.pos == 9, 'p9', np.where(d.pos == 0, 'p0', 'p1_8')))
Zy = x.groupby(['mopt', 'run_type', 'rep', 'p'])[['preWrite', 'postWrite', 'physWrite', 'append', 'd_A_v', 'd_A_n', 'n_A_v', 'n_A_n']].median().groupby(level=[0, 1, 3]).median(); Zy.to_csv(os.path.join(E, 'rq3_period.csv')); print(Zy.round(0).unstack('p').to_string())
print('    share of pos 9 with 3 jobs after the write:', x[x.pos == 9].groupby('run_type').apply(lambda d: (d.n_A_n >= 3).mean()).round(3).to_dict(), '| other positions:', x[x.pos != 9].groupby('run_type').apply(lambda d: (d.n_A_n >= 3).mean()).round(3).to_dict())
print('\n=== 5 Dependence on the state per run (160k, 899 commits): slope ms per 1000 commits on bin medians (100 commits), median and range of the three runs')
S = []
for (f, m, rep), g in D[(D.mopt == 160000) & ~((D.format == 'delta') & D.pos.isin([9, 0]))].groupby(['format', 'run_type', 'rep']):
    b = g.assign(k=g.batch // 100 * 100 + 50).groupby('k')[['preWrite', 'physWrite', 'postWrite', 'd_A_v']].median().iloc[:-1] if False else g.assign(k=g.batch // 100 * 100 + 50).groupby('k')[['preWrite', 'physWrite', 'postWrite', 'd_A_v']].median()
    for c in b.columns: S.append(dict(format=f, run_type=m, rep=rep, quantity=c, b=np.polyfit(b.index, b[c].values, 1)[0] * 1000, first_bin=b[c].iloc[0], last_bin=b[c].iloc[-1]))
S = pd.DataFrame(S); S.to_csv(os.path.join(E, 'rq3_slope_runs.csv'), index=False); print(S.groupby(['format', 'quantity', 'run_type']).agg(b=('b', 'median'), b_min=('b', 'min'), b_max=('b', 'max'), first_bin=('first_bin', 'median'), last_bin=('last_bin', 'median')).round(1).to_string())
V6 = comparison(['n_jobs', 'reads', 'tasks', 'd_S_pre', 'd_S_post', 'd_V', 'd_Q', 'd_M', 'D_rest', 'nonappend'], '6 Outside the append: jobs per batch, reads of the source (multiple of the batch size), job classes (ms)', 'rq3_outside.csv')
# figure: composition of the trigger with/without
R, Z = cell(['trig', 'append', 'nonappend', 'outside']); fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); lab = {160000: '160k', 640000: '640k', 2560000: '2.56M'}
for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
    for jx, mo in enumerate([160000, 640000, 2560000]):
        for kx, m in enumerate(['instrumented', 'reference']):
            z = Z.loc[(f, mo, m)]; x0 = jx + (kx - 0.5) * 0.38; ax[i].bar(x0, z.append, width=0.34, color='#525252', edgecolor='black', linewidth=0.5, label='append' if jx == 0 and kx == 0 else None)
            ax[i].bar(x0, z.nonappend + z.outside, bottom=z.append, width=0.34, color='#ffffff', edgecolor='black', linewidth=0.5, hatch='///', label='rest of the trigger' if jx == 0 and kx == 0 else None); ax[i].text(x0, z.trig + 250, 'with' if m == 'instrumented' else 'without', ha='center', fontsize=6.5, rotation=90, va='bottom')
    ax[i].set_xticks(range(3)); ax[i].set_xticklabels([lab[m] for m in lab]); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('records per micro-batch (MOPT)', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(axis='y', linewidth=0.3); ax[i].set_ylim(0, 25500)
ax[0].set_ylabel('time (ms)', fontsize=9); ax[0].legend(fontsize=8, frameon=False, loc='upper left'); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq3_trigger_with_without.png'), dpi=300); plt.close(fig)
