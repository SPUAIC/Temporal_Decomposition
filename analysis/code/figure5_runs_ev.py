#!/usr/bin/env python3
"""Figure 5 with the rule of 3.8.
Time after the physical write (TpostWrite) by position in the period of ten commits (commit number mod 10), both formats, the 72 runs with in-process
instrumentation, anchors from the event log (data_ev.load), micro-batches as in analyse_rq2_ev.py (batch > 0, rc > 0.6 * MOPT).
Summary: median per run and position, then median of the three runs per cell (rule of 3.8), then median over the four SF per MOPT.
The drawing comes from analyse_rq2_ev.py (function draw).
Writes results/rq2_period_position_runs_ev.csv and results/figures/rq2_period_postwrite_runs_ev.png."""
import os, pandas as pd, numpy as np
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
plt.rcParams['font.family'] = 'sans-serif'   # DejaVu Sans as in the other figures, also where a changed matplotlibrc sets another font
import run_list as L
import data_ev as EV
E = L.RESULTS


def compute():
    D = []
    for r in [r for r in L.runs() if r['run_type'] == 'instrumented']:
        d = EV.load(r, usecols=['format', 'sf', 'mopt', 'rep', 'batch', 'rc', 'postWrite']); D.append(d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])])
    D = pd.concat(D, ignore_index=True); D['pos'] = D.batch % 10
    Z = D.groupby(['format', 'mopt', 'sf', 'rep', 'pos']).postWrite.median().groupby(level=['format', 'mopt', 'sf', 'pos']).median()   # run median, then median of the three runs
    Q = Z.groupby(level=['format', 'mopt', 'pos']).median()                                                                               # median over the four SF
    P = D.groupby(['format', 'mopt', 'sf', 'pos']).postWrite.median().groupby(level=['format', 'mopt', 'pos']).median()                  # calculation over all micro-batches per cell (pooled), for comparison
    return D, Q, P


def draw(Q):
    fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); lab = {160000: '160k', 640000: '640k', 2560000: '2.56M'}; col = {160000: '#ffffff', 640000: '#bdbdbd', 2560000: '#525252'}
    for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
        q = Q.loc[f].unstack('pos')
        for j, mo in enumerate([160000, 640000, 2560000]): ax[i].bar(np.arange(10) + (j - 1) * 0.27, q.loc[mo].values, width=0.27, color=col[mo], edgecolor='black', linewidth=0.5, label=lab[mo])
        ax[i].set_xticks(range(10)); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('commit number modulo 10', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(axis='y', linewidth=0.3)
    ax[0].set_ylabel('time after the physical write (ms)', fontsize=9); ax[0].legend(fontsize=8, frameon=False, title='MOPT', title_fontsize=8); fig.tight_layout()
    return fig


if __name__ == '__main__':
    D, Q, P = compute()
    print('Micro-Batches', len(D), '| runs', D.groupby(['format', 'sf', 'mopt', 'rep']).ngroups)
    pd.DataFrame({'postWrite_runs': Q, 'postWrite_pooled': P}).reset_index().to_csv(os.path.join(E, 'rq2_period_position_runs_ev.csv'), index=False)
    print('largest deviation of run medians from pooled (ms):', (Q - P).abs().groupby(level='format').max().round(1).to_dict())
    print(Q.unstack('pos').round(0).to_string())
    fig = draw(Q); fig.savefig(os.path.join(E, 'figures', 'rq2_period_postwrite_runs_ev.png'), dpi=300); plt.close(fig)
