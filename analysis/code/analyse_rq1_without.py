# RQ1 for the runs without instrumentation: dependence on the number of records in commits 1 to 55,
# as Table 5 (there: 72 instrumented runs, in-process timestamps), here: 18 reference runs at SF 50, anchors from the event log.
# Purpose: check whether the fixed part of the append (answer to RQ1: about 0.4 s and 1.4 s) also holds without instrumentation.
import os, re, glob, sys
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(H, '..', 'results')
I = ['append', 'preWrite', 'physWrite', 'postWrite']
R = []
for f in sorted(glob.glob(os.path.join(E, 'batches_without', '*.csv'))):
    m = re.search(r'_(delta|iceberg)\d+_nometrics_r(\d+)_store_sales_sf(\d+)_mopt(\d+)_', os.path.basename(f)); assert m, f
    fmt, rep, sf, mopt = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4))
    d = pd.read_csv(f)
    d = d[(d.b >= 1) & (d.rows >= 0.6 * mopt)]                 # without the first micro-batch, without the remainder at the end of the run
    e = d[d.b <= 55]
    delay = (e.maxw - e.medw) > 250                              # delayed write task (definition from 3.5)
    R.append(dict(format=fmt, sf=sf, mopt=mopt, rep=rep, n=len(e), rc=e.rows.median(), share_delay=delay.mean(),
                  **e[I].median().to_dict(), **{k + '_without_delay': v for k, v in e[~delay][I].median().to_dict().items()}))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'rq1_without_runs_commits_1_55.csv'), index=False)
out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
p('Runs without instrumentation, commits 1 to 55, anchors from the event log; median per run'); p(R.round(1).to_string(index=False)); p()
S = R[R.sf == 50]
for suf, name in (('', 'all micro-batches'), ('_without_delay', 'without micro-batches with a delayed write task')):
    p('==', name, '(SF 50, three cells per format; cell value = median of the three runs)')
    for fmt in ('iceberg', 'delta'):
        Z = S[S.format == fmt].groupby('mopt')[[i + suf for i in I]].median()
        p(fmt, 'cell values:'); p(Z.round(0).to_string())
        for i in I:
            y = Z[i + suf].values; x = Z.index.values.astype(float)
            b, a = np.polyfit(x, y, 1)
            reps = []
            for r in (1, 2, 3):
                q = S[(S.format == fmt) & (S.rep == r)].sort_values('mopt'); bb, aa = np.polyfit(q.mopt.values.astype(float), q[i + suf].values, 1); reps.append((aa, bb * 1000))
            p('   %-10s a = %6.0f ms (per repetition %s), b = %.3f us/rec (%s)' % (i, a, ', '.join('%.0f' % t[0] for t in reps), b * 1000, ', '.join('%.2f' % t[1] for t in reps)))
    p()
p('For comparison Table 5 (with instrumentation, in-process timestamps, twelve cells): Iceberg Tappend a = 431 ms, b = 1.27; Delta a = 1,411 ms, b = 1.63;')
p('Tphys: 209 + 1.27 (Iceberg), 350 + 1.53 (Delta). Tcall (start of the append in the event log later): 27 to 34 ms (Iceberg), 35 to 45 ms (Delta).')
open(os.path.join(E, 'analyse_rq1_without_output.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
