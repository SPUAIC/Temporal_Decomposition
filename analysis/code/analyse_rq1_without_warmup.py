# Runs without instrumentation: are the first 55 commits of a run longer than the following ones?
# Regular micro-batches: without delayed write task (maxw - medw > 250 ms); Delta Lake in addition only appends with three jobs.
# In addition: micro-batches with append > 2 x run median per run (long intervals).
import os, re, glob
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(H, '..', 'results')
out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
R = []
for f in sorted(glob.glob(os.path.join(E, 'batches_without', '*.csv'))):
    m = re.search(r'_(delta|iceberg)\d+_nometrics_r(\d+)_store_sales_sf(\d+)_mopt(\d+)_.*__(app-[\d-]+)\.csv', os.path.basename(f)); assert m, f
    fmt, rep, sf, mopt, app = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4)), m.group(5)
    d = pd.read_csv(f); d = d[(d.b >= 1) & (d.rows >= 0.6 * mopt)]
    med = d.append.median(); long = d[d.append > 2 * med]
    reg = d[(d.maxw - d.medw) <= 250]
    if fmt == 'delta': reg = reg[reg.njobs == 3]
    w = lambda a, b, D=reg: D[(D.b >= a) & (D.b <= b)].append.median() if len(D[(D.b >= a) & (D.b <= b)]) >= 10 else np.nan
    R.append(dict(format=fmt, sf=sf, mopt=mopt, rep=rep, app=app, n=len(d), median=med, n_long=len(long), share_long=len(long) / len(d),
                  long_1_55=int((long.b <= 55).sum()), long_56_440=int(((long.b > 55) & (long.b <= 440)).sum()),
                  avg=d.append.mean(), reg_1_55=w(1, 55), reg_56_110=w(56, 110), reg_111_220=w(111, 220), all_1_55=w(1, 55, d), all_56_110=w(56, 110, d)))
R = pd.DataFrame(R); R['warmup_%'] = (R.reg_1_55 / R.reg_111_220.where(R.reg_111_220.notna(), R.reg_56_110) - 1) * 100
R['mean/median'] = R.avg / R['median']
R.to_csv(os.path.join(E, 'rq1_without_warmup_runs.csv'), index=False)
pd.set_option('display.width', 260)
p('Runs without instrumentation: append (ms, anchors from the event log) per run; "long" = append > 2 x run median')
p(R.drop(columns=['app']).round({'median': 0, 'share_long': 3, 'avg': 0, 'reg_1_55': 0, 'reg_56_110': 0, 'reg_111_220': 0, 'all_1_55': 0, 'all_56_110': 0, 'warmup_%': 1, 'mean/median': 2}).to_string(index=False))
p(); p('Apps:'); p(R[['format', 'sf', 'mopt', 'rep', 'app']].to_string(index=False))
open(os.path.join(E, 'analyse_rq1_without_warmup_output.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
