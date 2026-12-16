#!/usr/bin/env python3
"""Share of micro-batches with a delayed write task (slowest task of the write stage
more than 250 ms above the median task, definition from 3.6/4.3.3) per run at SF 50, with in-process instrumentation (job_classes: w_max, w_med) and without
(batches_without: maxw, medw); micro-batches as usual (number > 0, more than 60 % of MOPT). Date from the identifier of the run.
Writes delayed_tasks_sf50.csv."""
import os, re, glob, pandas as pd
RES = os.environ.get('RES', os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results')) + os.sep
L = pd.read_csv(RES + 'runs.csv'); L = L[(L.run_type == 'instrumented') & (L.sf == 50)]
R = []
for r in L.itertuples():
    d = pd.read_csv(RES + 'job_classes/' + r.run_key + '.csv.gz', usecols=['batch', 'rc', 'w_max', 'w_med'])
    d = d[(d.batch > 0) & (d.rc > 0.6 * r.mopt)]
    m = re.search(r'(2026\d{4})', r.run_key)
    R.append(dict(format=r.format, mopt=r.mopt, run_type='instrumented', rep=r.rep, date=m.group(1), n=len(d), share=100 * ((d.w_max - d.w_med) > 250).mean()))
for f in sorted(glob.glob(RES + 'batches_without/*nometrics*sf50_*.csv')):
    k = os.path.basename(f); fmt = 'delta' if 'delta' in k else 'iceberg'; mo = int(re.search(r'mopt(\d+)', k).group(1)); rep = int(re.search(r'_r0(\d)_', k).group(1))
    d = pd.read_csv(f, usecols=['b', 'rows', 'maxw', 'medw']); d = d[(d.b > 0) & (d.rows > 0.6 * mo)]
    R.append(dict(format=fmt, mopt=mo, run_type='reference', rep=rep, date=re.search(r'_(2026\d{4})_', k).group(1), n=len(d), share=100 * ((d.maxw - d.medw) > 250).mean()))
R = pd.DataFrame(R).sort_values(['format', 'mopt', 'run_type', 'rep'])
print(R.round(1).to_string(index=False)); R.to_csv(RES + 'delayed_tasks_sf50.csv', index=False)
