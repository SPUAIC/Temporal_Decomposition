#!/usr/bin/env python3
"""Anteil der Micro-Batches mit verzoegerter Schreib-Task (langsamste Task der Write-Stage
mehr als 250 ms ueber der Median-Task, Definition aus 3.6/4.3.3) je Lauf bei SF 50, mit interner Messung (jobklassen: w_max, w_med) und ohne
(batches_ohne: maxw, medw); Micro-Batches wie ueblich (Nummer > 0, mehr als 60 % der MOPT). Datum aus der Kennung des Laufs.
Schreibt c1_verzoegerte_tasks_sf50.csv."""
import os, re, glob, pandas as pd
ERG = os.environ.get('ERG', os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results')) + os.sep
L = pd.read_csv(ERG + 'laeufe.csv'); L = L[(L.messung == 'mit') & (L.sf == 50)]
R = []
for r in L.itertuples():
    d = pd.read_csv(ERG + 'jobklassen/' + r.kennung + '.csv.gz', usecols=['batch', 'rc', 'w_max', 'w_med'])
    d = d[(d.batch > 0) & (d.rc > 0.6 * r.mopt)]
    m = re.search(r'(2026\d{4})', r.kennung)
    R.append(dict(format=r.format, mopt=r.mopt, messung='mit', rep=r.rep, datum=m.group(1), n=len(d), anteil=100 * ((d.w_max - d.w_med) > 250).mean()))
for f in sorted(glob.glob(ERG + 'batches_ohne/*nometrics*sf50_*.csv')):
    k = os.path.basename(f); fmt = 'delta' if 'delta' in k else 'iceberg'; mo = int(re.search(r'mopt(\d+)', k).group(1)); rep = int(re.search(r'_r0(\d)_', k).group(1))
    d = pd.read_csv(f, usecols=['b', 'rows', 'maxw', 'medw']); d = d[(d.b > 0) & (d.rows > 0.6 * mo)]
    R.append(dict(format=fmt, mopt=mo, messung='ohne', rep=rep, datum=re.search(r'_(2026\d{4})_', k).group(1), n=len(d), anteil=100 * ((d.maxw - d.medw) > 250).mean()))
R = pd.DataFrame(R).sort_values(['format', 'mopt', 'messung', 'rep'])
print(R.round(1).to_string(index=False)); R.to_csv(ERG + 'c1_verzoegerte_tasks_sf50.csv', index=False)
