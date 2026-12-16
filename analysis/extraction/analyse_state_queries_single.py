#!/usr/bin/env python3
"""State queries of the in-process instrumentation, single by query (read path, RQ2).
Source: results/jobs/<run_key>_jobs.csv.gz (jobs per batch from the event log), instrumented runs.
Assignment via the order of the SQL executions after the append as the collector triggers them:
 Iceberg: S | snapshots (last snapshot) | entries (files of the snapshot) | SHOW TBLPROPERTIES | S | S | snapshots (row) | manifests | snapshots (row) | snapshots (row) | S | metrics row
 Delta:   DESCRIBE HISTORY = jobs with one stage of 80 tasks before writing the metrics row; one of them per call.
Batches whose job sequence does not match the pattern are counted and skipped.
Writes results/state_queries_single_batches.csv.gz, ..._runs.csv, ..._cells.csv."""
import os, sys, pandas as pd, numpy as np
import run_list as L
E = L.RESULTS; pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40); R = []; src = []
MUST = [1, 1, 2, 2, 1, 1, 1, 2, 1, 1, 1]; NAME = ['S', 'snap_last', 'entries', 'tblprops', 'S', 'S', 'snap_row1', 'manifests', 'snap_row2', 'snap_row3', 'S']
for r in [r for r in L.runs() if r['run_type'] == 'instrumented' and (len(sys.argv) < 2 or r['sf'] == int(sys.argv[1]))]:
    j = pd.read_csv(os.path.join(E, 'jobs', r['run_key'] + '_jobs.csv.gz')); j = j[j.batch.notna()].copy(); j['dur'] = j.end - j.submit; j['stages'] = j.stages.astype(str); j['desc'] = j.desc.astype(str); ok = 0; no = 0
    for b, g in j.groupby('batch'):
        g = g.sort_values('submit'); o = dict(format=r['format'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], batch=int(b))
        if r['format'] == 'iceberg':
            w = np.flatnonzero(g.desc.str.contains('Iceberg Write').values)
            if len(w) != 1: no += 1; continue
            q = g.iloc[w[0] + 1:]; q = q[~q.stages.str.contains('saveAsTable')]; cnt = q.groupby('sqlexec', sort=False).size().tolist()
            if cnt != MUST: no += 1; continue
            d = q.groupby('sqlexec', sort=False).dur.sum().values; nt = q.groupby('sqlexec', sort=False).stages.first().values
            for n, v in zip(NAME, d):
                if n != 'S': o[n] = v
            o['entries_tasks'] = int(nt[2].split('|')[0].split(':')[1]); o['snap_sum'] = o['snap_last'] + o['snap_row1'] + o['snap_row2'] + o['snap_row3']
        else:
            m = np.flatnonzero(g.stages.str.contains('saveAsTable').values & ~g.desc.str.contains('Write').values)
            w = np.flatnonzero(g.desc.str.contains('Delta Write').values)
            if len(w) == 0: no += 1; continue
            q = g.iloc[w[-1] + 1:]; s = np.flatnonzero(q.stages.str.contains('saveAsTable').values); q = q.iloc[:s[0]] if len(s) else q
            h = q[q.stages.str.match(r'^\d+:80:\$anonfun\$recordDeltaOper[^|]*$')]
            if len(h) != 2: no += 1; continue
            o['history1'] = h.dur.iloc[0]; o['history2'] = h.dur.iloc[1]; o['history_sum'] = h.dur.sum(); o['pos'] = int(b) % 10
        R.append(o); ok += 1
    src.append((r['format'], r['sf'], r['mopt'], r['rep'], ok, no))
D = pd.DataFrame(R); D = D[D.batch > 0]; D.to_csv(os.path.join(E, 'state_queries_single_batches.csv.gz'), index=False)
A = pd.DataFrame(src, columns=['format', 'sf', 'mopt', 'rep', 'assigned', 'skipped']); print('Assignment: assigned', A.assigned.sum(), 'skipped', A.skipped.sum()); print(A.groupby('format')[['assigned', 'skipped']].sum())
def st(d, y, w=250):
    c = d.groupby(d.batch // w)[y].median().dropna()
    if len(c) < 3: return np.nan
    return np.polyfit(c.index * w + w / 2, c.values, 1)[0] * 1000
O = []
for (f, sf, mo, rep), g in D.groupby(['format', 'sf', 'mopt', 'rep']):
    cols = ['snap_last', 'snap_row1', 'snap_row2', 'snap_row3', 'snap_sum', 'entries', 'manifests', 'tblprops'] if f == 'iceberg' else ['history1', 'history2', 'history_sum']
    for c in cols:
        O.append(dict(format=f, sf=sf, mopt=mo, rep=rep, query_kind=c, n=len(g), commits=g.batch.max(), early=g[g.batch <= 100][c].median(), late=g[g.batch > g.batch.max() - 100][c].median(), slope=st(g, c), median=g[c].median()))
O = pd.DataFrame(O); O.to_csv(os.path.join(E, 'state_queries_single_runs.csv'), index=False)
Z = O.groupby(['format', 'sf', 'mopt', 'query_kind']).agg(runs=('rep', 'size'), commits=('commits', 'median'), early=('early', 'median'), late=('late', 'median'), slope=('slope', 'median'), st_min=('slope', 'min'), st_max=('slope', 'max')).round(1)
Z.to_csv(os.path.join(E, 'state_queries_single_cells.csv')); print(Z.to_string())
