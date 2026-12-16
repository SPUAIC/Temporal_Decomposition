#!/usr/bin/env python3
"""Start and end of the append in all 96 runs from the event log.
load(r) returns the table per micro-batch from results/job_classes/<run_key>.csv.gz; for the instrumented runs the
anchor-dependent columns are replaced by the values with anchors from the event log (results/batches_with_eventlog_anchors):
  A0 = start of the SQL execution of the append (x_start), A3 = its end (x_end); append, preWrite, postWrite, preAppend, postAppend from them;
  D_app = append - u_A (time of the append without a running job), D_rest = addBatch - u_all - D_app.
Unchanged: A1, A2, physWrite (the same events in both determinations) and all job and task quantities (assignment of the jobs to the append
via the job group). The timestamps of the in-process instrumentation are kept as A0_process and A3_process (T_call = A0 - A0_process).
Runs without in-process instrumentation: unchanged (there the anchors already come from the event log)."""
import os, pandas as pd, numpy as np
import run_list as L
E = L.RESULTS
def load(r, usecols=None):
    d = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz'))
    if r['run_type'] == 'instrumented':
        e = pd.read_csv(os.path.join(E, 'batches_with_eventlog_anchors', r['run_key'] + '.csv'))[['b', 'x_start', 'x_end', 's_sub', 's_end', 'append', 'preWrite', 'physWrite', 'postWrite', 'preAppend', 'postAppend']]
        e = e.rename(columns={c: c + '_ev' for c in e.columns if c != 'b'}); n0 = len(d); d = d.merge(e, left_on='batch', right_on='b', how='left'); assert len(d) == n0
        v = (d.batch > 0) & (d.rc > 0.6 * r['mopt']); assert d[v].x_start_ev.notna().all(), r['run_key']
        assert ((d[v].A1 == d[v].s_sub_ev) & (d[v].A2 == d[v].s_end_ev) & (d[v].physWrite == d[v].physWrite_ev)).all(), r['run_key']
        d['A0_process'] = d.A0; d['A3_process'] = d.A3; d['A0'] = d.x_start_ev; d['A3'] = d.x_end_ev
        for c in ['append', 'preWrite', 'postWrite', 'preAppend', 'postAppend']: d[c] = d[c + '_ev']
        d['D_app'] = d.append - d.u_A.fillna(0); d['D_rest'] = d.addBatch - d.u_all.fillna(0) - d.D_app
        assert (d[v].D_app >= -2).all(), (r['run_key'], d[v].D_app.min())
        d = d.drop(columns=[c for c in d.columns if c.endswith('_ev')] + ['b'])
    return d[usecols] if usecols is not None else d
