#!/usr/bin/env python3
"""Checks for Sections 3.5 to 3.7 and 4.1, anchors from the event log, all 96 runs, evaluated micro-batches.
(a) Order of the anchors S0 <= A0 <= A1 <= A2 <= A3 <= S1 (S0, S1: start and end of the root SQL execution of the micro-batch; A0, A3: SQL execution of the append).
(b) Failed or repeated tasks. (c) addBatch duration of the engine minus duration of the root execution. (d) Records according to the metrics row = records written by the write stage."""
import os, pandas as pd, numpy as np
import run_list as L
E = L.RESULTS; R = []
for r in L.runs():
    e = pd.read_csv(os.path.join(E, 'batches_without' if r['run_type'] == 'reference' else 'batches_with_eventlog_anchors', r['run_key'] + '.csv'))
    j = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz'), usecols=['batch', 'rc', 'nfail']).rename(columns={'batch': 'b'}); j = j[(j.b > 0) & (j.rc > 0.6 * r['mopt'])]
    e = e.merge(j, on='b', how='inner'); ok = (e.r_start <= e.x_start) & (e.x_start <= e.s_sub) & (e.s_sub <= e.s_end) & (e.s_end <= e.x_end) & (e.x_end <= e.r_end)
    R.append(dict(format=r['format'], run_type=r['run_type'], n=len(e), order_violated=int((~ok).sum()), nfail=int(e.nfail.sum()), fail_write=int(e.fail.sum()), rc_unequal=int((e.rc != e.outr).sum()), add_minus_root=(e.addBatch - e.rootdur).median(), pre_neg=int((e.preWrite < 0).sum())))
R = pd.DataFrame(R); g = R.groupby(['format', 'run_type']).agg(runs=('n', 'size'), batches=('n', 'sum'), order_violated=('order_violated', 'sum'), nfail=('nfail', 'sum'), fail_write=('fail_write', 'sum'), rc_unequal=('rc_unequal', 'sum'), add_minus_root_min=('add_minus_root', 'min'), add_minus_root_med=('add_minus_root', 'median'), add_minus_root_max=('add_minus_root', 'max'))
pd.set_option('display.width', 250); print(g.to_string()); print('total: runs %d, micro-batches %d, order violated %d, tasks failed %d' % (len(R), R.n.sum(), R.order_violated.sum(), R.nfail.sum()))
