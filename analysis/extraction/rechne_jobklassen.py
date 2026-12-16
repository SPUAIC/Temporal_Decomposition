#!/usr/bin/env python3
"""Ordnet die Jobs jedes Micro-Batches Klassen zu, fuer Laeufe mit und ohne interne Messung nach denselben Regeln.
Klassen (Summe der Job-Laufzeiten je Batch, ms):
  A_v  Jobs des Appends vor der Write-Stage      A_w  Job mit der Write-Stage      A_n  Jobs des Appends nach der Write-Stage
  S_pre  Scan der 12 Kafka-Partitionen vor dem Append      S_post  solche Scans nach dem Append
  V  sonstige Jobs vor dem Append      Q  sonstige Jobs nach dem Append      M  Schreiben der Metrik-Zeile (saveAsTable nach dem Append) und Folgejobs
  D_app  Append-Intervall ohne laufenden Job      D_rest  uebrige addBatch-Zeit ohne laufenden Job
Zuordnung zum Append ueber das Intervall A0 bis A3 des Batches (aus batches_mit bzw. batches_ohne).
Ausgabe: results/jobklassen/<kennung>.csv.gz (je Batch); nach dem letzten Lauf results/jobklassen_laeufe.csv.  Aufruf: rechne_jobklassen.py [ZEITBUDGET]"""
import os, sys, time, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); E = L.ERGEBNISSE; out = os.path.join(E, 'jobklassen'); os.makedirs(out, exist_ok=True)
KL = ['A_v', 'A_w', 'A_n', 'S_pre', 'S_post', 'V', 'Q', 'M']
def batches(r):
    if r['messung'] == 'mit':
        z = pd.read_csv(os.path.join(E, 'batches_mit', r['kennung'] + '.csv')); z = z[z.status == 'ok']
        return z.rename(columns={'micro_batch_id': 'batch', 'record_count': 'rc', 'T_trigger': 'trig', 'T_addBatch': 'addBatch', 'B2_append': 'append', 'A0_ms': 'A0', 'A1_ms': 'A1', 'A2_ms': 'A2', 'A3_ms': 'A3', 'A1_preWrite': 'preWrite', 'A2_physicalWrite': 'physWrite', 'A3_postWrite': 'postWrite', 'B1_preAppend': 'preAppend', 'B3_postAppend': 'postAppend'})[['batch', 'rc', 'trig', 'addBatch', 'append', 'preAppend', 'postAppend', 'preWrite', 'physWrite', 'postWrite', 'A0', 'A1', 'A2', 'A3']]
    z = pd.read_csv(os.path.join(E, 'batches_ohne', r['kennung'] + '.csv'))
    return z.rename(columns={'b': 'batch', 'rows': 'rc', 'x_start': 'A0', 's_sub': 'A1', 's_end': 'A2', 'x_end': 'A3'})[['batch', 'rc', 'trig', 'addBatch', 'append', 'preAppend', 'postAppend', 'preWrite', 'physWrite', 'postWrite', 'A0', 'A1', 'A2', 'A3']]
def union(d):
    cur = 0; u = 0
    for s, e in zip(d.submit.values, d.end.values):
        if e > cur: u += e - max(s, cur); cur = e
    return u
runs = sorted(L.laeufe(), key=lambda r: r['eventlog_bytes']); neu = 0
for r in runs:
    of = os.path.join(out, r['kennung'] + '.csv.gz')
    if os.path.exists(of): continue
    if time.time() - t0 + r['eventlog_bytes'] / 60e6 + 2 > bud: continue
    jf = os.path.join(E, 'jobs', r['kennung'] + '_jobs.csv.gz'); z = batches(r)
    J = pd.read_csv(jf, dtype={'group': str, 'desc': str, 'stages': str, 'batch': 'Int64'}); S = pd.read_csv(jf.replace('_jobs', '_stages'))
    J = J[J.batch.notna() & (J.end > 0)].copy(); J['batch'] = J.batch.astype(int); J['dur'] = J.end - J.submit
    sm = [(int(a[0]), j, int(a[1]), a[2]) for j, ss in zip(J.job.values, J.stages.fillna('').values) for a in (s.split(':') for s in ss.split('|') if s)]
    SM = pd.DataFrame(sm, columns=['stage', 'job', 'decl', 'sname']).merge(S, on='stage', how='left'); SM['h12'] = (SM.decl == 12) & SM.ntasks.notna(); SM['sv'] = SM.sname.str.startswith('saveAsTable')
    g = SM.groupby('job'); J = J.join(pd.DataFrame({'h12': g.h12.any(), 'sv': g.sv.any(), 'run': g.sum_run.sum(), 'cpu': g.sum_cpu_ns.sum() / 1e6, 'gc': g.sum_gc.sum(), 'inrecs': g.sum_inrecs.sum(), 'outrecs': g.sum_outrecs.sum(), 'ntasks': g.ntasks.sum(), 'nfail': g.nfail.sum()}), on='job')
    J = J.merge(z[['batch', 'rc', 'A0', 'A1', 'A2', 'A3']], on='batch', how='inner').sort_values(['batch', 'submit'])
    J['inA'] = (J.submit >= J.A0 - 50) & (J.end <= J.A3 + 2); J['scan'] = (J.h12 == True) & (J.inrecs >= 0.5 * J.rc) & ~J.inA
    mf = J[(~J.inA) & (J.sv == True) & (J.submit > J.A3)].groupby('batch').submit.min().rename('m_first'); J = J.join(mf, on='batch')
    J['cls'] = np.select([J.inA & (J.outrecs >= 0.5 * J.rc), J.inA & (J.end <= J.A1 + 2), J.inA, J.scan & (J.submit < J.A0), J.submit < J.A0, J.submit >= J.m_first.fillna(1e18), J.scan], ['A_w', 'A_v', 'A_n', 'S_pre', 'V', 'M', 'S_post'], 'Q')
    P = J.pivot_table(index='batch', columns='cls', values='dur', aggfunc='sum').reindex(columns=KL).fillna(0).add_prefix('d_'); N = J.pivot_table(index='batch', columns='cls', values='job', aggfunc='count').reindex(columns=KL).fillna(0).add_prefix('n_')
    gb = J.groupby('batch'); B = P.join(N).join(gb.agg(n_jobs=('job', 'count'), inrecs=('inrecs', 'sum'), tasks=('ntasks', 'sum'), run_all=('run', 'sum'), cpu_all=('cpu', 'sum'), gc_all=('gc', 'sum'), nfail=('nfail', 'sum')))
    B['u_all'] = pd.Series({b: union(d) for b, d in gb}); B['u_A'] = pd.Series({b: union(d) for b, d in J[J.inA].groupby('batch')})
    W = SM[(SM.sum_outrecs > 0) & (SM.ntasks == 12)].merge(J[J.cls == 'A_w'][['job', 'batch']], on='job'); W['span'] = W.last_finish - W.first_launch
    B = B.join(W.groupby('batch').agg(w_span=('span', 'max'), w_sumwall=('sum_wall', 'sum'), w_max=('max_wall', 'max'), w_med=('med_wall', 'max'), w_run=('sum_run', 'sum'), w_cpu=('sum_cpu_ns', lambda x: x.sum() / 1e6), w_gc=('sum_gc', 'sum'), w_outbytes=('sum_outbytes', 'sum')))
    M = z.merge(B, left_on='batch', right_index=True, how='left'); M['D_app'] = M.append - M.u_A.fillna(0); M['D_rest'] = M.addBatch - M.u_all.fillna(0) - M.D_app; M['reads'] = M.inrecs / M.rc
    for k, v in dict(format=r['format'], messung=r['messung'], sf=r['sf'], mopt=r['mopt'], rep=r['rep']).items(): M.insert(0, k, v)
    M.to_csv(of + '.tmp', index=False, compression='gzip'); os.replace(of + '.tmp', of); neu += 1
offen = sum(1 for r in runs if not os.path.exists(os.path.join(out, r['kennung'] + '.csv.gz')))
print('Laeufe', len(runs), 'neu', neu, 'offen', offen, 'Zeit %.0f s' % (time.time() - t0))
