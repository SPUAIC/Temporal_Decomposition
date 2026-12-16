#!/usr/bin/env python3
"""Kennzahlen der Stages (Event Log) fuer die Jobs, deren Dauer am Tabellenzustand haengt, je Job; alle Laeufe.
Klassen wie in rechne_jobklassen.py (dieselben Regeln): A_v Jobs des Appends vor der Write-Stage, A_w Job mit der Write-Stage,
A_n Jobs des Appends nach der Write-Stage, Q sonstige Jobs nach dem Append (Abfragen des Tabellenzustands), uebrige Klassen werden nicht ausgegeben.
Je Job: Dauer, Zahl der Tasks, gelesene Datensaetze (Input Metrics der Tasks), Laufzeit und CPU-Zeit im Executor, Summe der Task-Dauern,
Deserialisierung, geschriebene Shuffle-Bytes; dazu die Dauer (erster Start bis letztes Ende) der Stage mit den meisten gelesenen Datensaetzen (s_in),
der Stage mit 50 Tasks (s_50) und der laengsten Stage mit einer Task (s_1).
Ausgabe: results/stagekennzahlen/<kennung>.csv.gz.  Aufruf: rechne_stagekennzahlen.py [ZEITBUDGET]"""
import os, sys, time, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
bud = float(sys.argv[1]) if len(sys.argv) > 1 else 1e9; t0 = time.time(); E = L.ERGEBNISSE; out = os.path.join(E, 'stagekennzahlen'); os.makedirs(out, exist_ok=True)
def batches(r):
    if r['messung'] == 'mit':
        z = pd.read_csv(os.path.join(E, 'batches_mit', r['kennung'] + '.csv')); z = z[z.status == 'ok']
        return z.rename(columns={'micro_batch_id': 'batch', 'record_count': 'rc', 'A0_ms': 'A0', 'A1_ms': 'A1', 'A2_ms': 'A2', 'A3_ms': 'A3'})[['batch', 'rc', 'A0', 'A1', 'A2', 'A3']]
    z = pd.read_csv(os.path.join(E, 'batches_ohne', r['kennung'] + '.csv'))
    return z.rename(columns={'b': 'batch', 'rows': 'rc', 'x_start': 'A0', 's_sub': 'A1', 's_end': 'A2', 'x_end': 'A3'})[['batch', 'rc', 'A0', 'A1', 'A2', 'A3']]
runs = sorted(L.laeufe(), key=lambda r: r['eventlog_bytes']); neu = 0
for r in runs:
    of = os.path.join(out, r['kennung'] + '.csv.gz')
    if os.path.exists(of): continue
    if time.time() - t0 + r['eventlog_bytes'] / 40e6 + 2 > bud: continue
    jf = os.path.join(E, 'jobs', r['kennung'] + '_jobs.csv.gz'); z = batches(r)
    J = pd.read_csv(jf, dtype={'group': str, 'desc': str, 'stages': str, 'batch': 'Int64'}); S = pd.read_csv(jf.replace('_jobs', '_stages'))
    J = J[J.batch.notna() & (J.end > 0)].copy(); J['batch'] = J.batch.astype(int); J['dur'] = J.end - J.submit
    sm = [(int(a[0]), j, int(a[1]), a[2]) for j, ss in zip(J.job.values, J.stages.fillna('').values) for a in (s.split(':') for s in ss.split('|') if s)]
    SM = pd.DataFrame(sm, columns=['stage', 'job', 'decl', 'sname']).merge(S, on='stage', how='left'); SM['h12'] = (SM.decl == 12) & SM.ntasks.notna(); SM['sv'] = SM.sname.str.startswith('saveAsTable'); SM['span'] = SM.last_finish - SM.first_launch
    g = SM.groupby('job')
    A = pd.DataFrame({'h12': g.h12.any(), 'sv': g.sv.any(), 'run': g.sum_run.sum(), 'cpu': g.sum_cpu_ns.sum() / 1e6, 'inrecs': g.sum_inrecs.sum(), 'outrecs': g.sum_outrecs.sum(), 'ntasks': g.ntasks.sum(), 'wall': g.sum_wall.sum(), 'deser': g.sum_deser.sum(), 'gc': g.sum_gc.sum(), 'shw': g.sum_shwrite_bytes.sum(), 'nst': g.ntasks.count()})
    i = SM[SM.sum_inrecs > 0].sort_values('sum_inrecs').groupby('job').tail(1).set_index('job'); A['s_in'] = i.span; A['s_in_tasks'] = i.ntasks; A['s_in_cpu'] = i.sum_cpu_ns / 1e6; A['s_in_run'] = i.sum_run
    f = SM[(SM.decl == 50) & SM.ntasks.notna()].groupby('job'); A['s_50'] = f.span.max(); A['s_50_cpu'] = f.sum_cpu_ns.sum() / 1e6
    e = SM[(SM.ntasks == 1)].groupby('job'); A['s_1'] = e.span.max(); A['s_1_cpu'] = e.sum_cpu_ns.max() / 1e6
    J = J.join(A, on='job').merge(z, on='batch', how='inner').sort_values(['batch', 'submit'])
    J['inA'] = (J.submit >= J.A0 - 50) & (J.end <= J.A3 + 2); J['scan'] = (J.h12 == True) & (J.inrecs >= 0.5 * J.rc) & ~J.inA
    mf = J[(~J.inA) & (J.sv == True) & (J.submit > J.A3)].groupby('batch').submit.min().rename('m_first'); J = J.join(mf, on='batch')
    J['cls'] = np.select([J.inA & (J.outrecs >= 0.5 * J.rc), J.inA & (J.end <= J.A1 + 2), J.inA, J.scan & (J.submit < J.A0), J.submit < J.A0, J.submit >= J.m_first.fillna(1e18), J.scan], ['A_w', 'A_v', 'A_n', 'S_pre', 'V', 'M', 'S_post'], 'Q')
    K = J[J.cls.isin(['A_v', 'A_w', 'A_n', 'Q'])].copy(); K['k'] = K.groupby(['batch', 'cls']).cumcount(); K['desc'] = K.desc.fillna('').str.contains('Compute snapshot').astype(int)
    K = K[['batch', 'rc', 'cls', 'k', 'job', 'desc', 'dur', 'nst', 'ntasks', 'inrecs', 'outrecs', 'run', 'cpu', 'wall', 'deser', 'gc', 'shw', 's_in', 's_in_tasks', 's_in_cpu', 's_in_run', 's_50', 's_50_cpu', 's_1', 's_1_cpu']].rename(columns={'desc': 'snapshot'})
    K.round(1).to_csv(of + '.tmp', index=False, compression='gzip'); os.replace(of + '.tmp', of); neu += 1
offen = sum(1 for r in runs if not os.path.exists(os.path.join(out, r['kennung'] + '.csv.gz')))
print('Laeufe', len(runs), 'neu', neu, 'offen', offen, 'Zeit %.0f s' % (time.time() - t0))
