#!/usr/bin/env python3
"""Erste Analyse entlang der Forschungsfragen RQ1 bis RQ4 (Stand der Fragen: 14.11.2026).
Liest nur results/batches_mit und results/batches_ohne (erzeugt von rechne_laeufe.py aus den Lauf-Ordnern).
Schreibt results/rq_laeufe.csv (je Lauf), results/rq_zellen.csv (je Zelle, Median der drei Laeufe) und gibt die Auswertung aus.
Auswahl der Batches: Status ok, ohne den ersten Batch, nur volle Batches (Datensaetze > 0,6 x MOPT)."""
import os, glob, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.ERGEBNISSE
runs = [r for r in L.laeufe() if r['messung'] == 'mit']; R = []; B = []; cov = []
T = ['T_latestOffset', 'T_walCommit', 'T_getBatch', 'T_queryPlanning', 'T_addBatch', 'T_commitOffsets']
for r in runs:
    a = pd.read_csv(os.path.join(E, 'batches_mit', r['kennung'] + '.csv')); n_all = len(a)
    d = a[(a.status == 'ok') & (a.micro_batch_id > 0) & (a.record_count > 0.6 * r['mopt'])].copy()
    cov.append(dict(format=r['format'], batches=n_all, ok=int((a.status == 'ok').sum()), fehlend_nicht_letzter=int(((a.status != 'ok') & (a.micro_batch_id < a.micro_batch_id.max())).sum()), ausgewertet=len(d)))
    d['id_add'] = d.B1_preAppend + d.B2_append + d.B3_postAppend - d.T_addBatch; d['id_app'] = d.A1_preWrite + d.A2_physicalWrite + d.A3_postWrite - d.B2_append
    d['id_trig'] = d[T].sum(axis=1) - d.T_trigger
    for c in T: d['sT_' + c[2:]] = d[c] / d.T_trigger
    for c in ['B1_preAppend', 'B2_append', 'B3_postAppend']: d['sB_' + c[3:]] = d[c] / d.T_addBatch
    for c in ['A1_preWrite', 'A2_physicalWrite', 'A3_postWrite']: d['sA_' + c[3:]] = d[c] / d.B2_append
    d['shift_pos'] = (d.A4_boundaryShift > 0).astype(float); d['shift_rel'] = d.A4_boundaryShift / d.A3_postWrite.replace(0, np.nan)
    d['format'] = r['format']; d['sf'] = r['sf']; d['mopt'] = r['mopt']; d['rep'] = r['rep']; n = len(d); m = d.T_trigger.median()
    row = dict(format=r['format'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], n=n)
    for c in ['T_trigger'] + T + ['B1_preAppend', 'B2_append', 'B3_postAppend', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite', 'A4_boundaryShift', 'shift_rel'] + [c for c in d.columns if c[:3] in ('sT_', 'sB_', 'sA_')]: row[c] = d[c].median()
    row.update(shift_pos=d.shift_pos.mean(), shift_min=d.A4_boundaryShift.min(), p95_p50=d.T_trigger.quantile(.95) / m, anteil_gt2=(d.T_trigger > 2 * m).mean(), zeit_gt2=d[d.T_trigger > 2 * m].T_trigger.sum() / d.T_trigger.sum(),
               id_add_max=d.id_add.abs().max(), id_app_max=d.id_app.abs().max(), id_trig_med=d.id_trig.median(), cons_max=d.append_consistency_delta.abs().max(), cons_gt1=int((d.append_consistency_delta.abs() > 1).sum()))
    for c in ['T_trigger', 'B2_append', 'A2_physicalWrite', 'A3_postWrite', 'A1_preWrite', 'B3_postAppend']: row['verlauf_' + c] = d.iloc[9 * n // 10:][c].median() / d.iloc[n // 10:2 * n // 10][c].median()
    row['n_append_jobs'] = '/'.join(str(int(x)) for x in sorted(d.n_append_jobs.unique()))
    R.append(row); B.append(d[['format', 'sf', 'mopt', 'rep', 'micro_batch_id', 'T_trigger', 'B2_append', 'A2_physicalWrite', 'A3_postWrite', 'A4_boundaryShift', 'n_append_jobs']])
R = pd.DataFrame(R); B = pd.concat(B); key = ['format', 'mopt', 'sf']; num = [c for c in R.columns if c not in ('format', 'sf', 'mopt', 'rep', 'n_append_jobs')]
Z = R.groupby(key)[num].median(); R.to_csv(os.path.join(E, 'rq_laeufe.csv'), index=False); Z.to_csv(os.path.join(E, 'rq_zellen.csv'))
def sp(s, f=1, nd=0): return '%.*f-%.*f' % (nd, s.min() * f, nd, s.max() * f)
print('DATEN: %d Laeufe, %d Zellen, %d ausgewertete Batches' % (len(R), len(Z), len(B)))
print('\n=== RQ1 Zerlegbarkeit und Konsistenz')
C = pd.DataFrame(cov).groupby('format').sum(); print(C.to_string())
print('Identitaet addBatch (B1+B2+B3-addBatch), max |Abweichung| ms je Format:', R.groupby('format').id_add_max.max().to_dict())
print('Identitaet Append (A1+A2+A3-Append), max |Abweichung| ms:', R.groupby('format').id_app_max.max().to_dict())
print('Summe der Trigger-Phasen minus Trigger, Median ms (Spanne der Laeufe):', {f: sp(g.id_trig_med) for f, g in R.groupby('format')})
print('Append rekonstruiert gegen gemessen: max |Abweichung| ms', R.groupby('format').cons_max.max().to_dict(), '| Batches mit mehr als 1 ms', R.groupby('format').cons_gt1.sum().to_dict())
print('Append-Jobs je Batch:', R.groupby('format').n_append_jobs.unique().apply(list).to_dict())
print('\n=== RQ2 Zusammensetzung (Zellenwerte; Spanne ueber SF), Anteile in %')
for (f, mo), g in Z.groupby(level=[0, 1]):
    print('%-8s %7d | Trigger: latestOffset %s wal %s planning %s addBatch %s commitOffsets %s | addBatch: vor %s Append %s nach %s | Append: vorWrite %s Write %s nachWrite %s' % (f, mo, sp(g.sT_latestOffset, 100, 1), sp(g.sT_walCommit, 100, 1), sp(g.sT_queryPlanning, 100, 1), sp(g.sT_addBatch, 100, 1), sp(g.sT_commitOffsets, 100, 1), sp(g.sB_preAppend, 100), sp(g.sB_append, 100), sp(g.sB_postAppend, 100), sp(g.sA_preWrite, 100), sp(g.sA_physicalWrite, 100), sp(g.sA_postWrite, 100)))
print('\n=== RQ3a Abhaengigkeit von MOPT: Zellenwerte in ms, Median ueber SF')
print(Z.groupby(level=[0, 1])[['T_trigger', 'B1_preAppend', 'B2_append', 'B3_postAppend', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite']].median().round(0).to_string())
print('\n=== RQ3b Abhaengigkeit von SF: Zellenwerte in ms')
for c in ['T_trigger', 'B2_append', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite', 'B3_postAppend']: print(c); print(Z[c].unstack('sf').round(0).to_string())
print('Anteil Append an addBatch in % je SF'); print((Z.sB_append.unstack('sf') * 100).round(1).to_string())
print('\n=== RQ3c Verlauf im Lauf: letztes Zehntel / zweites Zehntel (Zellenwerte)')
for c in ['T_trigger', 'B2_append', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite', 'B3_postAppend']: print(c); print(Z['verlauf_' + c].unstack('sf').round(2).to_string())
print('\n=== RQ3d Stabilitaet')
print('innerhalb der Laeufe: p95/p50 des Triggers, Quantile ueber die Laeufe'); print(R.groupby('format').p95_p50.describe()[['min', '25%', '50%', '75%', 'max']].round(2).to_string())
print('Anteil Batches ueber dem 2-Fachen des Laufmedians (alle Batches je Format):', {f: round((g.T_trigger > 2 * g.groupby(['sf', 'mopt', 'rep']).T_trigger.transform('median')).mean() * 100, 1) for f, g in B.groupby('format')})
print('Laeufe ohne solchen Batch:', R[R.anteil_gt2 == 0].groupby('format').size().to_dict(), 'von je 36')
g = R.groupby(key); 
for c in ['T_trigger', 'B2_append', 'A2_physicalWrite', 'A3_postWrite']:
    s = (g[c].max() / g[c].min() - 1); print('zwischen den Laeufen (max/min-1) %-18s Median %.3f | Zellen ueber 10 %%: %d von %d' % (c, s.median(), (s > .1).sum(), len(s)))
def vz(x, c):
    x = x.copy(); x['y'] = np.log(x[c].clip(lower=1)); x['zelle'] = x.sf.astype(str) + '_' + x.mopt.astype(str); x['lauf'] = x.zelle + '_' + x.rep.astype(str)
    tot = ((x.y - x.y.mean()) ** 2).sum(); mz = x.groupby('zelle').y.transform('mean'); ml = x.groupby('lauf').y.transform('mean')
    return ((mz - x.y.mean()) ** 2).sum() / tot, ((ml - mz) ** 2).sum() / tot, ((x.y - ml) ** 2).sum() / tot
print('Streuungszerlegung von log(Zeit): Zellen / Wiederholungen / innerhalb des Laufs')
for f, x in B.groupby('format'):
    for c in ['T_trigger', 'B2_append', 'A2_physicalWrite']: print('  %-8s %-18s %.2f / %.2f / %.2f' % ((f, c) + vz(x, c)))
print('\n=== RQ4 Grenze: Verschiebung L - A2 (ms), Zellenwerte; Spanne ueber SF')
for (f, mo), g2 in Z.groupby(level=[0, 1]):
    print('%-8s %7d | Verschiebung %s ms | Anteil Batches mit Verschiebung > 0: %s %% | Minimum %s ms | Verschiebung / Zeit nach dem Write %s' % (f, mo, sp(g2.A4_boundaryShift), sp(g2.shift_pos, 100), sp(g2.shift_min), sp(g2.shift_rel, 1, 2)))
print('Delta nach Zahl der Append-Jobs (alle Batches): Median Verschiebung / Zeit nach dem Write'); print(B[B.format == 'delta'].groupby(['mopt', 'n_append_jobs'])[['A4_boundaryShift', 'A3_postWrite']].median().round(0).to_string())
print('\n=== ERGAENZUNG Laeufe ohne interne Messung (SF50), Median der drei Laufmediane in ms; daneben mit Messung')
K = []
for r in [r for r in L.laeufe() if r['messung'] == 'ohne']:
    d = pd.read_csv(os.path.join(E, 'batches_ohne', r['kennung'] + '.csv')); d = d[(d.b > 0) & (d.rows > 0.6 * r['mopt'])]
    K.append(dict(format=r['format'], mopt=r['mopt'], rep=r['rep'], n=len(d), T_trigger=d.trig.median(), B2_append=d.append.median(), A1_preWrite=d.preWrite.median(), A2_physicalWrite=d.physWrite.median(), A3_postWrite=d.postWrite.median()))
K = pd.DataFrame(K); K.to_csv(os.path.join(E, 'rq_laeufe_ohne_messung.csv'), index=False); k = K.groupby(['format', 'mopt']).median(numeric_only=True); z50 = Z.xs(50, level='sf')
for c in ['T_trigger', 'B2_append', 'A1_preWrite', 'A2_physicalWrite', 'A3_postWrite']:
    print(c); print(pd.DataFrame({'ohne': k[c].round(0), 'mit': z50[c].round(0), 'ohne/mit': (k[c] / z50[c]).round(2)}).to_string())
