#!/usr/bin/env python3
"""Gegenlesen 6.12.2026: Zeit des Appends ohne laufenden Spark-Job bei SF 50, mit und ohne interne Messung,
auf denselben Ankern (Event Log) in beiden Gruppen. Prueft den Satz in 4.4.1 ("In all six cells the time of the append during
which no Spark job is running is longer with instrumentation, by 22 to 27 ms ... 33 to 61 ms").
Zeit ohne Job = Dauer des Appends minus Vereinigung der Job-Intervalle des Appends (u_A aus jobklassen).
mit:  (a) Anker im Prozess (D_app aus jobklassen), (b) Anker aus dem Event Log (append aus batches_mit_eventloganker minus u_A).
ohne: Anker aus dem Event Log (D_app aus jobklassen). Auswahl: ohne ersten Batch, nur volle Batches. Zellenwert = Median der drei Laeufe."""
import os, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE; R = []
for r in [r for r in L.laeufe() if r['sf'] == 50]:
    d = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz')); d = d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])]
    row = dict(format=r['format'], mopt=r['mopt'], messung=r['messung'], rep=r['rep'], n=len(d))
    if r['messung'] == 'mit':
        e = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker', r['kennung'] + '.csv'))[['b', 'append', 'x_start', 'x_end']].rename(columns={'b': 'batch', 'append': 'append_ev'})
        d = d.merge(e, on='batch', how='left'); assert d.append_ev.notna().all()
        d['tcall'] = d.x_start - d.A0; d['ende'] = d.A3 - d.x_end; d['D_ev'] = d.append_ev - d.u_A
        row.update(D_prozess=d.D_app.median(), tcall=d.tcall.median(), ende=d.ende.median())
    else:
        d['D_ev'] = d.D_app; assert ((d.append - d.u_A) == d.D_app).all()
    row['D_ev'] = d.D_ev.median(); row['D_ev_reg'] = d[d.batch % 10 != 9].D_ev.median() if r['format'] == 'delta' else d.D_ev.median()
    R.append(row)
R = pd.DataFrame(R); pd.set_option('display.width', 250)
print('Je Lauf (ms): D_prozess = Zeit ohne Job mit Ankern im Prozess; D_ev = mit Ankern aus dem Event Log; D_ev_reg = Delta ohne Position 9')
print(R.sort_values(['format', 'mopt', 'messung', 'rep']).round(1).to_string(index=False))
Z = R.groupby(['format', 'mopt', 'messung']).median(numeric_only=True).drop(columns=['rep', 'n']).unstack('messung')
print('\nJe Zelle (Median der drei Laeufe):'); print(Z.round(1).to_string())
print('\nDifferenz mit - ohne je Zelle (ms): Anker im Prozess (wie im Manuskript) | Anker aus dem Event Log in beiden Gruppen | ebenso, Delta ohne Position 9')
for (f, m), g in R.groupby(['format', 'mopt']):
    mi, oh = g[g.messung == 'mit'], g[g.messung == 'ohne']
    print('%-8s %8d  %+6.1f | %+6.1f | %+6.1f   Spannen D_ev: mit %.0f-%.0f, ohne %.0f-%.0f' % (f, m, mi.D_prozess.median() - oh.D_ev.median(), mi.D_ev.median() - oh.D_ev.median(), mi.D_ev_reg.median() - oh.D_ev_reg.median(), mi.D_ev.min(), mi.D_ev.max(), oh.D_ev.min(), oh.D_ev.max()))
