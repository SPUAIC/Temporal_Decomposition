#!/usr/bin/env python3
"""Beginn und Ende des Appends in allen 96 Laeufen aus dem Event Log.
lade(r) liefert die Tabelle je Micro-Batch aus results/jobklassen/<kennung>.csv.gz; fuer die Laeufe mit interner Messung sind die
ankerabhaengigen Spalten durch die Werte mit Ankern aus dem Event Log ersetzt (results/batches_mit_eventloganker):
  A0 = Beginn der SQL-Ausfuehrung des Appends (x_start), A3 = ihr Ende (x_end); append, preWrite, postWrite, preAppend, postAppend daraus;
  D_app = append - u_A (Zeit des Appends ohne laufenden Job), D_rest = addBatch - u_all - D_app.
Unveraendert: A1, A2, physWrite (dieselben Ereignisse in beiden Bestimmungen) und alle Job- und Task-Groessen (Zuordnung der Jobs zum Append
ueber die Job-Gruppe). Die Zeitstempel der internen Messung bleiben als A0_prozess und A3_prozess erhalten (T_call = A0 - A0_prozess).
Laeufe ohne interne Messung: unveraendert (dort stammen die Anker schon aus dem Event Log)."""
import os, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE
def lade(r, usecols=None):
    d = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'))
    if r['messung'] == 'mit':
        e = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker', r['kennung'] + '.csv'))[['b', 'x_start', 'x_end', 's_sub', 's_end', 'append', 'preWrite', 'physWrite', 'postWrite', 'preAppend', 'postAppend']]
        e = e.rename(columns={c: c + '_ev' for c in e.columns if c != 'b'}); n0 = len(d); d = d.merge(e, left_on='batch', right_on='b', how='left'); assert len(d) == n0
        v = (d.batch > 0) & (d.rc > 0.6 * r['mopt']); assert d[v].x_start_ev.notna().all(), r['kennung']
        assert ((d[v].A1 == d[v].s_sub_ev) & (d[v].A2 == d[v].s_end_ev) & (d[v].physWrite == d[v].physWrite_ev)).all(), r['kennung']
        d['A0_prozess'] = d.A0; d['A3_prozess'] = d.A3; d['A0'] = d.x_start_ev; d['A3'] = d.x_end_ev
        for c in ['append', 'preWrite', 'postWrite', 'preAppend', 'postAppend']: d[c] = d[c + '_ev']
        d['D_app'] = d.append - d.u_A.fillna(0); d['D_rest'] = d.addBatch - d.u_all.fillna(0) - d.D_app
        assert (d[v].D_app >= -2).all(), (r['kennung'], d[v].D_app.min())
        d = d.drop(columns=[c for c in d.columns if c.endswith('_ev')] + ['b'])
    return d[usecols] if usecols is not None else d
