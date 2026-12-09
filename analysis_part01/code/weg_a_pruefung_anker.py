#!/usr/bin/env python3
"""Weg a, Schritt 3 (6.12.2026): Pruefungen fuer den neuen Wortlaut von 3.5 bis 3.7 und 4.1, Anker aus dem Event Log, alle 96 Laeufe, ausgewertete Micro-Batches.
(a) Reihenfolge der Anker S0 <= A0 <= A1 <= A2 <= A3 <= S1 (S0, S1: Beginn und Ende der Wurzel-SQL-Ausfuehrung des Micro-Batches; A0, A3: SQL-Ausfuehrung des Appends).
(b) fehlgeschlagene oder wiederholte Tasks. (c) addBatch-Dauer der Engine minus Dauer der Wurzel-Ausfuehrung. (d) Datensaetze laut Metrikzeile = geschriebene Datensaetze der Write-Stage."""
import os, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE; R = []
for r in L.laeufe():
    e = pd.read_csv(os.path.join(E, 'batches_ohne' if r['messung'] == 'ohne' else 'batches_mit_eventloganker', r['kennung'] + '.csv'))
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'nfail']).rename(columns={'batch': 'b'}); j = j[(j.b > 0) & (j.rc > 0.6 * r['mopt'])]
    e = e.merge(j, on='b', how='inner'); ok = (e.r_start <= e.x_start) & (e.x_start <= e.s_sub) & (e.s_sub <= e.s_end) & (e.s_end <= e.x_end) & (e.x_end <= e.r_end)
    R.append(dict(format=r['format'], messung=r['messung'], n=len(e), reihenfolge_verletzt=int((~ok).sum()), nfail=int(e.nfail.sum()), fail_write=int(e.fail.sum()), rc_ungleich=int((e.rc != e.outr).sum()), add_minus_root=(e.addBatch - e.rootdur).median(), pre_neg=int((e.preWrite < 0).sum())))
R = pd.DataFrame(R); g = R.groupby(['format', 'messung']).agg(laeufe=('n', 'size'), batches=('n', 'sum'), reihenfolge_verletzt=('reihenfolge_verletzt', 'sum'), nfail=('nfail', 'sum'), fail_write=('fail_write', 'sum'), rc_ungleich=('rc_ungleich', 'sum'), add_minus_root_min=('add_minus_root', 'min'), add_minus_root_med=('add_minus_root', 'median'), add_minus_root_max=('add_minus_root', 'max'))
pd.set_option('display.width', 250); print(g.to_string()); print('gesamt: Laeufe %d, Micro-Batches %d, Reihenfolge verletzt %d, Tasks fehlgeschlagen %d' % (len(R), R.n.sum(), R.reihenfolge_verletzt.sum(), R.nfail.sum()))
