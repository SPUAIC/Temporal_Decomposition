#!/usr/bin/env python3
"""Gegenlesen 6.12.2026. (1) Waechst die Zeit zwischen dem Beginn des Callbacks (Root-Ausfuehrung) und dem Beginn des Appends im Event Log
(preAppend) mit der Zahl der Commits, auch ohne interne Messung? Vergleich mit T_call (Zeitstempel im Prozess bis Beginn der SQL-Ausfuehrung)
in den Laeufen mit interner Messung. SF 500, 160k; Anker aus dem Event Log; Delta nur Positionen 1 bis 8; Mediane von Klassen zu 100 Commits.
(2) Steigung von T_preWrite in den ersten 899 Commits (Satz in 4.4.1: 178 gegen 130 bei SF 500, 185 gegen 115 bei SF 50) und Median des Appends
im Iceberg-Kontext bei SF 500, 160k (576 ms mit, 582 bis 599 ms ohne), jeweils Anker aus dem Event Log in beiden Gruppen."""
import os, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE
def lade(r):
    if r['messung'] == 'ohne': e = pd.read_csv(os.path.join(E, 'batches_ohne', r['kennung'] + '.csv'))
    else:
        e = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker', r['kennung'] + '.csv'))
        j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'))[['batch', 'A0', 'A3']].rename(columns={'batch': 'b'}); e = e.merge(j, on='b', how='inner'); e['tcall'] = e.x_start - e.A0
    v = e[(e.b > 0) & (e.outr > 0.6 * r['mopt'])]
    return v[~(v.b % 10).isin([9, 0])] if r['format'] == 'delta' else v
def steig(v, c, w=100):
    g = v.groupby(v.b // w)[c].median(); x = g.index.values * w + w / 2; a = np.polyfit(x, g.values, 1); return a[0] * 1000, g.iloc[:5].median(), g.iloc[-5:].median()
Ls = [r for r in L.laeufe() if r['mopt'] == 160000 and r['sf'] in (50, 500)]
print('(1) SF 500, 160k: Steigung in ms je 1.000 Commits (Median der ersten und der letzten fuenf Klassen in ms)')
for r in [r for r in Ls if r['sf'] == 500]:
    v = lade(r); s = '%-7s %-4s r%d' % (r['format'], r['messung'], r['rep'])
    for c in ['preAppend', 'preWrite', 'append'] + (['tcall'] if r['messung'] == 'mit' else []):
        b, f, l = steig(v, c); s += ' | %s %+6.1f (%4.0f -> %4.0f)' % (c, b, f, l)
    print(s)
print('\n(2a) Steigung von T_preWrite in den Commits 1 bis 899, ms je 1.000 Commits, je Lauf')
for sf in (500, 50):
    for fmt in ('delta',):
        for ms in ('mit', 'ohne'):
            x = [steig(lade(r)[lambda d: d.b <= 899], 'preWrite')[0] for r in Ls if r['sf'] == sf and r['format'] == fmt and r['messung'] == ms]
            print('  %s SF %d %s: %s; Median %.0f' % (fmt, sf, ms, ', '.join('%.0f' % y for y in x), np.median(x)))
print('\n(2b) Iceberg, SF 500, 160k: Median des Appends je Lauf (ms)')
for ms in ('mit', 'ohne'):
    print('  %s: %s' % (ms, ', '.join('%.0f' % lade(r).append.median() for r in Ls if r['sf'] == 500 and r['format'] == 'iceberg' and r['messung'] == ms)))
