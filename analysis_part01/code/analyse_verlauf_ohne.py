#!/usr/bin/env python3
"""Neuausrichtung: Verlauf ohne Messung ueber 9.000 Commits (Referenzlaeufe SF 500 / 160k, beide Formate), je Lauf und als Median der drei Laeufe:
Append (Mittel, Median), Trigger (Mittel, Median), Durchsatz (Datensaetze / Trigger-Zeit), Anteil des Appends am Trigger, in den ersten und den letzten 500 Commits.
Anker aus dem Event Log (results/batches_ohne). Schreibt results/verlauf_ohne_laeufe.csv. Stand 6.12.2026."""
import os, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE; out = []
for r in L.laeufe():
    if not (r['messung'] == 'ohne' and int(r['sf']) == 500 and int(r['mopt']) == 160000): continue
    f = os.path.join(E, 'batches_ohne', r['kennung'] + '.csv')
    if not os.path.exists(f): continue
    d = pd.read_csv(f, usecols=['b', 'rows', 'trig', 'append']); n_alle = len(d); d = d[(d.b > 0) & (d.rows > 0.6 * 160000)].sort_values('b')
    for name, h in (('anfang', d[d.b <= 500]), ('ende', d[d.b >= 8500]), ('gesamt', d)):
        out.append(dict(format=r['format'], rep=int(r['rep']), fenster=name, n=len(h), b_min=int(h.b.min()), b_max=int(h.b.max()), rows_med=h.rows.median(), rows_min=h.rows.min(), append_mittel=h.append.mean(), append_median=h.append.median(),
                        trig_mittel=h.trig.mean(), trig_median=h.trig.median(), durchsatz=h.rows.sum() / h.trig.sum(), anteil_append=h.append.sum() / h.trig.sum() * 100, rest_mittel=(h.trig - h.append).mean()))
o = pd.DataFrame(out); o.to_csv(os.path.join(E, 'verlauf_ohne_laeufe.csv'), index=False); pd.set_option('display.width', 250)
print(o.round(1).to_string(index=False))
print('\nMedian der drei Laeufe (Minimum bis Maximum):')
for (f, fe), g in o.groupby(['format', 'fenster']):
    print('  %-8s %-7s ' % (f, fe) + ' | '.join('%s %.1f (%.1f bis %.1f)' % (c, g[c].median(), g[c].min(), g[c].max()) for c in ('append_mittel', 'append_median', 'trig_mittel', 'trig_median', 'durchsatz', 'anteil_append', 'rest_mittel')))
print('\nRueckgang des Durchsatzes je Lauf (%):')
for f, g in o.groupby('format'):
    p = g.pivot(index='rep', columns='fenster', values='durchsatz'); x = (p.ende / p.anfang - 1) * 100; print('  ', f, [round(v, 1) for v in x], '| Median %.1f' % x.median(), '| Append Median Zuwachs %:', [round(v, 1) for v in ((g.pivot(index='rep', columns='fenster', values='append_median').ende / g.pivot(index='rep', columns='fenster', values='append_median').anfang - 1) * 100)])
