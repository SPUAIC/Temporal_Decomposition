#!/usr/bin/env python3
"""Mehrzeit des Appends an Position 0 (Delta Lake, Referenzlaeufe ohne interne Messung, SF 500,
160k) nach dem Verfahren der Beziehung in analyse_modell3.py: je Lauf Basis = Klassenmediane (100 Commits) der regulaeren Micro-Batches
(Positionen 1 bis 8, ohne verzoegerte Schreib-Task), Mehrzeit = Append minus Basis seiner Klasse; Position 0: Median der Mehrzeit;
Position 9 zur Gegenprobe: Gerade durch die Klassenmediane der Mehrzeit. Median der drei Laeufe."""
import glob, os, pandas as pd, numpy as np
ERG = os.environ.get('ERG', os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results')) + os.sep
o = []
for f in sorted(glob.glob(ERG + 'batches_ohne/*delta320_nometrics*sf500_mopt160000*.csv')):
    h = pd.read_csv(f, usecols=['b', 'rows', 'append', 'maxw', 'medw']); h = h[(h.b > 0) & (h.rows > 0.6 * 160000)].sort_values('b')
    h['pos'] = h.b % 10; h['reg'] = ~h.pos.isin([9, 0]); h['verz'] = (h.maxw - h.medw) > 250; h['k'] = h.b // 100 * 100 + 50
    basis = h[h.reg & ~h.verz].groupby('k').append.median(); h = h.assign(mehr=h.append - h.k.map(basis))
    x9 = h[h.pos == 9].groupby('k').mehr.median().dropna(); c9 = np.polyfit(x9.index / 1000, x9.values, 1); e0 = h[h.pos == 0].mehr.median()
    o.append((c9[1], c9[0], e0)); print(os.path.basename(f)[:45], '| Pos. 9: %.0f + %.0f * c | Pos. 0: %.1f ms' % (c9[1], c9[0], e0))
o = np.array(o); m = np.median(o, axis=0)
print('Median der drei Laeufe: Position 9 %.0f ms + %.0f ms je 1.000 Commits | Position 0 %.1f ms (Laeufe %.1f bis %.1f)' % (m[0], m[1], m[2], o[:, 2].min(), o[:, 2].max()))
