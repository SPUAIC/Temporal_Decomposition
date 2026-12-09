#!/usr/bin/env python3
"""Steigung von TpreWrite in den ersten 900 Commits je Lauf (Klassen zu 100 Commits,
Klassenmediane, Positionen 1 bis 8, Gerade nach kleinsten Quadraten), Delta Lake, 160k, SF 50 und SF 500, mit interner Messung
(batches_mit_eventloganker) und ohne (batches_ohne). Prueft, ob der Unterschied "178 gegen 130" und "185 gegen 115" (4.4.1) ueber der
Streuung zwischen den Laeufen liegt. Schreibt fp2_steigung_900_laeufe.csv."""
import os, re, glob, pandas as pd, numpy as np
ERG = os.environ.get('ERG', os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results')) + os.sep
L = pd.read_csv(ERG + 'laeufe.csv')
def steigung(d, bis=900, w=100):
    d = d[(d.batch <= bis) & d.pos.between(1, 8)]; k = (d.batch // w) * w + w / 2
    b = d.groupby(k).preWrite.median(); n = d.groupby(k).size(); b = b[n >= 0.6 * w]
    s, a = np.polyfit(b.index, b.values, 1); return 1000 * s, len(b)
R = []
for r in L[(L.format == 'delta') & (L.messung == 'mit') & (L.mopt == 160000) & L.sf.isin([50, 500])].itertuples():
    j = pd.read_csv(ERG + 'jobklassen/' + r.kennung + '.csv.gz', usecols=['batch', 'rc'])
    e = pd.read_csv(ERG + 'batches_mit_eventloganker/' + r.kennung + '.csv', usecols=['b', 'preWrite'])
    d = j.merge(e, left_on='batch', right_on='b'); d = d[(d.batch > 0) & (d.rc > 0.6 * r.mopt)].copy(); d['pos'] = d.batch % 10
    s, n = steigung(d); R.append(dict(sf=r.sf, gruppe='mit', rep=r.rep, b_1_900=s, klassen=n, kennung=r.kennung))
for f in sorted(glob.glob(ERG + 'batches_ohne/*delta320_nometrics*mopt160000*.csv')):
    k = os.path.basename(f); sf = int(re.search(r'_sf(\d+)_', k).group(1)); rep = int(re.search(r'_r0(\d)_', k).group(1))
    d = pd.read_csv(f, usecols=['b', 'rows', 'preWrite']).rename(columns={'b': 'batch'}); d = d[(d.batch > 0) & (d.rows > 0.6 * 160000)].copy(); d['pos'] = d.batch % 10
    s, n = steigung(d); R.append(dict(sf=sf, gruppe='ohne', rep=rep, b_1_900=s, klassen=n, kennung=k))
R = pd.DataFrame(R).sort_values(['sf', 'gruppe', 'rep']); print(R.drop(columns='kennung').round(1).to_string(index=False))
print(R.groupby(['sf', 'gruppe']).b_1_900.agg(['median', 'min', 'max']).round(1).to_string())
R.to_csv(os.environ.get('AUS', ERG) + 'fp2_steigung_900_laeufe.csv', index=False)
