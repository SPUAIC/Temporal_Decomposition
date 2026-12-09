#!/usr/bin/env python3
"""Tabelle 7 (8.12.2026): Werte im Zehnerzyklus (4.3.2) und Tabelle 8 nach der
Regel aus 3.8 (Laufmedian, dann Median der drei Laeufe je Zelle). Bisher: Tabelle 7 und die Werte in 4.3.2 aus rq2_zyklus_zellen_ev.csv
(analyse_rq2_ev.py: Median ueber alle Micro-Batches der drei Laeufe), Tabelle 8 aus analyse_interne_zeiten2.py (ebenso gepoolt).
Daten wie analyse_rq2_ev.py (daten_ev.lade): jobklassen + batches_mit_eventloganker der 36 Delta-Laeufe mit interner Messung; Kontrolle:
die gepoolten Werte stimmen mit rq2_zyklus_zellen_ev.csv ueberein. Rundung kaufmaennisch wie in weg_a_tabellen.py.
Schreibt rq2_zyklus_zellen_laeufe_ev.csv (Zellenwerte je Positionsgruppe) und die Ausgabe."""
import os, glob, pandas as pd, numpy as np
from decimal import Decimal, ROUND_HALF_UP
ERG = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results') + os.sep
def z(v, nd=0):
    q = Decimal(repr(float(v))).quantize(Decimal(1).scaleb(-nd), rounding=ROUND_HALF_UP); return format(q, ',')
OUT = []
def p(*a): s = ' '.join(str(x) for x in a); print(s); OUT.append(s)
D = []
for f in sorted(glob.glob(ERG + 'jobklassen/*delta320_r0*.csv.gz')):
    k = os.path.basename(f)[:-len('.csv.gz')]
    if 'nometrics' in k: continue
    sf = int(k.split('_sf')[1].split('_')[0]); mo = int(k.split('_mopt')[1].split('_')[0]); rep = int(k.split('_r0')[1][0])
    j = pd.read_csv(f, usecols=['batch', 'rc', 'n_A_n']); e = pd.read_csv(ERG + 'batches_mit_eventloganker/' + k + '.csv', usecols=['b', 'append', 'preWrite', 'physWrite', 'postWrite'])
    d = j.merge(e, left_on='batch', right_on='b', how='left').drop(columns='b'); d = d[(d.batch > 0) & (d.rc > 0.6 * mo)].copy(); d['sf'] = sf; d['mopt'] = mo; d['rep'] = rep; D.append(d)
D = pd.concat(D, ignore_index=True); D['pos'] = D.batch % 10; D['g'] = np.where(D.pos == 9, 'p9', np.where(D.pos == 0, 'p0', 'p1_8'))
Y = ['preWrite', 'physWrite', 'postWrite', 'append']
alt = pd.read_csv(ERG + 'rq2_zyklus_zellen_ev.csv'); alt = alt[alt.format == 'delta'].set_index(['mopt', 'sf']); P = D.groupby(['mopt', 'sf', 'g'])[Y].median().unstack('g')
p('Laeufe', D.groupby(['sf', 'mopt', 'rep']).ngroups, '| Micro-Batches', len(D), '| Kontrolle gepoolt gegen rq2_zyklus_zellen_ev.csv, groesste Abweichung:', max(abs(P[(y, g)] - alt[y + '_' + {'p1_8': 'sonst', 'p9': 'p9', 'p0': 'p0'}[g]]).max() for y in Y for g in ['p1_8', 'p9', 'p0']))
Z = D.groupby(['mopt', 'sf', 'rep', 'g'])[Y].median().groupby(level=['mopt', 'sf', 'g']).median().unstack('g')
Z.columns = ['%s_%s' % c for c in Z.columns]; Z.reset_index().to_csv(ERG + 'rq2_zyklus_zellen_laeufe_ev.csv', index=False)
p('\n=== Tabelle 7 neu: Median ueber die SF der Zellenwerte (Spanne ueber die SF); Spalten Positionen 1 bis 8 | Position 9 | (Position 0, nur im Text)')
for mo, lab in [(160000, '160k'), (640000, '640k'), (2560000, '2.56M')]:
    for y, n in [('preWrite', 'TpreWrite'), ('postWrite', 'TpostWrite'), ('append', 'Tappend')]:
        cells = []
        for g in ['p1_8', 'p9', 'p0']:
            v = Z.loc[mo, y + '_' + g]; cells.append('%s (%s–%s)' % (z(v.median()), z(v.min()), z(v.max())))
        p('  %-6s %-11s %s | %s | (%s)' % (lab, n, *cells))
p('\n=== 4.3.2, Saetze zu Position 9 (Zellenwerte neu)')
p('  TpostWrite Position 9: %s bis %s s | Positionen 1-8: %s bis %s s' % (z(Z.postWrite_p9.min() / 1000, 1), z(Z.postWrite_p9.max() / 1000, 1), z(Z.postWrite_p1_8.min() / 1000, 2), z(Z.postWrite_p1_8.max() / 1000, 2)))
q = (Z.append_p9 / Z.append_p1_8).groupby(level='mopt').agg(['min', 'max'])
for mo in q.index: p('  Tappend Position 9 / Positionen 1-8 bei %d: %s bis %s (unrund %.3f bis %.3f)' % (mo, z(q.loc[mo, 'min'], 2), z(q.loc[mo, 'max'], 2), q.loc[mo, 'min'], q.loc[mo, 'max']))
p('\n=== Position 0 minus Positionen 1-8 (Zellenwerte neu, ms)')
d0 = pd.DataFrame({y: Z[y + '_p0'] - Z[y + '_p1_8'] for y in ['preWrite', 'postWrite', 'append']}); p(d0.to_string())
p('  TpreWrite %s bis %s | TpostWrite %s bis %s | Tappend %s bis %s' % (z(d0.preWrite.min()), z(d0.preWrite.max()), z(d0.postWrite.min()), z(d0.postWrite.max()), z(d0.append.min()), z(d0.append.max())))
p('\n=== Tabelle 8 neu (Median der Laufmediane aus tabelle8_laeufe.csv), kaufmaennisch gerundet')
t = pd.read_csv(ERG + 'tabelle8_laeufe.csv')
for w in ['1-50', '150-220', '800-899', '1700-1799', '3400-3599', '8500-8999']:
    row = []
    for f in ['iceberg', 'delta']:
        y = t[(t.fenster == w) & (t.format == f)]
        if w == '1-50' and f == 'delta':
            a = y[~((y.sf == 100) & (y.mopt == 2560000))]; row.append('%s–%s (one cell %s)' % (z(a['median'].min()), z(a['median'].max()), z(y[(y.sf == 100) & (y.mopt == 2560000)]['median'].iloc[0])))
        else:
            lo, hi = z(y['median'].min()), z(y['median'].max()); row.append(lo if lo == hi else '%s–%s' % (lo, hi))
    p('  %-10s Zellen %2d | Iceberg %-14s | Delta Lake %s' % (w, len(y), *row))
sp = {}
for w in ['150-220', '800-899', '1700-1799', '3400-3599']:
    for f in ['iceberg', 'delta']:
        y = t[(t.fenster == w) & (t.format == f)]; sp[(w, f)] = 100 * (y['median'].max() / y['median'].min() - 1)
p('  groesste Spanne ab 150 Commits: %.1f %% | erstes Fenster: Iceberg %.1f %%, Delta ohne die Ausnahme %.1f %%' % (max(sp.values()), 100 * (t[(t.fenster == '1-50') & (t.format == 'iceberg')]['median'].max() / t[(t.fenster == '1-50') & (t.format == 'iceberg')]['median'].min() - 1), 100 * (284 / 264 - 1)))
