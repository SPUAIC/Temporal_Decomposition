#!/usr/bin/env python3
"""Zahlen zu Tabelle 8, zu Position 0 und zur Write-Stage (8.12.2026). ERG ist der Ordner results.
1) Tabelle 8 nach der Regel aus 3.8: Zellenwert = Median der drei Laufmediane (aus tabelle8_laeufe.csv, analyse_tabelle8_laeufe.py).
2) Position 0 (Micro-Batch nach dem Checkpoint), Delta: mit interner Messung (rq2_zyklus_zellen_ev.csv) und ohne (batches_ohne).
3) Write-Stage in allen 96 Laeufen (stagekennzahlen): Zahl der Stages und Tasks, gelesene und geschriebene Datensaetze."""
import os, glob, pandas as pd, numpy as np
ERG = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results') + os.sep
pd.set_option('display.width', 220); OUT = []
def p(*a): s = ' '.join(str(x) for x in a); print(s); OUT.append(s)

p('=== 1 Tabelle 8: Median der Laufmediane (neu) gegen gepoolten Median (bisher); Rundung wie in der Tabelle (round, halbe auf gerade)')
t = pd.read_csv(ERG + 'tabelle8_laeufe.csv')
for w in ['1-50', '150-220', '800-899', '1700-1799', '3400-3599', '8500-8999']:
    for f in ['iceberg', 'delta']:
        y = t[(t.fenster == w) & (t.format == f)]
        p('  %-10s %-8s Zellen %2d | neu %4d - %4d | bisher %4d - %4d | Spanne neu %.1f %%' % (w, f, len(y), round(y['median'].min()), round(y['median'].max()), round(y.gepoolt.min()), round(y.gepoolt.max()), 100 * (y['median'].max() / y['median'].min() - 1)))
y = t[(t.fenster == '1-50') & (t.format == 'delta')]; a = y[~((y.sf == 100) & (y.mopt == 2560000))]
p('  Delta 1-50 ohne SF 100/2,56M: %d - %d (%.1f %%) | SF 100/2,56M: %.1f (bisher %.1f)' % (round(a['median'].min()), round(a['median'].max()), 100 * (a['median'].max() / a['median'].min() - 1), y[(y.sf == 100) & (y.mopt == 2560000)]['median'].iloc[0], y[(y.sf == 100) & (y.mopt == 2560000)].gepoolt.iloc[0]))
for f in ['iceberg', 'delta']:
    s = t[(t.format == f) & (t.sf == 500) & (t.mopt == 160000)].set_index('fenster')
    p('  SF 500/160k %-8s Fenster 1-50: %.1f (bisher %.1f) | 8500-8999: %.1f (bisher %.1f)' % (f, s.loc['1-50', 'median'], s.loc['1-50', 'gepoolt'], s.loc['8500-8999', 'median'], s.loc['8500-8999', 'gepoolt']))

p('\n=== 2a Position 0, Delta mit interner Messung: Zellenmediane, Position 0 minus Positionen 1-8 (ms)')
z = pd.read_csv(ERG + 'rq2_zyklus_zellen_ev.csv'); d = z[z.format == 'delta'].copy()
for c in ['preWrite', 'postWrite', 'append']: d[c] = d[c + '_p0'] - d[c + '_sonst']
p(d[['mopt', 'sf', 'preWrite', 'postWrite', 'append']].to_string(index=False))
o = d[~((d.sf == 100) & (d.mopt == 2560000))]
p('  TpreWrite %.1f bis %.1f | TpostWrite %.1f bis %.1f | Tappend ohne SF 100/2,56M %.1f bis %.1f' % (d.preWrite.min(), d.preWrite.max(), d.postWrite.min(), d.postWrite.max(), o.append.min(), o.append.max()))

p('\n=== 2b Position 0, Delta ohne interne Messung: Median der drei Laufmediane (ms), Position 0 minus Positionen 1-8')
R = []
for f in sorted(glob.glob(ERG + 'batches_ohne/*delta320_nometrics*.csv')):
    k = os.path.basename(f); sf = int(k.split('_sf')[1].split('_')[0]); mo = int(k.split('_mopt')[1].split('_')[0]); rep = int(k.split('_r0')[1][0])
    x = pd.read_csv(f).rename(columns={'b': 'batch'}); x = x[(x.batch > 0) & (x.rows > 0.6 * mo)].copy(); x['pos'] = x.batch % 10
    for q, sel in [('p0', x.pos == 0), ('p1_8', x.pos.between(1, 8))]:
        g = x[sel]; R.append(dict(sf=sf, mopt=mo, rep=rep, pos=q, n=len(g), **{c: g[c].median() for c in ['preAppend', 'append', 'preWrite', 'postWrite']}))
R = pd.DataFrame(R); Z = R.groupby(['sf', 'mopt', 'pos'])[['n', 'preAppend', 'append', 'preWrite', 'postWrite']].median().unstack('pos')
dd = pd.DataFrame({c: Z[(c, 'p0')] - Z[(c, 'p1_8')] for c in ['preAppend', 'append', 'preWrite', 'postWrite']}); dd['n_p0_je_lauf'] = Z[('n', 'p0')]
p(dd.round(1).to_string())

p('\n=== 3 Write-Stage in allen Laeufen (stagekennzahlen; Micro-Batches ohne den ersten und mit mindestens 60 % von MOPT)')
F = sorted(glob.glob(ERG + 'stagekennzahlen/*.csv.gz')); T = dict(laeufe=0, batches=0, write_job=0, eine_stage=0, tasks12=0, gelesen_gleich=0, geschrieben_gleich=0)
for f in F:
    k = os.path.basename(f); K = pd.read_csv(f, usecols=['batch', 'rc', 'cls', 'nst', 'ntasks', 'inrecs', 'outrecs'])
    mo = int(k.split('_mopt')[1].split('_')[0]) if '_mopt' in k else K.rc.max()
    K = K[(K.batch > 0) & (K.rc > 0.6 * mo)]; w = K[K.cls == 'A_w']
    T['laeufe'] += 1; T['batches'] += K.batch.nunique(); T['write_job'] += w.batch.nunique(); T['eine_stage'] += int((w.nst == 1).sum()); T['tasks12'] += int((w.ntasks == 12).sum())
    T['gelesen_gleich'] += int((w.inrecs == w.rc).sum()); T['geschrieben_gleich'] += int((w.outrecs == w.rc).sum())
p('  ' + ' | '.join('%s %d' % kv for kv in T.items()))
