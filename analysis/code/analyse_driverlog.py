#!/usr/bin/env python3
"""Mechanismen aus dem Driver-Log der Kontrolllaeufe bei SF 500, 160k (je Format drei Laeufe):
verbindet results/driverlog/*.csv (extract_driverlog.py) mit den Abschnitten aus results/batches_ohne.
Steigungen: Gerade durch die Mediane von Klassen zu 500 Commits, in ms je 1.000 Commits."""
import os, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE; pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40)
def st(d, y, w=500):
    c = d.groupby(d.batch // w)[y].median().dropna(); s, a = np.polyfit(c.index * w + w / 2, c.values, 1); return s * 1000, a
O = []
for r in [r for r in L.laeufe() if r['messung'] == 'ohne' and r['sf'] == 500 and r['mopt'] == 160000]:
    d = pd.read_csv(os.path.join(E, 'batches_ohne', r['kennung'] + '.csv')).rename(columns={'b': 'batch'}); g = pd.read_csv(os.path.join(E, 'driverlog', '%s_sf500_160_r%02d.csv' % (r['format'], r['rep'])))
    d = d.merge(g, on='batch', how='left'); d = d[(d.batch > 0) & (d.rows > 0.6 * r['mopt'])].copy(); o = dict(format=r['format'], rep=r['rep'], n=len(d))
    if r['format'] == 'iceberg':
        d['rest'] = d.postWrite - d.commit_bibliothek_ms; med = d.postWrite.rolling(201, center=True, min_periods=20).median(); lang = d.postWrite > 3 * med; n = d[~lang]
        o.update(zugeordnet=d.commit_bibliothek_ms.notna().mean(), post_med=d.postWrite.median(), bib_med=d.commit_bibliothek_ms.median(), rest_med=d.rest.median(), st_post=st(n, 'postWrite')[0], st_bib=st(n, 'commit_bibliothek_ms')[0], st_rest=st(n, 'rest')[0],
                 r_post_bib=np.corrcoef(d.postWrite, d.commit_bibliothek_ms)[0, 1], lang_post_med=d[lang].postWrite.median(), lang_bib_med=d[lang].commit_bibliothek_ms.median(), lang_rest_med=d[lang].rest.median())
    else:
        d['pos'] = (d.batch + 1) % 10; d['cp'] = pd.to_numeric(d.parquet_bytes, errors='coerce'); d['snap1'] = pd.to_numeric(d.snap1_ms, errors='coerce'); d['rest'] = d.preWrite - d.snap1; n = d[d.pos != 0]; z = d[d.pos == 0]; cp = d.dropna(subset=['cp'])
        o.update(zugeordnet=d.snap1.notna().mean(), pre_med=n.preWrite.median(), snap_med=n.snap1.median(), rest_med=n.rest.median(), st_pre=st(n, 'preWrite')[0], st_snap=st(n, 'snap1')[0], st_rest=st(n, 'rest')[0], r_pre_snap=np.corrcoef(n.preWrite, n.snap1)[0, 1],
                 cp_mib_anfang=cp[cp.batch < 500].cp.median() / 2**20, cp_mib_ende=cp[cp.batch >= 8500].cp.median() / 2**20, cp_kib_je_commit=np.polyfit(cp.batch, cp.cp, 1)[0] / 1024,
                 snap_anfang=n[n.batch <= 500].snap1.median(), snap_ende=n[n.batch >= 8500].snap1.median(), zehnter_snap_n=z.snap_n.median(), zehnter_jobs_n=z.jobs_n.median(), sonst_jobs_n=n.jobs_n.median(),
                 zehnter_zusatz_ms_anfang=(z[z.batch <= 500].jobs_ms.median() - n[n.batch <= 500].jobs_ms.median()), zehnter_zusatz_ms_ende=(z[z.batch >= 8500].jobs_ms.median() - n[n.batch >= 8500].jobs_ms.median()),
                 zehnter_post_anfang=z[z.batch <= 500].postWrite.median(), zehnter_post_ende=z[z.batch >= 8500].postWrite.median())
    O.append(o)
O = pd.DataFrame(O); O.to_csv(os.path.join(E, 'driverlog_mechanismen.csv'), index=False)
for f, g in O.groupby('format'): print('\n===', f); print(g.dropna(axis=1, how='all').round(3).T.to_string())
