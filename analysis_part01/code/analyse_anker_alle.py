#!/usr/bin/env python3
"""Abgleich der Anker aus dem Prozess (batches_mit) mit den Ankern, die allein aus dem Event Log bestimmt sind
(batches_mit_eventloganker), fuer alle 72 Laeufe mit Messung. Differenz = Event Log minus Prozess, je Micro-Batch, in ms.
A0: Beginn der SQL-Ausfuehrung des Appends gegen Zeitstempel vor dem Aufruf; A1, A2: Beginn und Ende der Write-Stage; A3: Ende der SQL-Ausfuehrung gegen Zeitstempel nach der Rueckkehr.
Schreibt results/anker_alle_laeufe.csv und anker_alle_zellen.csv. Stand 5.12.2026."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 400)
E = L.ERGEBNISSE; R = []; N = dict(batches=0, paare=0, ordnung=0)
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    i = pd.read_csv(os.path.join(E, 'batches_mit', r['kennung'] + '.csv'), usecols=['micro_batch_id', 'record_count', 'status', 'A0_ms', 'A1_ms', 'A2_ms', 'A3_ms']).rename(columns={'micro_batch_id': 'b'}); i = i[i.status == 'ok']
    e = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker', r['kennung'] + '.csv'), usecols=['b', 'x_start', 'x_end', 's_sub', 's_end'])
    N['batches'] += len(i[(i.b > 0) & (i.record_count > 0.6 * int(r['mopt']))]); d = i.merge(e, on='b'); d = d[(d.b > 0) & (d.record_count > 0.6 * int(r['mopt']))].dropna(subset=['x_start', 'x_end', 's_sub', 's_end']).sort_values('b'); N['paare'] += len(d)
    N['ordnung'] += int(((d.x_start > d.s_sub) | (d.s_sub > d.s_end) | (d.s_end > d.x_end)).sum())
    d['d0'] = d.x_start - d.A0_ms; d['d1'] = d.s_sub - d.A1_ms; d['d2'] = d.s_end - d.A2_ms; d['d3'] = d.x_end - d.A3_ms; n = len(d); k = max(5, n // 10)
    kl = d.groupby(d.b // 100 * 100).d0.median(); st = np.polyfit(kl.index, kl.values, 1)[0] * 1000 if len(kl) >= 5 else np.nan
    R.append(dict(format=r['format'], sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), n=n, commits=int(d.b.max()), d0_median=d.d0.median(), d0_p05=d.d0.quantile(.05), d0_p95=d.d0.quantile(.95), d0_anfang=d.d0.head(k).median(), d0_ende=d.d0.tail(k).median(), d0_steigung=st,
                  d1_ungleich=int((d.d1 != 0).sum()), d1_maxabs=d.d1.abs().max(), d2_ungleich=int((d.d2 != 0).sum()), d2_maxabs=d.d2.abs().max(), d3_median=d.d3.median(), d3_p05=d.d3.quantile(.05), d3_p95=d.d3.quantile(.95), d3_maxabs=d.d3.abs().max(), d3_ueber5=int((d.d3.abs() > 5).sum()), d3_ueber10=int((d.d3.abs() > 10).sum())))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'anker_alle_laeufe.csv'), index=False)
print('Laeufe', len(R), '| ausgewertete Micro-Batches', N['batches'], '| mit Ankern aus beiden Quellen', N['paare'], '| Reihenfolge der Event-Log-Anker verletzt', N['ordnung'])
print('\n=== 1 Write-Stage (A1, A2): Micro-Batches mit Unterschied und groesster Betrag (ms), alle Laeufe')
print(R.groupby('format').agg(laeufe=('n', 'size'), batches=('n', 'sum'), d1_ungleich=('d1_ungleich', 'sum'), d1_maxabs=('d1_maxabs', 'max'), d2_ungleich=('d2_ungleich', 'sum'), d2_maxabs=('d2_maxabs', 'max')).to_string())
print('\n=== 2 Ende des Appends (A3): Median je Lauf, 5. und 95. Perzentil, groesster Betrag, Micro-Batches ueber 5 und ueber 10 ms')
print(R.groupby('format').agg(median_min=('d3_median', 'min'), median_max=('d3_median', 'max'), p05_min=('d3_p05', 'min'), p95_max=('d3_p95', 'max'), maxabs=('d3_maxabs', 'max'), ueber5=('d3_ueber5', 'sum'), ueber10=('d3_ueber10', 'sum'), batches=('n', 'sum')).round(1).to_string())
print('\n=== 3 Beginn des Appends (A0): Versatz je Zelle (Median der drei Laeufe): Median, Anfang und Ende des Laufs, Steigung je 1000 Commits (Spanne der Laeufe)')
Z = R.groupby(['format', 'sf', 'mopt']).agg(commits=('commits', 'max'), median=('d0_median', 'median'), lauf_min=('d0_median', 'min'), lauf_max=('d0_median', 'max'), anfang=('d0_anfang', 'median'), ende=('d0_ende', 'median'), steigung=('d0_steigung', 'median'), st_min=('d0_steigung', 'min'), st_max=('d0_steigung', 'max'), p05=('d0_p05', 'median'), p95=('d0_p95', 'median')).reset_index()
Z.to_csv(os.path.join(E, 'anker_alle_zellen.csv'), index=False); print(Z.round(1).to_string(index=False))
print('\n=== 4 Spannen ueber alle Zellen'); print(Z.groupby('format').agg(median_min=('median', 'min'), median_max=('median', 'max'), anfang_min=('anfang', 'min'), anfang_max=('anfang', 'max'), ende_max=('ende', 'max')).round(1).to_string())
print('Steigung in den Zellen mit mindestens 1.700 Commits:'); print(Z[Z.commits >= 1700][['format', 'sf', 'mopt', 'commits', 'anfang', 'ende', 'steigung', 'st_min', 'st_max']].round(1).to_string(index=False))
