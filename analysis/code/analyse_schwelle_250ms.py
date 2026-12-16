#!/usr/bin/env python3
"""Wie viele Micro-Batches eines Laufs erfuellen das Merkmal "verzoegerte Schreib-Task" (langsamste Task der Write-Stage mehr als
250 ms ueber der mittleren Task), je Format und MOPT? Und auf wie vielen Micro-Batches je Lauf beruht T0 in Tabelle 8
(Referenzlaeufe SF 50, regulaere Micro-Batches ohne verzoegerte Schreib-Task; Auswahl wie in analyse_modell3.py)?
Liest nur Ergebnisdateien (laeufe.csv, batches_ohne, batches_mit_eventloganker).
Ausgabe: results/analyse_schwelle_250ms_ausgabe.txt. Aendert nichts."""
import os, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_schwelle_250ms_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 200)
L = pd.read_csv(os.path.join(E, 'laeufe.csv')); R = []
for _, r in L.iterrows():
    f = os.path.join(E, 'batches_mit_eventloganker' if r['messung'] == 'mit' else 'batches_ohne', r['kennung'] + '.csv')
    d = pd.read_csv(f, usecols=['b', 'rows', 'postWrite', 'maxw', 'medw']); mo = int(r['mopt'])
    if r['messung'] == 'mit': d['rows'] = d['rows'] / 6.0
    d = d[(d.b > 0) & (d.rows > 0.6 * mo)].sort_values('b'); g = d.maxw - d.medw
    lang = (d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()) > 500 if r['format'] == 'iceberg' else pd.Series(False, index=d.index)
    reg = ~(d.b % 10).isin([9, 0]) if r['format'] == 'delta' else ~lang
    R.append(dict(format=r['format'], messung=r['messung'], sf=int(r['sf']), mopt=mo, rep=int(r['rep']), n=len(d), mittlere_task_ms=d.medw.median(), abstand_median_ms=g.median(), ueber_250_pct=100 * (g > 250).mean(), zwischen_350_450_pct=100 * ((g > 350) & (g < 450)).mean(), regulaer=int(reg.sum()), regulaer_ohne_verz=int((reg & (g <= 250)).sum())))
R = pd.DataFrame(R)
p('=== Anteil der Micro-Batches mit einem Abstand ueber 250 ms zwischen langsamster und mittlerer Schreib-Task, je Format und MOPT (Spanne und Median der Laeufe, Prozent)')
p(R.groupby(['format', 'mopt']).agg(laeufe=('n', 'size'), mittlere_task_min=('mittlere_task_ms', 'min'), mittlere_task_max=('mittlere_task_ms', 'max'), abstand_min=('abstand_median_ms', 'min'), abstand_median=('abstand_median_ms', 'median'), abstand_max=('abstand_median_ms', 'max'), ueber_250_min=('ueber_250_pct', 'min'), ueber_250_median=('ueber_250_pct', 'median'), ueber_250_max=('ueber_250_pct', 'max'), z350_450_min=('zwischen_350_450_pct', 'min'), z350_450_max=('zwischen_350_450_pct', 'max')).round(1).to_string())
p('\n=== Dasselbe getrennt nach Laeufen mit und ohne interne Messung')
p(R.groupby(['format', 'mopt', 'messung']).agg(laeufe=('n', 'size'), ueber_250_min=('ueber_250_pct', 'min'), ueber_250_median=('ueber_250_pct', 'median'), ueber_250_max=('ueber_250_pct', 'max')).round(1).to_string())
x = R[R.mopt == 2560000]; p('\n2,56M, alle %d Laeufe: mittlere Schreib-Task %.0f bis %.0f ms | Anteil ueber 250 ms %.1f bis %.1f %% | Median Iceberg %.1f %%, Delta %.1f %%' % (len(x), x.mittlere_task_ms.min(), x.mittlere_task_ms.max(), x.ueber_250_pct.min(), x.ueber_250_pct.max(), x[x.format == 'iceberg'].ueber_250_pct.median(), x[x.format == 'delta'].ueber_250_pct.median()))
p('\n=== Referenzlaeufe SF 50 (Grundlage von T0 in Tabelle 8): ausgewertete, regulaere und regulaere Micro-Batches ohne verzoegerte Schreib-Task je Lauf')
p(R[(R.messung == 'ohne') & (R.sf == 50)][['format', 'mopt', 'rep', 'n', 'regulaer', 'regulaer_ohne_verz', 'ueber_250_pct']].sort_values(['format', 'mopt', 'rep']).round(1).to_string(index=False))
out.close()
