#!/usr/bin/env python3
"""Prueft die Aussage zur Anlage des Versuchs: Der Skalierungsfaktor bestimmt die Laenge eines Laufs, nicht die Groesse eines Micro-Batches;
Tabellen mit gleicher Zahl von Commits haben bei jedem Skalierungsfaktor die gleiche Datenmenge erhalten.
Je MOPT-Stufe und Skalierungsfaktor: Zahl der Datensaetze je Micro-Batch (ohne Batch 0 und den letzten) und Summe der Datensaetze der
Commits 1 bis zum Ende des Fensters von Tabelle A3 (160k: 800, 640k: 220, 2,56M: 55), ueber alle Laeufe mit und ohne interne Messung.
Liest nur Ergebnisdateien (laeufe.csv, batches_mit_eventloganker, batches_ohne). Ausgabe: results/analyse_datenmenge_je_commit_ausgabe.txt. Aendert nichts."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_datenmenge_je_commit_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40)
L = pd.read_csv(os.path.join(E, 'laeufe.csv')); ENDE = {160000: 800, 640000: 220, 2560000: 55}; Z = []
for _, r in L.iterrows():
    mit = r['messung'] == 'mit'
    d = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker' if mit else 'batches_ohne', r['kennung'] + '.csv'), usecols=['b', 'rows']).sort_values('b')
    if mit: d['rows'] = d['rows'] / 6.0                                    # mit interner Messung zaehlt die Engine jeden der sechs Lesevorgaenge
    n = int(d.b.max()); voll = d[(d.b >= 1) & (d.b < n)]; e = ENDE[int(r['mopt'])]
    Z.append(dict(format=r['format'], messung=r['messung'], sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), letzter_batch=n, min_je_batch=voll.rows.min(), max_je_batch=voll.rows.max(),
                  summe_bis_55=d[(d.b >= 1) & (d.b <= 55)].rows.sum(), summe_bis_fensterende=d[(d.b >= 1) & (d.b <= e)].rows.sum() if n > e else np.nan))
Z = pd.DataFrame(Z); p('Laeufe:', len(Z))
p('\n=== Datensaetze je Micro-Batch (ohne Batch 0 und den letzten), kleinster und groesster Wert ueber alle Laeufe')
p(Z.groupby('mopt').agg(kleinster=('min_je_batch', 'min'), groesster=('max_je_batch', 'max')).to_string())
for sp, titel in (('summe_bis_55', 'Commits 1 bis 55'), ('summe_bis_fensterende', 'Commits 1 bis zum Ende des Fensters von Tabelle A3 (160k: 800, 640k: 220, 2,56M: 55)')):
    p('\n=== Summe der Datensaetze,', titel + ': kleinster und groesster Wert je MOPT und Skalierungsfaktor (alle Laeufe der Zelle, beide Formate)')
    t = Z.dropna(subset=[sp]).groupby(['mopt', 'sf'])[sp].agg(['min', 'max', 'count']); p(t.to_string())
    g = Z.dropna(subset=[sp]).groupby('mopt')[sp].agg(['min', 'max']); g['unterschied_datensaetze'] = g['max'] - g['min']; g['unterschied_prozent'] = 100 * (g['max'] - g['min']) / g['min']
    p('groesster Unterschied zwischen zwei Laeufen einer MOPT-Stufe:'); p(g.to_string(float_format=lambda v: '%.5f' % v if abs(v) < 1 else '%.0f' % v))
out.close()
