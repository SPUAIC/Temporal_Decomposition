#!/usr/bin/env python3
"""Pruefung der Beziehung (3) im Wechsel der Laeufe.
analyse_modell3_klassen.py vergleicht die Klassenmediane der drei Referenzlaeufe SF 500 / 160k mit T0 + s*c, wobei s aus denselben
drei Laeufen stammt. Hier stammt s jeweils aus den zwei anderen Referenzlaeufen (Median der zwei Steigungen), T0 aus den
drei Referenzlaeufen bei SF 50 / 160k (mit diesem s auf Commit 0 zurueckgerechnet); vorhergesagt wird der dritte Lauf.
Auswahl und Definitionen wie in analyse_modell3.py, Variante ohne_verz: regulaere Micro-Batches (Delta: Positionen 1 bis 8;
Iceberg: ohne Micro-Batches, deren Zeit nach dem Write mehr als 500 ms ueber dem gleitenden Median von 101 liegt), ohne
Micro-Batches mit verzoegerter Schreib-Task (langsamste Task mehr als 250 ms ueber der mittleren); Klassen von 100 Commits.
Zum Vergleich steht daneben die Rechnung mit s aus allen drei Laeufen.
Liest nur Ergebnisdateien (laeufe.csv, batches_ohne). Ausgabe: results/analyse_modell3_wechsel_ausgabe.txt und modell3_wechsel.csv."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_modell3_wechsel_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250)
L = pd.read_csv(os.path.join(E, 'laeufe.csv')); L = L[(L.messung == 'ohne') & (L.mopt == 160000)]
def lade(r):
    d = pd.read_csv(os.path.join(E, 'batches_ohne', r['kennung'] + '.csv'), usecols=['b', 'rows', 'append', 'postWrite', 'maxw', 'medw'])
    d = d[(d.b > 0) & (d.rows > 0.6 * 160000)].sort_values('b'); pos = d.b % 10
    lang = (d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()) > 500 if r['format'] == 'iceberg' else False
    reg = ~pos.isin([9, 0]) if r['format'] == 'delta' else ~lang
    x = d[reg & ((d.maxw - d.medw) <= 250)].copy(); x['k'] = x.b // 100 * 100 + 50; return x
def klassen(x): return x.groupby('k').append.median()
def steigung(x): km = klassen(x); return np.polyfit(km.index / 1000, km.values, 1)[0]
def T0(X50, s): return np.median([x.append.median() - s * x.b.median() / 1000 for x in X50.values()])
def abw(x, t0, s): km = klassen(x); v = t0 + s * km.index / 1000; return (km - v) / v * 100
Z = []
for fmt in ('delta', 'iceberg'):
    X500 = {int(r['rep']): lade(r) for _, r in L[(L.format == fmt) & (L.sf == 500)].iterrows()}; X50 = {int(r['rep']): lade(r) for _, r in L[(L.format == fmt) & (L.sf == 50)].iterrows()}
    assert sorted(X500) == [1, 2, 3] and sorted(X50) == [1, 2, 3], (fmt, sorted(X500), sorted(X50))
    S = {rep: steigung(x) for rep, x in X500.items()}; s3 = np.median(list(S.values())); t3 = T0(X50, s3)
    p('%s: Steigung je Lauf (ms je 1000 Commits) %s | aus allen drei: s %.2f, T0 %.1f' % (fmt, {k: round(v, 2) for k, v in S.items()}, s3, t3))
    for rep, x in X500.items():
        s2 = np.median([S[k] for k in S if k != rep]); t2 = T0(X50, s2)
        for art, t0, s in (('wechsel', t2, s2), ('alle_drei', t3, s3)):
            fe = abw(x, t0, s)
            Z.append(dict(format=fmt, rechnung=art, rep=rep, s=s, T0=t0, klassen=len(fe), median=fe.median(), median_abs=fe.abs().median(), max_abs=fe.abs().max(), innerhalb_2=(fe.abs() <= 2).mean() * 100, innerhalb_5=(fe.abs() <= 5).mean() * 100, erste=fe.iloc[0], letzte=fe.iloc[-1]))
Z = pd.DataFrame(Z); Z.to_csv(os.path.join(E, 'modell3_wechsel.csv'), index=False)
p('\nReferenzlaeufe SF 500 / 160k: relative Abweichung der Klassenmediane (100 Commits) von T0 + s*c, in %')
p('rechnung wechsel: s aus den zwei anderen Laeufen; alle_drei: s aus allen drei Laeufen (wie analyse_modell3_klassen.py)')
p(Z.round(2).to_string(index=False))
p('\nSpannen ueber die drei Laeufe:')
for (fmt, art), g in Z.groupby(['format', 'rechnung']):
    p('  %-7s %-9s | Median des Betrags %.2f bis %.2f %% | Klassen innerhalb 2 %%: %.0f bis %.0f %% | innerhalb 5 %%: %.0f bis %.0f %% | erste Klasse %+.1f bis %+.1f %% | Median mit Vorzeichen %+.2f bis %+.2f %%' % (fmt, art, g.median_abs.min(), g.median_abs.max(), g.innerhalb_2.min(), g.innerhalb_2.max(), g.innerhalb_5.min(), g.innerhalb_5.max(), g.erste.min(), g.erste.max(), g['median'].min(), g['median'].max()))
out.close()
