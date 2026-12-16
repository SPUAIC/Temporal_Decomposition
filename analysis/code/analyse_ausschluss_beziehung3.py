#!/usr/bin/env python3
"""Wie viele Micro-Batches eines Iceberg-Laufs schliesst die Regel der Beziehung (3) aus?
Regel wie in analyse_modell3.py, Zeile 18: Zeit nach dem Write mehr als 500 ms ueber dem gleitenden Median von 101 Micro-Batches
(zentriert, mindestens 21 Werte). Auswahl der Micro-Batches wie dort (batch > 0, Datensaetze > 0,6 x MOPT).
Zum Vergleich die Commits mit Zusammenfuehrung der Manifeste in den Laeufen mit interner Messung:
  Abfall der Manifestzahl um mehr als 20 aus prozess_iceberg_zusammenfuehrungen.csv (enthaelt die Zusammenfuehrungen nach Zahl der Manifeste);
  alle Abfaelle (auch die nach Gesamtgroesse, nur bei 160k mit SF 200 und SF 500) stehen in analyse_zusammenfuehrungen_ausgabe.txt: 735 in 36 Laeufen, 121 je Lauf bei SF 500 / 160k.
Liest nur Ergebnisdateien (laeufe.csv, batches_ohne, batches_mit_eventloganker). Ausgabe: results/analyse_ausschluss_beziehung3_ausgabe.txt. Aendert nichts."""
import os, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_ausschluss_beziehung3_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 200)
L = pd.read_csv(os.path.join(E, 'laeufe.csv')); R = []
for _, r in L[L.format == 'iceberg'].iterrows():
    f = os.path.join(E, 'batches_mit_eventloganker' if r['messung'] == 'mit' else 'batches_ohne', r['kennung'] + '.csv')
    d = pd.read_csv(f, usecols=['b', 'rows', 'postWrite']); mo = int(r['mopt'])
    if r['messung'] == 'mit': d['rows'] = d['rows'] / 6.0
    d = d[(d.b > 0) & (d.rows > 0.6 * mo)].sort_values('b')
    ue = d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median(); lang = ue > 500
    R.append(dict(messung=r['messung'], sf=int(r['sf']), mopt=mo, rep=int(r['rep']), n=len(d), ausgeschlossen=int(lang.sum()), anteil_pct=100 * lang.mean(), ueberschuss_median_ms=ue[lang].median()))
R = pd.DataFrame(R).sort_values(['messung', 'sf', 'mopt', 'rep'])
Z = pd.read_csv(os.path.join(E, 'prozess_iceberg_zusammenfuehrungen.csv')).groupby(['sf', 'mopt', 'rep']).size().rename('abfall_ueber_20').reset_index()
R = R.merge(Z, on=['sf', 'mopt', 'rep'], how='left'); R.loc[R.messung == 'ohne', 'abfall_ueber_20'] = float('nan')
p('=== Von der Regel der Beziehung (3) ausgeschlossene Micro-Batches je Iceberg-Lauf (abfall_ueber_20: Zusammenfuehrungen mit Abfall der Manifestzahl um mehr als 20, nur Laeufe mit interner Messung)')
p(R.round(2).to_string(index=False))
p('\n=== Spanne der Anteile je Zelle (Prozent der ausgewerteten Micro-Batches eines Laufs)')
p(R.groupby(['messung', 'sf', 'mopt']).agg(n=('n', 'first'), ausgeschlossen_min=('ausgeschlossen', 'min'), ausgeschlossen_max=('ausgeschlossen', 'max'), anteil_min=('anteil_pct', 'min'), anteil_max=('anteil_pct', 'max')).round(2).to_string())
o = R[R.messung == 'ohne']; a = o[o.sf == 500]; b = o[(o.sf == 50) & (o.mopt < 2560000)]; m = R[R.messung == 'mit']
p('\nReferenzlaeufe SF 500 / 160k: %.1f bis %.1f %% | Zusammenfuehrungen 121 je Lauf (analyse_zusammenfuehrungen_ausgabe.txt): %.2f %% von %d' % (a.anteil_pct.min(), a.anteil_pct.max(), 100 * 121 / a.n.iloc[0], a.n.iloc[0]))
p('Referenzlaeufe SF 50 / 160k und 640k: %.1f bis %.1f %% | Zusammenfuehrungen 9 von 899 und 2 von 224: %.2f und %.2f %%' % (b.anteil_pct.min(), b.anteil_pct.max(), 100 * 9 / 899, 100 * 2 / 224))
p('Laeufe mit interner Messung (36): %.1f bis %.1f %%, Median %.2f %% | bei SF 500: %.1f bis %.1f %%' % (m.anteil_pct.min(), m.anteil_pct.max(), m.anteil_pct.median(), m[m.sf == 500].anteil_pct.min(), m[m.sf == 500].anteil_pct.max()))
out.close()
