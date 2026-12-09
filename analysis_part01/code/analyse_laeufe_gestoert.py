# Alle 96 Laeufe mit demselben Mass auf gestoerte Abschnitte pruefen (6.12.2026; eigene Absicherung, nicht fuer den Artikel).
# Je Lauf, regulaere Micro-Batches (Delta: Positionen 1 bis 8), Append mit Ankern aus dem Event Log:
# Anteil der Micro-Batches mit Append > 2 x Laufmedian; Mittel / Median; dasselbe fuer den Trigger.
import os, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE; R = []
for r in L.laeufe():
    f = os.path.join(E, 'batches_mit_eventloganker' if r['messung'] == 'mit' else 'batches_ohne', r['kennung'] + '.csv')
    if not os.path.exists(f): R.append(dict(format=r['format'], messung=r['messung'], sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), n=0)); continue
    d = pd.read_csv(f, usecols=['b', 'rows', 'trig', 'append']); mo = int(r['mopt'])
    if r['messung'] == 'mit': d['rows'] = d['rows'] / 6.0
    d = d[(d.b > 0) & (d.rows > 0.6 * mo)]
    x = d[~(d.b % 10).isin([9, 0])] if r['format'] == 'delta' else d
    med = x.append.median(); lang = x.append > 2 * med
    R.append(dict(format=r['format'], messung=r['messung'], sf=int(r['sf']), mopt=mo, rep=int(r['rep']), app=r['kennung'].split('__')[-1], n=len(d),
                  median=med, mittel=x.append.mean(), anteil_lang=lang.mean() * 100, mm=x.append.mean() / med, mm_trig=d.trig.mean() / d.trig.median()))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'laeufe_gestoert.csv'), index=False)
pd.set_option('display.width', 220); pd.set_option('display.max_rows', 200)
out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
p('Laeufe gesamt:', len(R), '| mit Daten:', int((R.n > 0).sum()))
A = R[(R.anteil_lang > 5) | (R.mm > 1.15)].sort_values(['messung', 'format', 'sf', 'mopt', 'rep'])
p('Auffaellig (Anteil lang > 5 % oder Mittel/Median > 1,15):', len(A)); p(A.round({'median': 0, 'mittel': 0, 'anteil_lang': 1, 'mm': 2, 'mm_trig': 2}).to_string(index=False))
p(); p('Uebrige: groesster Anteil lang %.1f %%, groesstes Mittel/Median %.2f' % (R.drop(A.index).anteil_lang.max(), R.drop(A.index).mm.max()))
p(R.drop(A.index).groupby(['messung', 'format']).agg(laeufe=('n', 'size'), anteil_max=('anteil_lang', 'max'), mm_max=('mm', 'max')).round(2).to_string())
open(os.path.join(E, 'analyse_laeufe_gestoert_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
