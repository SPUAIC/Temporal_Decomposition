# Wie analyse_laeufe_gestoert.py, aber im Iceberg-Kontext zusaetzlich ohne die Commits mit Zusammenfuehrung der Manifeste (6.12.2026).
# Diese werden ueber die Position erkannt: Restklasse modulo 99 (ersatzweise 100) mit dem groessten Median von T_postWrite,
# wenn dieser ueber dem Dreifachen des Laufmedians liegt. Zweck: Der Satz in 5.4 sagt "outside the recurring commits";
# geprueft wird, dass die Zahl der Laeufe (31 von 96) mit und ohne diese Commits dieselbe ist.
import os, pandas as pd, numpy as np
import laufliste as L
E = L.ERGEBNISSE; R = []
for r in L.laeufe():
    f = os.path.join(E, 'batches_mit_eventloganker' if r['messung'] == 'mit' else 'batches_ohne', r['kennung'] + '.csv')
    d = pd.read_csv(f, usecols=['b', 'rows', 'append', 'postWrite']); mo = int(r['mopt'])
    if r['messung'] == 'mit': d['rows'] = d['rows'] / 6.0
    d = d[(d.b > 0) & (d.rows > 0.6 * mo)].sort_values('b'); info = ''
    if r['format'] == 'delta': x = d[~(d.b % 10).isin([9, 0])]
    else:
        x = d
        for per in (99, 100):
            g = d.groupby(d.b % per).postWrite.median()
            if len(d) > 2 * per and g.max() > 3 * d.postWrite.median():
                rest = g.idxmax(); x = d[d.b % per != rest]; info = '%d:%d' % (per, rest); break
    med = x.append.median()
    R.append(dict(format=r['format'], messung=r['messung'], sf=int(r['sf']), mopt=mo, rep=int(r['rep']), n=len(d), n_ausgenommen=len(d) - len(x), merge_position=info,
                  anteil_lang=(x.append > 2 * med).mean() * 100, mm=x.append.mean() / med))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'laeufe_gestoert_ohne_merge.csv'), index=False)
A = (R.anteil_lang > 5) | (R.mm > 1.15); alt = pd.read_csv(os.path.join(E, 'laeufe_gestoert.csv'))
m = R.merge(alt, on=['format', 'messung', 'sf', 'mopt', 'rep'], suffixes=('', '_alle'))
u = int((((m.anteil_lang > 5) | (m.mm > 1.15)) != ((m.anteil_lang_alle > 5) | (m.mm_alle > 1.15))).sum())
s = ['Auffaellig (Anteil > 5 %% oder Mittel/Median > 1,15), Iceberg ohne Commits mit Zusammenfuehrung: %d von %d Laeufen %s' % (A.sum(), len(R), R[A].groupby(['messung', 'format']).size().to_dict()),
     'Laeufe mit anderer Einstufung als in laeufe_gestoert.csv: %d' % u,
     'Iceberg-Laeufe, in denen die Position der Zusammenfuehrung erkannt wurde: %d von %d' % ((R[R.format == 'iceberg'].merge_position != '').sum(), (R.format == 'iceberg').sum())]
print('\n'.join(s)); open(os.path.join(E, 'analyse_laeufe_gestoert_ohne_merge_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(s) + '\n')
