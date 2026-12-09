# RQ1 fuer die Laeufe ohne Messung (6.12.2026): Abhaengigkeit von der Zahl der Datensaetze auf den Commits 1 bis 55,
# wie Tabelle 5 (dort: 72 Laeufe mit Messung, Zeitstempel im Prozess), hier: 18 Referenzlaeufe bei SF 50, Anker aus dem Event Log.
# Zweck: Pruefen, ob der feste Teil des Appends (Antwort auf RQ1: rund 0,4 s und 1,4 s) auch ohne Messung gilt.
import os, re, glob, sys
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(H, '..', 'results')
I = ['append', 'preWrite', 'physWrite', 'postWrite']
R = []
for f in sorted(glob.glob(os.path.join(E, 'batches_ohne', '*.csv'))):
    m = re.search(r'_(delta|iceberg)\d+_nometrics_r(\d+)_store_sales_sf(\d+)_mopt(\d+)_', os.path.basename(f)); assert m, f
    fmt, rep, sf, mopt = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4))
    d = pd.read_csv(f)
    d = d[(d.b >= 1) & (d.rows >= 0.6 * mopt)]                 # ohne ersten Micro-Batch, ohne Rest am Laufende
    e = d[d.b <= 55]
    verz = (e.maxw - e.medw) > 250                              # verzoegerte Schreib-Task (Definition aus 3.5)
    R.append(dict(format=fmt, sf=sf, mopt=mopt, rep=rep, n=len(e), rc=e.rows.median(), anteil_verz=verz.mean(),
                  **e[I].median().to_dict(), **{k + '_ohne_verz': v for k, v in e[~verz][I].median().to_dict().items()}))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'rq1_ohne_laeufe_commits_1_55.csv'), index=False)
out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
p('Laeufe ohne Messung, Commits 1 bis 55, Anker aus dem Event Log; Median je Lauf'); p(R.round(1).to_string(index=False)); p()
S = R[R.sf == 50]
for suf, name in (('', 'alle Micro-Batches'), ('_ohne_verz', 'ohne Micro-Batches mit verzoegerter Schreib-Task')):
    p('==', name, '(SF 50, drei Zellen je Format; Zellwert = Median der drei Laeufe)')
    for fmt in ('iceberg', 'delta'):
        Z = S[S.format == fmt].groupby('mopt')[[i + suf for i in I]].median()
        p(fmt, 'Zellwerte:'); p(Z.round(0).to_string())
        for i in I:
            y = Z[i + suf].values; x = Z.index.values.astype(float)
            b, a = np.polyfit(x, y, 1)
            reps = []
            for r in (1, 2, 3):
                q = S[(S.format == fmt) & (S.rep == r)].sort_values('mopt'); bb, aa = np.polyfit(q.mopt.values.astype(float), q[i + suf].values, 1); reps.append((aa, bb * 1000))
            p('   %-10s a = %6.0f ms (je Wiederholung %s), b = %.3f us/rec (%s)' % (i, a, ', '.join('%.0f' % t[0] for t in reps), b * 1000, ', '.join('%.2f' % t[1] for t in reps)))
    p()
p('Zum Vergleich Tabelle 5 (mit Messung, Zeitstempel im Prozess, zwoelf Zellen): Iceberg Tappend a = 431 ms, b = 1.27; Delta a = 1,411 ms, b = 1.63;')
p('Tphys: 209 + 1.27 (Iceberg), 350 + 1.53 (Delta). Tcall (Beginn des Appends im Event Log spaeter): 27 bis 34 ms (Iceberg), 35 bis 45 ms (Delta).')
open(os.path.join(E, 'analyse_rq1_ohne_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
