#!/usr/bin/env python3
"""Anmerkung unter Tabelle 4: Zelle Iceberg, SF 200, 160k, mit interner Messung. Median des Appends gegen die Summe der Mediane der
drei Intervalle; Anteil der Micro-Batches mit einer verzoegerten Schreib-Task (langsamste Task der Write-Stage mehr als 250 ms ueber der
mittleren; Abschnitt 3.5), mit einer Verzoegerung im Commit (Zeit nach dem Write 300 bis 500 ms ueber ihrem gleitenden Median von 101
Micro-Batches; Regel aus analyse_verzoegerung_commit_ev.py, Abschnitt 4.3.3) und mit einem laengeren Commit (mehr als 500 ms darueber).
Zum Vergleich alle zwoelf Iceberg-Laeufe mit interner Messung bei 160k.
Abschnitt 4.3.2: Delta, SF 500, 160k, mit interner Messung, Position 9: Zeit nach dem Write in den ersten und in den letzten
1.000 Commits und Steigung der Klassenmediane.
Liest nur Ergebnisdateien (laeufe.csv, batches_mit_eventloganker). Ausgabe: results/analyse_zelle_iceberg_sf200_ausgabe.txt. Aendert nichts."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_zelle_iceberg_sf200_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40); pd.set_option('display.max_rows', 200)
L = pd.read_csv(os.path.join(E, 'laeufe.csv'))
def lade(r, spalten):
    d = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker', r['kennung'] + '.csv'), usecols=spalten); d['rows'] = d['rows'] / 6.0
    return d[(d.b > 0) & (d.rows > 0.6 * int(r['mopt']))].sort_values('b')

p('=== C3: Iceberg, 160k, mit interner Messung, je Lauf: Mediane (ms) und Anteile der Micro-Batches (Prozent)')
Z = []; G = {}
for _, r in L[(L.format == 'iceberg') & (L.messung == 'mit') & (L.mopt == 160000)].sort_values(['sf', 'rep']).iterrows():
    d = lade(r, ['b', 'rows', 'append', 'preWrite', 'physWrite', 'postWrite', 'maxw', 'medw'])
    ue = d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()
    w = (d.maxw - d.medw) > 250; q = (ue >= 300) & (ue <= 500); lang = ue > 500; G[(int(r['sf']), int(r['rep']))] = (d, w | q | lang)
    Z.append(dict(sf=int(r['sf']), rep=int(r['rep']), n=len(d), append=d['append'].median(), pre=d.preWrite.median(), phys=d.physWrite.median(), post=d.postWrite.median(),
                  summe_intervalle=d.preWrite.median() + d.physWrite.median() + d.postWrite.median(), schreibtask_verz=100 * w.mean(), commit_300_500=100 * q.mean(),
                  commit_ueber_500=100 * lang.mean(), schreibtask_oder_commit_300_500=100 * (w | q).mean(), schreibtask_oder_commit_ab_300=100 * (w | q | lang).mean(), beide=100 * (w & q).mean()))
Z = pd.DataFrame(Z); p(Z.round(1).to_string(index=False))
p('\n=== C3: Zellen (Median der drei Laufmediane, ms)')
C = Z.groupby('sf')[['append', 'pre', 'phys', 'post']].median(); C['summe_intervalle'] = C.pre + C.phys + C.post; p(C.round(1).to_string())
x = Z[Z.sf == 200]
p('\nZelle SF 200: Append %.0f ms gegen %.0f + %.0f + %.0f = %.0f ms' % (C.loc[200, 'append'], C.loc[200, 'pre'], C.loc[200, 'phys'], C.loc[200, 'post'], C.loc[200, 'summe_intervalle']))
p('Zelle SF 200, Spanne der drei Laeufe: verzoegerte Schreib-Task %.1f bis %.1f %% | Verzoegerung im Commit (300 bis 500 ms) %.1f bis %.1f %% | laengerer Commit (ueber 500 ms) %.1f bis %.1f %%' % (x.schreibtask_verz.min(), x.schreibtask_verz.max(), x.commit_300_500.min(), x.commit_300_500.max(), x.commit_ueber_500.min(), x.commit_ueber_500.max()))
p('Zelle SF 200, Spanne der drei Laeufe: Schreib-Task oder Commit (300 bis 500 ms) %.1f bis %.1f %% | Schreib-Task oder Commit (ab 300 ms) %.1f bis %.1f %%' % (x.schreibtask_oder_commit_300_500.min(), x.schreibtask_oder_commit_300_500.max(), x.schreibtask_oder_commit_ab_300.min(), x.schreibtask_oder_commit_ab_300.max()))
for rep in (1, 2, 3):
    d, v = G[(200, rep)]; p('   Lauf %d: Median des Appends ohne Verzoegerung %.0f ms (n = %d), mit Verzoegerung im Write oder im Commit %.0f ms (n = %d)' % (rep, d['append'][~v].median(), int((~v).sum()), d['append'][v].median(), int(v.sum())))

p('\n=== C10: Delta, SF 500, 160k, mit interner Messung, Position 9: Zeit nach dem Write (ms)')
D = []
for _, r in L[(L.format == 'delta') & (L.messung == 'mit') & (L.mopt == 160000) & (L.sf == 500)].sort_values('rep').iterrows():
    d = lade(r, ['b', 'rows', 'postWrite']); d['rep'] = int(r['rep']); D.append(d)
D = pd.concat(D); p9 = D[D.b % 10 == 9]
for w in (1000, 100):
    m = p9.groupby(p9.b // w * w).postWrite.median(); xs = (m.index + w / 2) / 1000.0; st, ac = np.polyfit(xs, m.values, 1)
    p('Klassen von %d Commits: %d Klassen | erste %.0f ms, letzte %.0f ms | Anpassung %.1f ms je 1.000 Commits, Achsenabschnitt %.0f ms, R2 %.3f' % (w, len(m), m.iloc[0], m.iloc[-1], st, ac, np.corrcoef(xs, m.values)[0, 1] ** 2))
p('Median in den ersten 1.000 Commits %.0f ms, in den letzten 1.000 Commits (ab 8.000) %.0f ms' % (p9[p9.b < 1000].postWrite.median(), p9[p9.b >= 8000].postWrite.median()))
for rep, g in p9.groupby('rep'): p('   Lauf %d: erste 1.000 Commits %.0f ms, letzte 1.000 Commits %.0f ms' % (rep, g[g.b < 1000].postWrite.median(), g[g.b >= 8000].postWrite.median()))
out.close()
