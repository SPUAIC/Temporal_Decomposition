#!/usr/bin/env python3
"""Angaben zum Lesepfad der Zustandsabfragen aus den Ergebnisdateien:
1 Steigung der Laufzeit der Zustandsabfragen je Zelle (interne_zeiten_q_steigungen.csv: je Lauf aus Klassenmedianen von 100 Commits, Laeufe ab 800 Commits);
2 Laufzeit bei gleicher Zahl von Commits (zustandsabfragen_fenster_laeufe.csv: Median der drei Laufmediane je Zelle und Commit-Fenster), erste und letzte Werte bei SF 500 / 160k;
3 einzelne Abfragen (zustandsabfragen_einzeln_zellen.csv);
4 gelesene Datensaetze je Commit (stagekennzahlen_datensaetze.csv, Spalte b);
5 Quell-Scans und Zahl der Jobs der Zustandsabfragen (interne_zeiten_q_zellen.csv); Steigung der Scans vor und nach dem Append je Lauf aus jobklassen
  (Klassenmediane von 100 Commits, Laeufe ab 800 Commits, Filter wie in analyse_interne_zeiten2.py).
Liest nur Ergebnisdateien. Ausgabe: results/analyse_lesepfad_ausgabe.txt. Aendert nichts."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_lesepfad_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40); pd.set_option('display.max_rows', 200)
G = ['format', 'sf', 'mopt']
S = pd.read_csv(os.path.join(E, 'interne_zeiten_q_steigungen.csv'))
p('=== 1 Steigung der Laufzeit der Zustandsabfragen (ms je 1.000 Commits): Zellenwert = Median der drei Laeufe; R2 der Geraden')
z = S.groupby(G).agg(commits=('commits', 'median'), steigung=('d_Q_b', 'median'), steigung_min=('d_Q_b', 'min'), steigung_max=('d_Q_b', 'max'), r2=('d_Q_r2', 'median'), laeufe=('d_Q_b', 'size')); p(z.round(2).to_string())
for f, g in z.groupby(level=0): p('%s: Zellenmediane %.2f bis %.2f ms je 1.000 Commits | R2 (Median je Zelle) %.2f bis %.2f | Zellen %d' % (f, g.steigung.min(), g.steigung.max(), g.r2.min(), g.r2.max(), len(g)))
T = pd.read_csv(os.path.join(E, 'zustandsabfragen_fenster_laeufe.csv'))
p('\n=== 2 Laufzeit bei gleicher Zahl von Commits (ms): Spanne der Zellenmediane je Commit-Fenster')
for (fen, f), g in T.groupby(['fenster', 'format'], sort=False): p('  %-10s %-8s Zellen %2d | %6.1f bis %6.1f | (max - min) / min %.1f %%' % (fen, f, len(g), g['median'].min(), g['median'].max(), 100 * (g['median'].max() - g['median'].min()) / g['median'].min()))
p('  SF 500 / 160k, erstes und letztes Fenster:'); p(T[(T.sf == 500) & (T.mopt == 160000) & T.fenster.isin(['1-50', '8500-8999'])][['format', 'fenster', 'median', 'min', 'max']].to_string(index=False))
Q = pd.read_csv(os.path.join(E, 'zustandsabfragen_einzeln_zellen.csv'))
p('\n=== 3 Einzelne Abfragen, SF 500: Median der ersten und der letzten 100 Commits (ms), Steigung (ms je 1.000 Commits)'); p(Q.to_string(index=False))
X = pd.read_csv(os.path.join(E, 'stagekennzahlen_datensaetze.csv')); X = X[X.messung == 'mit']
p('\n=== 4 Gelesene Datensaetze je Commit (Steigung b der Geraden Datensaetze gegen Commits), Laeufe mit interner Messung')
p(X.groupby(['format', 'was']).agg(laeufe=('b', 'size'), b_min=('b', 'min'), b_median=('b', 'median'), b_max=('b', 'max'), r2_min=('r2', 'min')).round(4).to_string())
C = pd.read_csv(os.path.join(E, 'interne_zeiten_q_zellen.csv'))
p('\n=== 5 Quell-Scans (Zellenmediane, ms) und Jobs der Zustandsabfragen je Micro-Batch')
p(C[G + ['d_S_pre', 'd_S_post', 'n_Q']].to_string(index=False)); k = C[C.mopt == 160000]
p('bei 160k: Scan vor dem Append %.0f bis %.0f ms | Scans nach dem Append %.0f bis %.0f ms' % (k.d_S_pre.min(), k.d_S_pre.max(), k.d_S_post.min(), k.d_S_post.max()))
L = pd.read_csv(os.path.join(E, 'laeufe.csv')); R = []
for _, r in L[L.messung == 'mit'].iterrows():
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'd_S_pre', 'd_S_post']); j = j[(j.batch > 0) & (j.rc > 0.6 * int(r['mopt']))]
    if j.batch.max() < 800: continue
    o = dict(format=r['format'], sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), commits=int(j.batch.max()))
    for y in ('d_S_pre', 'd_S_post'):
        c = j.assign(k=j.batch // 100 * 100 + 50).groupby('k')[y].median(); o[y + '_b'] = np.polyfit(c.index, c.values, 1)[0] * 1000; o[y + '_erste'] = c.iloc[0]; o[y + '_letzte'] = c.iloc[-1]
    R.append(o)
R = pd.DataFrame(R); p('Steigung der Scans je Zelle (Median der drei Laeufe, ms je 1.000 Commits), erste und letzte Klasse (ms):')
p(R.groupby(G)[['commits', 'd_S_pre_b', 'd_S_pre_erste', 'd_S_pre_letzte', 'd_S_post_b', 'd_S_post_erste', 'd_S_post_letzte']].median().round(1).to_string())
p('groesste Steigung eines Laufs: Scan vor dem Append %.1f, Scans nach dem Append %.1f ms je 1.000 Commits' % (R.d_S_pre_b.max(), R.d_S_post_b.max()))
out.close()
