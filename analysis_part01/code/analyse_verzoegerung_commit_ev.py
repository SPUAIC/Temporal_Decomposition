#!/usr/bin/env python3
"""Fassung mit Ankern aus dem Event Log in allen Laeufen (Weg a, 6.12.2026): erzeugt aus analyse_verzoegerung_commit.py durch Ersetzen des Einlesens (daten_ev.lade) und der Ausgabenamen (Endung _ev). Rechnung unveraendert.
Frage: Tritt die Verzoegerung von rund 0,4 s auch in der Zeit nach dem physischen Write auf (Commit im Driver)?
Je Micro-Batch: Ueberschuss = postWrite minus gleitender Median (101 Batches) desselben Laufs; bei Delta nur Positionen 1 bis 8.
Quelle: results/jobklassen (alle 96 Laeufe). Schreibt results/verzoegerung_commit_laeufe.csv und ..._fenster.csv. Stand 5.12.2026."""
import os, re, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
import daten_ev as EV
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 400)
E = L.ERGEBNISSE; D = []
for r in L.laeufe():
    f = os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz')
    if not os.path.exists(f): print('fehlt', r['kennung']); continue
    d = EV.lade(r, usecols=['batch', 'rc', 'postWrite', 'w_max', 'w_med']); d = d[(d.batch > 0) & (d.rc > 0.6 * int(r['mopt']))].sort_values('batch')
    if r['format'] == 'delta': d = d[~(d.batch % 10).isin([9, 0])]
    d['basis'] = d.postWrite.rolling(101, center=True, min_periods=21).median(); d['ueber'] = d.postWrite - d.basis
    m = re.search(r'_(\d{8})_\d{6}Z', r['kennung']); d['format'] = r['format']; d['messung'] = r['messung']; d['sf'] = int(r['sf']); d['mopt'] = int(r['mopt']); d['rep'] = int(r['rep']); d['datum'] = m.group(1) if m else ''
    d['schreib_verz'] = (d.w_max - d.w_med) > 250; D.append(d)
D = pd.concat(D); D['q'] = (D.ueber >= 300) & (D.ueber <= 500); D['lang'] = D.ueber > 500
print('Batches', len(D), '| Laeufe', D.groupby(['format', 'messung', 'sf', 'mopt', 'rep']).ngroups)
print('\n=== 1 Verteilung des Ueberschusses (Klassen von 25 ms), Anteil der Batches in Promille, je Format und Messung')
kl = list(range(50, 801, 25)); H = {}
for (f, m), g in D.groupby(['format', 'messung']):
    h = np.histogram(g.ueber.dropna(), bins=kl)[0] / len(g) * 1000; H[(f, m)] = h
print(pd.DataFrame(H, index=['%d-%d' % (a, a + 25) for a in kl[:-1]]).round(2).to_string())
print('\n=== 2 Batches mit Ueberschuss 300 bis 500 ms: Anzahl, Anteil, Median und 10./90. Perzentil des Ueberschusses')
Z = D.groupby(['format', 'messung']).apply(lambda g: pd.Series(dict(batches=len(g), n_q=int(g.q.sum()), anteil_pct=100 * g.q.mean(), median=g.ueber[g.q].median(), p10=g.ueber[g.q].quantile(.1), p90=g.ueber[g.q].quantile(.9), n_lang=int(g.lang.sum()), anteil_lang_pct=100 * g.lang.mean(), n_200_300=int(((g.ueber >= 200) & (g.ueber < 300)).sum()), n_500_600=int(((g.ueber > 500) & (g.ueber <= 600)).sum()))))
print(Z.round(2).to_string())
print('\n=== 3 Anteil (%) je Commit-Fenster, je Format und Messung (alle Zellen, die das Fenster erreichen)')
fen = [(1, 100), (101, 500), (501, 1000), (1001, 2000), (2001, 4500), (4501, 9000)]; R = []
for (f, m), g in D.groupby(['format', 'messung']):
    for a, b in fen:
        x = g[(g.batch >= a) & (g.batch <= b)]
        if len(x): R.append(dict(format=f, messung=m, fenster='%d-%d' % (a, b), batches=len(x), anteil_q_pct=100 * x.q.mean(), anteil_schreib_pct=100 * x.schreib_verz.mean()))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'verzoegerung_commit_fenster_ev.csv'), index=False); print(R.round(2).to_string(index=False))
print('\n=== 4 Zusammentreffen mit verzoegerter Schreib-Task im selben Micro-Batch: Anteil q (%) mit und ohne')
print(D.groupby(['format', 'messung', 'schreib_verz']).q.agg(['size', 'mean']).assign(mean=lambda x: 100 * x['mean']).round(2).to_string())
print('\n=== 5 Je Lauf (SF 500, 160k): Anteil q je Fenster, Median und Mittel der Zeit nach dem Write am Anfang und am Ende')
for (f, m, rep), g in D[(D.sf == 500) & (D.mopt == 160000)].groupby(['format', 'messung', 'rep']):
    a = g[g.batch <= 500]; e = g[g.batch > g.batch.max() - 500]; ok = lambda x: x[~x.lang]
    print(f, m, rep, g.datum.iloc[0], '| q %% Anfang %.1f Ende %.1f | Median %.0f -> %.0f | Mittel ohne lange %.0f -> %.0f | Mittel alle %.0f -> %.0f' % (100 * a.q.mean(), 100 * e.q.mean(), a.postWrite.median(), e.postWrite.median(), ok(a).postWrite.mean(), ok(e).postWrite.mean(), a.postWrite.mean(), e.postWrite.mean()))
LA = D.groupby(['format', 'messung', 'sf', 'mopt', 'rep', 'datum']).agg(batches=('q', 'size'), anteil_q_pct=('q', lambda x: 100 * x.mean()), anteil_schreib_pct=('schreib_verz', lambda x: 100 * x.mean())).reset_index(); LA.to_csv(os.path.join(E, 'verzoegerung_commit_laeufe_ev.csv'), index=False)
print('\n=== 6 Je Lauf: Anteil q (%), Iceberg, nach Datum'); print(LA[LA.format == 'iceberg'].sort_values('datum').round(2).to_string(index=False))
print('\n=== 7 Iceberg, Laeufe mit Anteil q ab 3 %: Anteil q je Drittel des Laufs und Zusammentreffen im selben Micro-Batch')
I = D[D.format == 'iceberg']
for (m, sf, mo, rep), g in I.groupby(['messung', 'sf', 'mopt', 'rep']):
    if g.q.mean() < 0.03: continue
    n = len(g); t = [g.iloc[:n // 3], g.iloc[n // 3:2 * n // 3], g.iloc[2 * n // 3:]]
    print(m, sf, mo, rep, '| n', n, '| q %% je Drittel: %.1f / %.1f / %.1f' % tuple(100 * x.q.mean() for x in t), '| P(q | Schreib-Task verzoegert) %.1f  P(q | nicht) %.1f' % (100 * g.q[g.schreib_verz].mean(), 100 * g.q[~g.schreib_verz].mean()))
g = I[I.messung == 'mit']; hoch = g.groupby(['sf', 'mopt', 'rep']).q.mean(); hl = hoch[hoch >= 0.10].index; x = g.set_index(['sf', 'mopt', 'rep'])
print('    Iceberg mit Messung: Laeufe mit Anteil ab 10 %:', list(hl), '| q-Batches dort', int(x.loc[hl].q.sum()), 'von', int(g.q.sum()))
print('\n=== 8 SF 500, 160k, Iceberg: Steigung der Zeit nach dem Write (ms je 1000 Commits) auf Klassenmedianen und auf Klassenmitteln (ohne Ueberschuss > 500 ms)')
for (m, rep), h in I[(I.sf == 500) & (I.mopt == 160000)].groupby(['messung', 'rep']):
    h = h[~(h.ueber > 500)]; k = h.groupby(h.batch // 100 * 100).postWrite.agg(['median', 'mean'])
    print('   ', m, rep, 'Median %.1f | Mittel %.1f' % (np.polyfit(k.index, k['median'], 1)[0] * 1000, np.polyfit(k.index, k['mean'], 1)[0] * 1000))
