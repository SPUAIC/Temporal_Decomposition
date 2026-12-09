#!/usr/bin/env python3
"""Fassung mit Ankern aus dem Event Log in allen Laeufen (Weg a, 6.12.2026): erzeugt aus analyse_rq2.py durch Ersetzen des Einlesens (daten_ev.lade) und der Ausgabenamen (Endung _ev). Rechnung unveraendert.
RQ2: Abhaengigkeit der Abschnitte des Appends vom Tabellenzustand (Zahl der bisherigen Commits = Batch-Nummer), periodische Anteile,
Wirkung des Skalierungsfaktors ueber die Commit-Zahl hinaus. Laeufe mit interner Messung (72).
1) Anpassung y = a + b * Commits je Format, MOPT und Abschnitt: (i) SF 500 (laengste Laeufe), (ii) alle SF; auf Klassenmedianen. Delta ohne Zyklus-Batches.
2) Deckung: Median in gemeinsamen Commit-Fenstern je SF.
3) Zyklus: Lage im Zehnerzyklus (Commit mod 10) fuer beide Formate; Iceberg zusaetzlich mod 100. Wachstum des Zyklus-Batches mit dem Zustand.
4) Kontrolle: Zellenmedian vor dem Write (Delta) aus der Anpassung vorhergesagt gegen beobachtet.
Schreibt results/rq2_*.csv und abbildungen/rq2_*.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import laufliste as L
import daten_ev as EV
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.ERGEBNISSE; AB = os.path.join(E, 'abbildungen')
Y = ['append', 'preWrite', 'physWrite', 'postWrite', 'd_A_v', 'd_A_n', 'D_app']; D = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    d = EV.lade(r, usecols=['format', 'sf', 'mopt', 'rep', 'batch', 'rc', 'n_A_v', 'n_A_n'] + Y); D.append(d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])])
D = pd.concat(D, ignore_index=True); D['pos'] = D.batch % 10; D['zyk'] = (D.format == 'delta') & (D.n_A_n >= 3); W = {160000: 100, 640000: 25, 2560000: 10}
print('Batches', len(D), '| Delta Zyklus-Batches (3 Jobs nach dem Write):', int(D.zyk.sum()), '| davon pos==9:', int((D.zyk & (D.pos == 9)).sum()), '| pos==9 ohne Zyklus:', int(((D.format == 'delta') & (D.pos == 9) & ~D.zyk).sum()))
def fit(d, y, w):
    b = d.assign(k=(d.batch // w) * w + w / 2).groupby('k')[y].median(); b = b[d.assign(k=(d.batch // w) * w + w / 2).groupby('k')[y].size() >= 0.8 * w]
    if len(b) < 4: return [np.nan] * 6
    s, a = np.polyfit(b.index, b.values, 1); r2 = np.corrcoef(b.index, b.values)[0, 1] ** 2 if b.values.std() > 0 else np.nan
    return a, s * 1000, r2, len(b), b.iloc[0], b.iloc[-1]
F = []
for (f, mo), g in D[~D.zyk].groupby(['format', 'mopt']):
    for sel, h in [('SF 500', g[g.sf == 500]), ('alle SF', g)]:
        for y in Y:
            a, s, r2, n, v0, v1 = fit(h, y, W[mo]); F.append(dict(format=f, mopt=mo, auswahl=sel, abschnitt=y, a_ms=a, b_ms_je_1000=s, r2=r2, klassen=n, commits_max=int(h.batch.max()), erste_klasse_ms=v0, letzte_klasse_ms=v1, verh=v1 / v0 if v0 else np.nan))
F = pd.DataFrame(F); F.to_csv(os.path.join(E, 'rq2_zustand_fit_ev.csv'), index=False)
print('\n=== 1 Anpassung y = a + b * Commits (b in ms je 1000 Commits), Klassenmediane, Klassenbreite 100/25/10; erste und letzte Klasse')
for sel in ['SF 500', 'alle SF']:
    print('--', sel); print(F[(F.auswahl == sel) & F.abschnitt.isin(['append', 'preWrite', 'physWrite', 'postWrite', 'd_A_v', 'D_app'])].drop(columns='auswahl').round(2).to_string(index=False))
# je Lauf: Steigung (Kontrolle der Streuung zwischen Laeufen)
S = []
for (f, mo, sf, rep), g in D[~D.zyk].groupby(['format', 'mopt', 'sf', 'rep']):
    for y in ['preWrite', 'physWrite', 'postWrite']: S.append(dict(format=f, mopt=mo, sf=sf, rep=rep, abschnitt=y, b=fit(g, y, W[mo])[1]))
S = pd.DataFrame(S); S.to_csv(os.path.join(E, 'rq2_steigung_laeufe_ev.csv'), index=False)
print('\n=== 1b Steigung je Lauf (ms je 1000 Commits): Median und Spanne der drei Laeufe je Zelle, 160k und 640k')
print(S[S.mopt < 2e6].groupby(['format', 'abschnitt', 'mopt', 'sf']).b.agg(['median', 'min', 'max']).round(1).unstack('sf').to_string())
# 2 Deckung
FE = {160000: [(1, 55), (100, 800), (1000, 1700), (2000, 3500), (5000, 8900)], 640000: [(1, 55), (60, 220), (250, 440), (500, 890), (1300, 2240)], 2560000: [(1, 55), (60, 110), (120, 220), (300, 560)]}; DK = []
for (f, mo), g in D[~D.zyk].groupby(['format', 'mopt']):
    for lo, hi in FE[mo]:
        h = g[(g.batch >= lo) & (g.batch <= hi)]; n = h.groupby('sf').batch.max()
        for y in ['preWrite', 'physWrite', 'postWrite']:
            m = h.groupby(['sf', 'rep'])[y].median().groupby('sf').median(); m = m[n[m.index] >= hi * 0.98]
            if len(m): DK.append(dict(format=f, mopt=mo, fenster='%d-%d' % (lo, hi), abschnitt=y, **{'sf%d' % k: v for k, v in m.items()}, n_sf=len(m), spanne_rel=(m.max() - m.min()) / m.median() if len(m) > 1 else np.nan))
DK = pd.DataFrame(DK); DK.to_csv(os.path.join(E, 'rq2_deckung_sf_ev.csv'), index=False)
print('\n=== 2 Deckung: Median (der drei Laufmediane) im Commit-Fenster je SF, ms; spanne_rel = (max-min)/Median ueber SF'); print(DK.round(3).to_string(index=False))
# 3 Zyklus
Z = D.groupby(['format', 'mopt', 'sf', 'pos'])[['preWrite', 'physWrite', 'postWrite', 'd_A_v', 'd_A_n', 'append']].median(); Z.to_csv(os.path.join(E, 'rq2_zyklus_position_ev.csv'))
print('\n=== 3 Lage im Zehnerzyklus: Median ueber SF der Positionsmediane, ms')
for y in ['preWrite', 'physWrite', 'postWrite', 'append']: print(y); print(Z[y].groupby(level=[0, 1, 3]).median().unstack('pos').round(0).to_string())
zz = []
for (f, mo, sf), g in D.groupby(['format', 'mopt', 'sf']):
    o = g[g.pos.between(1, 8)]; row = dict(format=f, mopt=mo, sf=sf)
    for y in ['preWrite', 'physWrite', 'postWrite', 'append']: row.update({y + '_p9': g[g.pos == 9][y].median(), y + '_p0': g[g.pos == 0][y].median(), y + '_sonst': o[y].median()})
    row['jobs_nach_p9'] = g[g.pos == 9].n_A_n.median(); row['jobs_nach_sonst'] = o.n_A_n.median(); row['jobs_vor_p0'] = g[g.pos == 0].n_A_v.median(); row['jobs_vor_sonst'] = o.n_A_v.median()
    row['append_mittel'] = g.append.mean(); row['append_mittel_ohne_p9'] = g[g.pos != 9].append.mean(); zz.append(row)
zz = pd.DataFrame(zz); zz.to_csv(os.path.join(E, 'rq2_zyklus_zellen_ev.csv'), index=False)
print('\n=== 3b je Zelle: Position 9, Position 0, Positionen 1-8'); print(zz.round(1).to_string(index=False))
print('\n=== 3c Zyklus-Batch (pos 9, Delta): postWrite gegen Commits, Anpassung auf Klassenmedianen')
for mo, g in D[(D.format == 'delta') & (D.pos == 9)].groupby('mopt'):
    for sel, h in [('SF 500', g[g.sf == 500]), ('alle SF', g)]:
        w = W[mo] * 10; b = h.assign(k=(h.batch // w) * w + w / 2).groupby('k')[['postWrite', 'd_A_n']].median()
        for y in ['postWrite', 'd_A_n']:
            s, a = np.polyfit(b.index, b[y].values, 1); print('%8d %-8s %-9s a %.0f ms  b %.1f ms je 1000 Commits  R2 %.2f  erste %.0f letzte %.0f (Klassen %d)' % (mo, sel, y, a, s * 1000, np.corrcoef(b.index, b[y].values)[0, 1] ** 2, b[y].iloc[0], b[y].iloc[-1], len(b)))
print('\n=== 3d Iceberg: postWrite nach Commit mod 100 (Zehnerklassen), Spanne der Klassenmediane je Zelle in ms')
x = D[D.format == 'iceberg'].assign(p=lambda d: (d.batch % 100) // 10); q = x[x.mopt < 2e6].groupby(['mopt', 'sf', 'p']).postWrite.median().unstack('p'); print((q.max(axis=1) - q.min(axis=1)).round(1).unstack('sf').to_string())
q = Z.loc['iceberg'].postWrite.unstack('pos'); print('    Iceberg mod 10: Spanne der Positionsmediane je Zelle, ms'); print((q.max(axis=1) - q.min(axis=1)).round(1).unstack('sf').to_string())
# 4 Kontrolle Delta preWrite: Vorhersage des Zellenmedians aus der Anpassung (SF 500) am mittleren Commit
print('\n=== 4 Zellenmedian vorhergesagt (a + b * Median der Commit-Nummer, Anpassung SF 500) gegen beobachtet')
R = D.groupby(['format', 'mopt', 'sf', 'rep']).agg(preWrite=('preWrite', 'median'), postWrite=('postWrite', 'median'), cm=('batch', 'median'), n=('batch', 'max')).groupby(level=[0, 1, 2]).median(); V = []
for (f, y) in [('delta', 'preWrite'), ('iceberg', 'postWrite')]:
    for (mo, sf), r in R.loc[f].iterrows():
        p = F[(F.format == f) & (F.mopt == mo) & (F.auswahl == 'SF 500') & (F.abschnitt == y)].iloc[0]; V.append(dict(format=f, abschnitt=y, mopt=mo, sf=sf, commits=r.n, beobachtet=r[y], vorhergesagt=p.a_ms + p.b_ms_je_1000 * r.cm / 1000))
V = pd.DataFrame(V); V['abw_rel'] = V.vorhergesagt / V.beobachtet - 1; V.to_csv(os.path.join(E, 'rq2_vorhersage_zellen_ev.csv'), index=False); print(V.round(3).to_string(index=False))
# Abbildung 3: Zustand, Deckung ueber SF (160k)
ls = {50: (0, (1, 1)), 100: (0, (4, 2)), 200: (0, (6, 2, 1, 2)), 500: 'solid'}; fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0))
for i, (f, y, t) in enumerate([('delta', 'preWrite', 'Delta Lake: time before the physical write'), ('iceberg', 'postWrite', 'Iceberg: time after the physical write')]):
    g = D[(D.format == f) & (D.mopt == 160000) & ~D.zyk]
    for sf in [500, 200, 100, 50]:
        b = g[g.sf == sf].assign(k=(g.batch // 100) * 100 + 50).groupby('k')[y].median(); ax[i].plot(b.index, b.values, color='black', linestyle=ls[sf], linewidth=1.0 if sf < 500 else 0.8, label='SF %d' % sf)
    ax[i].set_title(t, fontsize=9); ax[i].set_xlabel('commits on the target table', fontsize=9); ax[i].set_ylabel('time (ms)', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(linewidth=0.3); ax[i].set_ylim(bottom=0)
ax[0].legend(fontsize=8, frameon=False); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq2_zustand_commits_ev.png'), dpi=300); plt.close(fig)
# Abbildung 4: Zyklus
fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); lab = {160000: '160k', 640000: '640k', 2560000: '2.56M'}; col = {160000: '#ffffff', 640000: '#bdbdbd', 2560000: '#525252'}
for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
    q = Z.loc[f].postWrite.groupby(level=[0, 2]).median().unstack('pos')
    for j, mo in enumerate([160000, 640000, 2560000]): ax[i].bar(np.arange(10) + (j - 1) * 0.27, q.loc[mo].values, width=0.27, color=col[mo], edgecolor='black', linewidth=0.5, label=lab[mo])
    ax[i].set_xticks(range(10)); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('commit number modulo 10', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(axis='y', linewidth=0.3)
ax[0].set_ylabel('time after the physical write (ms)', fontsize=9); ax[0].legend(fontsize=8, frameon=False, title='MOPT', title_fontsize=8); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq2_zyklus_postwrite_ev.png'), dpi=300); plt.close(fig)
# 5 Langsamste Task des Write-Jobs: Batches, in denen die langsamste der Schreib-Tasks mehr als 250 ms ueber der Median-Task liegt
T = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    d = EV.lade(r, usecols=['format', 'sf', 'mopt', 'rep', 'batch', 'rc', 'physWrite', 'w_max', 'w_med']); T.append(d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])])
T = pd.concat(T, ignore_index=True); T['ex'] = T.w_max - T.w_med; T['lang'] = T.ex > 250
print('\n=== 5 Langsamste Schreib-Task: Anteil der Batches mit langsamster Task > Median-Task + 250 ms; Median je Gruppe (ms)')
print(T.groupby(['format', 'mopt', 'lang'])[['physWrite', 'w_max', 'w_med', 'ex']].median().round(0).to_string())
a = T.groupby(['format', 'mopt', 'sf', 'rep']).lang.mean(); A5 = a.groupby(level=[0, 1, 2]).agg(anteil='median', anteil_min='min', anteil_max='max')
A5['physWrite_ohne'] = T[~T.lang].groupby(['format', 'mopt', 'sf', 'rep']).physWrite.median().groupby(level=[0, 1, 2]).median(); A5['physWrite_mit'] = T[T.lang].groupby(['format', 'mopt', 'sf', 'rep']).physWrite.median().groupby(level=[0, 1, 2]).median()
A5['physWrite_alle'] = T.groupby(['format', 'mopt', 'sf', 'rep']).physWrite.median().groupby(level=[0, 1, 2]).median(); A5['rc'] = T.groupby(['format', 'mopt', 'sf']).rc.median(); A5.to_csv(os.path.join(E, 'rq2_langsame_task_ev.csv')); print(A5.round(2).to_string())
print('    Anteil nach Commit-Fenster (160k)'); x = T[T.mopt == 160000].assign(k=lambda d: pd.cut(d.batch, [0, 55, 150, 300, 900, 1800, 3600, 9000])); print(x.groupby(['format', 'sf', 'k'], observed=True).lang.mean().round(2).unstack().to_string())
print('    Anpassung phys. Write gegen Datensaetze ueber die 12 Zellen, nur Batches ohne langsame Task / alle Batches')
for f in ['iceberg', 'delta']:
    z = A5.loc[f]
    for c in ['physWrite_ohne', 'physWrite_alle']: b, a0 = np.polyfit(z.rc, z[c], 1); print('    %-8s %-15s a %.0f ms  b %.2f µs je Datensatz  R2 %.3f' % (f, c, a0, b * 1000, np.corrcoef(z.rc, z[c])[0, 1] ** 2))
