#!/usr/bin/env python3
"""RQ3 und RQ2 ueber 9.000 Commits: Delta Lake, SF 500, MOPT 160k, je drei Laeufe mit und ohne interne Messung, beide Gruppen mit Ankern aus dem Event Log
(ohne: batches_ohne; mit: batches_mit_eventloganker). Zellenwert = Median der drei Laufmediane; Spanne = Minimum und Maximum der drei Laeufe.
1) Abschnitte des Appends je Commit-Fenster (gleicher Tabellenzustand), mit/ohne, Verhaeltnis.  2) Steigungen je Lauf.  3) Zehnerzyklus (Position 9 und 0).
4) Verlauf des Unterschieds mit minus ohne.  5) Trigger, Durchsatz und Anteil des Zyklus ohne Messung.  6) Steigung je Abschnitt des Laufs.  7) kurze Phasen mit verlaengerter Zeit vor dem Write.
Schreibt results/rq3_sf500_*.csv und abbildungen/rq3_sf500_*.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import laufliste as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 300); E = L.ERGEBNISSE; AB = os.path.join(E, 'abbildungen'); D = []
for r in [r for r in L.laeufe() if r['format'] == 'delta' and r['sf'] == 500 and r['mopt'] == 160000]:
    d = pd.read_csv(os.path.join(E, 'batches_ohne' if r['messung'] == 'ohne' else 'batches_mit_eventloganker', r['kennung'] + '.csv')).rename(columns={'b': 'batch'})
    rc = d.rows / (6 if r['messung'] == 'mit' else 1); d = d[(d.batch > 0) & (rc > 0.6 * r['mopt'])].copy(); d['rc'] = rc
    d['messung'] = r['messung']; d['rep'] = r['rep']; d['pos'] = d.batch % 10; d['D_app'] = d.append - d.jobs_pre - d.jobdur - d.jobs_post; d['nichtAppend'] = d.addBatch - d.append; d['lang'] = (d.maxw - d.medw) > 250; D.append(d)
D = pd.concat(D, ignore_index=True); print('Laeufe', D.groupby(['messung', 'rep']).ngroups, '| Batches', D.groupby('messung').size().to_dict(), '| D_app negativ:', int((D.D_app < -2).sum()), '| numInputRows/Datensaetze:', D.groupby('messung').apply(lambda x: (x.rows / x.rc).median()).to_dict())
N = D[~D.pos.isin([9, 0])]; FEN = [(1, 899), (900, 2999), (3000, 5999), (6000, 8999), (1, 8999)]; Y = ['append', 'preWrite', 'physWrite', 'postWrite', 'jobs_pre', 'jobs_post', 'D_app', 'medw', 'maxw']
def zelle(x, y): m = x.groupby(['messung', 'rep'])[y].median().groupby(level=0); return m.median(), m.min(), m.max()
V = []
for lo, hi in FEN:
    x = N[(N.batch >= lo) & (N.batch <= hi)]
    for y in Y + ['physWrite_ohneVerz']:
        xx = x[~x.lang] if y == 'physWrite_ohneVerz' else x; yy = 'physWrite' if y == 'physWrite_ohneVerz' else y; me, mi, ma = zelle(xx, yy)
        V.append(dict(fenster='%d-%d' % (lo, hi), groesse=y, mit=me['mit'], ohne=me['ohne'], diff=me['mit'] - me['ohne'], verh=me['mit'] / me['ohne'] if me['ohne'] else np.nan, mit_min=mi['mit'], mit_max=ma['mit'], ohne_min=mi['ohne'], ohne_max=ma['ohne'], ueberlappt=(mi['mit'] <= ma['ohne']) and (mi['ohne'] <= ma['mit'])))
V = pd.DataFrame(V); V.to_csv(os.path.join(E, 'rq3_sf500_fenster.csv'), index=False)
print('\n=== 1 Abschnitte des Appends je Commit-Fenster, Positionen 1-8 (ms): mit, ohne, Differenz, Verhaeltnis; Spannen der drei Laeufe'); print(V.round(3).to_string(index=False))
print('    Anteil Batches mit verzoegerter Schreib-Task je Lauf:', D.groupby(['messung', 'rep']).lang.mean().round(3).to_dict())
def steig(g, y, w=100):
    c = g.assign(k=g.batch // w * w + w / 2).groupby('k')[y].median(); s, a = np.polyfit(c.index, c.values, 1); return a, s * 1000, np.corrcoef(c.index, c.values)[0, 1] ** 2
S = []
for (m, rep), g in N.groupby(['messung', 'rep']):
    for y in ['preWrite', 'jobs_pre', 'D_app', 'physWrite', 'postWrite', 'jobs_post', 'append', 'trig', 'nichtAppend']:
        a, b, r2 = steig(g, y); S.append(dict(messung=m, rep=rep, groesse=y, pos='1-8', a=a, b=b, r2=r2))
for (m, rep), g in D[D.pos == 9].groupby(['messung', 'rep']):
    for y in ['postWrite', 'jobs_post', 'append']:
        a, b, r2 = steig(g, y, 1000); S.append(dict(messung=m, rep=rep, groesse=y, pos='9', a=a, b=b, r2=r2))
S = pd.DataFrame(S); S.to_csv(os.path.join(E, 'rq3_sf500_steigungen.csv'), index=False)
print('\n=== 2 Steigung je Lauf (ms je 1000 Commits) und Achsenabschnitt: Median, Minimum, Maximum der drei Laeufe'); print(S.groupby(['pos', 'groesse', 'messung'])[['a', 'b', 'r2']].agg(['median', 'min', 'max']).round(2).to_string())
print('\n=== 3 Zehnerzyklus je Commit-Fenster: Median (der drei Laufmediane), ms')
Z = []
for lo, hi in FEN:
    x = D[(D.batch >= lo) & (D.batch <= hi)]
    for nm, sel, y in [('postWrite pos 9', x.pos == 9, 'postWrite'), ('postWrite pos 1-8', x.pos.between(1, 8), 'postWrite'), ('preWrite pos 0', x.pos == 0, 'preWrite'), ('preWrite pos 1-8', x.pos.between(1, 8), 'preWrite'), ('jobs_pre pos 0', x.pos == 0, 'jobs_pre'), ('jobs_pre pos 1-8', x.pos.between(1, 8), 'jobs_pre'), ('append pos 9', x.pos == 9, 'append'), ('append pos 1-8', x.pos.between(1, 8), 'append')]:
        me, mi, ma = zelle(x[sel], y); Z.append(dict(fenster='%d-%d' % (lo, hi), groesse=nm, mit=me['mit'], ohne=me['ohne'], verh=me['mit'] / me['ohne'], mit_min=mi['mit'], mit_max=ma['mit'], ohne_min=mi['ohne'], ohne_max=ma['ohne']))
Z = pd.DataFrame(Z); Z.to_csv(os.path.join(E, 'rq3_sf500_zyklus.csv'), index=False); print(Z.round(3).to_string(index=False))
print('    Jobs je Batch (Median) nach Position:'); print(D.groupby(['messung', 'pos']).njobs.median().unstack().to_string())
print('\n=== 4 Unterschied mit minus ohne je Klasse von 500 Commits (Median der Laufmediane), ms')
K = N.assign(k=N.batch // 500 * 500 + 250).groupby(['messung', 'rep', 'k'])[['preWrite', 'jobs_pre', 'D_app', 'physWrite', 'postWrite', 'append', 'trig', 'nichtAppend']].median().groupby(level=[0, 2]).median(); U = (K.loc['mit'] - K.loc['ohne']); U.to_csv(os.path.join(E, 'rq3_sf500_unterschied.csv')); print(U.round(0).to_string())
for y in ['preWrite', 'jobs_pre', 'D_app', 'nichtAppend', 'trig']: s, a = np.polyfit(U.index, U[y].values, 1); print('    Unterschied %-12s = %.0f ms + %.1f ms je 1000 Commits (R2 %.2f)' % (y, a, s * 1000, np.corrcoef(U.index, U[y].values)[0, 1] ** 2))
print('\n=== 5 Ohne Messung: Trigger, Durchsatz und Zyklus ueber den Lauf (alle Positionen), je Fenster; Median der drei Laeufe')
T = []
for lo, hi in [(1, 500), (2000, 2500), (4000, 4500), (6000, 6500), (8500, 8999), (1, 8999)]:
    x = D[(D.batch >= lo) & (D.batch <= hi)]
    for m, g in x.groupby('messung'):
        q = g.groupby('rep').apply(lambda h: pd.Series(dict(trig_median=h.trig.median(), trig_mittel=h.trig.mean(), append_median=h.append.median(), append_mittel=h.append.mean(), kds_je_s=h.rc.sum() / h.trig.sum(), anteil_zeit_pos9=h[h.pos == 9].trig.sum() / h.trig.sum(), append_anteil_trig=h.append.sum() / h.trig.sum()))).median(); T.append(dict(fenster='%d-%d' % (lo, hi), messung=m, **q.to_dict()))
T = pd.DataFrame(T); T.to_csv(os.path.join(E, 'rq3_sf500_trigger.csv'), index=False); print(T.round(3).to_string(index=False))
A = D.assign(k=D.batch // 500 * 500 + 250).groupby(['messung', 'rep', 'k']).append.mean().groupby(level=[0, 2]).median()
for m in ['mit', 'ohne']: s, a = np.polyfit(A.loc[m].index, A.loc[m].values, 1); print('    mittlerer Append (alle Positionen) %s: %.0f ms + %.1f ms je 1000 Commits' % (m, a, s * 1000))
print('\n=== 6 Steigung der Zeit vor dem Write je Abschnitt des Laufs (ms je 1000 Commits), Median und Spanne der drei Laeufe')
G = []
for lo, hi in [(1, 899), (900, 1799), (1800, 3599), (3600, 5399), (5400, 7199), (7200, 8999)]:
    for (m, rep), g in N[(N.batch >= lo) & (N.batch <= hi)].groupby(['messung', 'rep']):
        for y in ['preWrite', 'jobs_pre']: G.append(dict(abschnitt='%d-%d' % (lo, hi), lo=lo, messung=m, rep=rep, groesse=y, b=steig(g, y)[1]))
G = pd.DataFrame(G); G.to_csv(os.path.join(E, 'rq3_sf500_steigung_abschnitte.csv'), index=False); print(G.groupby(['groesse', 'lo', 'abschnitt', 'messung']).b.agg(['median', 'min', 'max']).round(1).unstack('messung').to_string())
print('\n=== 7 Kurze Phasen: Batches (Pos. 1-8) mit Zeit vor dem Write ueber dem 1,8-Fachen des gleitenden Medians')
for (m, rep), g in N.groupby(['messung', 'rep']):
    g = g.sort_values('batch'); rel = g.preWrite / g.preWrite.rolling(201, center=True, min_periods=50).median(); h = g[rel > 1.8]
    print('  %s r%d: %d Batches' % (m, rep, len(h)), '| Commits', h.batch.min() if len(h) else '-', 'bis', h.batch.max() if len(h) else '-', '| Uhrzeit UTC', pd.to_datetime(h.P0.min(), unit='ms').strftime('%m-%d %H:%M') if len(h) else '-', 'bis', pd.to_datetime(h.P0.max(), unit='ms').strftime('%H:%M') if len(h) else '-', '| groesste', h.preWrite.nlargest(3).astype(int).tolist(), '| Commits', h.batch.tolist()[:12])
# Abbildung: Zeit vor dem Write und Position 9 mit/ohne
fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0))
for m, ls, lab in [('mit', 'solid', 'with instrumentation'), ('ohne', (0, (4, 2)), 'without instrumentation')]:
    for rep in [1, 2, 3]:
        g = N[(N.messung == m) & (N.rep == rep)]; c = g.assign(k=g.batch // 100 * 100 + 50).groupby('k').preWrite.median(); ax[0].plot(c.index, c.values, color='black', linestyle=ls, linewidth=0.7, label=lab if rep == 1 else None)
        g = D[(D.messung == m) & (D.rep == rep) & (D.pos == 9)]; c = g.assign(k=g.batch // 500 * 500 + 250).groupby('k').postWrite.median(); ax[1].plot(c.index, c.values, color='black', linestyle=ls, linewidth=0.7)
ax[0].set_title('Time before the physical write', fontsize=9); ax[1].set_title('Time after the physical write, every tenth commit', fontsize=9)
for a in ax: a.set_xlabel('commits on the target table', fontsize=9); a.set_ylabel('time (ms)', fontsize=9); a.tick_params(labelsize=8); a.grid(linewidth=0.3); a.set_ylim(bottom=0)
ax[0].legend(fontsize=8, frameon=False); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq3_sf500_mit_ohne.png'), dpi=300); plt.close(fig)
# 8 Versatz der Anker: prozessinterner Beginn des Appends gegen Beginn der SQL-Ausfuehrung im Event Log, Laeufe mit Messung (Delta und Iceberg, SF 500, 160k)
print('\n=== 8 Laeufe mit Messung: Versatz = Zeit vor dem Write (Anker im Prozess) minus Zeit vor dem Write (Anker Event Log), je Commit-Klasse; Median der drei Laeufe, ms')
O = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit' and r['sf'] == 500 and r['mopt'] == 160000]:
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'preWrite', 'physWrite', 'postWrite', 'append', 'preAppend', 'd_A_v', 'd_A_n', 'D_app']); e = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker', r['kennung'] + '.csv')).rename(columns={'b': 'batch'})[['batch', 'preWrite', 'physWrite', 'postWrite', 'append', 'preAppend']]
    m = j.merge(e, on='batch', suffixes=('_p', '_e')); m = m[(m.batch > 0) & (m.rc > 0.6 * r['mopt'])]; m['versatz'] = m.preWrite_p - m.preWrite_e; m['format'] = r['format']; m['rep'] = r['rep']; m['pos'] = m.batch % 10; O.append(m)
O = pd.concat(O, ignore_index=True); print('    phys. Write und Zeit nach dem Write: groesste Abweichung der beiden Bestimmungen (ms):', O.groupby('format').apply(lambda x: pd.Series(dict(phys=(x.physWrite_p - x.physWrite_e).abs().max(), post=(x.postWrite_p - x.postWrite_e).abs().max()))).to_dict('index'))
k = O[~O.pos.isin([9, 0])].assign(k=lambda d: d.batch // 1000 * 1000 + 500).groupby(['format', 'rep', 'k']).versatz.median().groupby(level=[0, 2]).median().unstack('k'); print(k.round(0).to_string())
for f in ['delta', 'iceberg']:
    for (rep), g in O[(O.format == f) & ~O.pos.isin([9, 0])].groupby('rep'):
        a, b, r2 = steig(g, 'versatz'); a2, b2, _ = steig(g, 'preWrite_p'); a3, b3, _ = steig(g, 'D_app'); a4, b4, _ = steig(g, 'd_A_v'); print('    %-8s r%d: Versatz %.0f ms + %.1f ms je 1000 Commits (R2 %.2f) | Zeit vor dem Write im Prozess: Steigung %.1f | Job vor dem Write %.1f | ohne laufenden Job %.1f' % (f, rep, a, b, r2, b2, b4, b3))
print('    Versatz nach Position (Delta), Median:', O[O.format == 'delta'].groupby('pos').versatz.median().round(0).to_dict())
print('\n=== 9 Ohne Messung (Delta): Zeit zwischen Beginn des Callbacks und Beginn der SQL-Ausfuehrung des Appends (preAppend), je Commit-Klasse und nach Position; ms')
C = D[D.messung == 'ohne']; print(C[~C.pos.isin([9, 0])].assign(k=lambda d: d.batch // 1000 * 1000 + 500).groupby(['rep', 'k']).preAppend.median().groupby(level=1).median().round(0).to_dict())
for rep, g in C[~C.pos.isin([9, 0])].groupby('rep'): a, b, r2 = steig(g, 'preAppend'); print('    r%d: %.0f ms + %.1f ms je 1000 Commits (R2 %.2f)' % (rep, a, b, r2))
print('    nach Position, Median:', C.groupby('pos').preAppend.median().round(0).to_dict(), '| Jobs vor der Write-Stage (jobs_pre) nach Position:', C.groupby('pos').jobs_pre.median().round(0).to_dict())
x = C.assign(k=lambda d: d.batch // 3000 * 3000); print('    preAppend Position 0 minus Positionen 1-8 je Laufdrittel:', (x[x.pos == 0].groupby('k').preAppend.median() - x[x.pos.between(1, 8)].groupby('k').preAppend.median()).round(0).to_dict())
print('    Summe preAppend + Zeit vor dem Write (ohne Messung), Steigung je Lauf:', [round(steig(g.assign(s=g.preAppend + g.preWrite), 's')[1], 1) for _, g in C[~C.pos.isin([9, 0])].groupby('rep')], '| mit Messung, Zeit vor dem Write im Prozess:', [round(steig(g, 'preWrite_p')[1], 1) for _, g in O[(O.format == 'delta') & ~O.pos.isin([9, 0])].groupby('rep')])
