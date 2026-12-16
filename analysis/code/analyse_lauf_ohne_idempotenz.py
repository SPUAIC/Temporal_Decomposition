#!/usr/bin/env python3
"""Lauf ohne die zwei Optionen der Idempotenz (txnAppId, txnVersion) gegen die drei Delta-Referenzlaeufe mit den Optionen:
Delta Lake, SF 500, MOPT 160k, ohne interne Messung (Lauf vom 13.12.2026).
Eingabe: results/lauf_ohne_idempotenz/ (rechne_lauf_ohne_idempotenz.py) und fuer die Referenzlaeufe results/batches_ohne, jobklassen, driverlog/delta
(Auswahl ueber laeufe.csv). Beide Gruppen mit denselben Regeln: Anker aus dem Event Log, gewertet werden Micro-Batches mit batch > 0 und mehr als 0,6 x MOPT Datensaetzen.
Definitionen wie in den Skripten des Artikels: Fenster und Steigungen wie analyse_rq3_sf500.py (Klassen von 100 Commits, Position 9: 1000),
Beziehung (3) wie analyse_modell3.py (regulaer = Positionen 1 bis 8; verzoegerte Schreib-Task = maxw - medw > 250 ms), Trigger und Durchsatz wie Abschnitt 4.3.5.
Referenz = Median (Minimum bis Maximum) der drei Laeufe; der Lauf ohne die Optionen ist ein einzelner Lauf.
Schreibt results/lauf_ohne_idempotenz/analyse_lauf_ohne_idempotenz_ausgabe.txt und vergleich_*.csv. Aendert sonst nichts."""
import os, glob, numpy as np, pandas as pd, warnings; warnings.filterwarnings('ignore')
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results'); E2 = os.path.join(E, 'lauf_ohne_idempotenz'); MOPT = 160000
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 80); pd.set_option('display.max_rows', 300)
out = open(os.path.join(E2, 'analyse_lauf_ohne_idempotenz_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
L = pd.read_csv(os.path.join(E, 'laeufe.csv')); L = L[(L.format == 'delta') & (L.messung == 'ohne') & (L.sf == 500) & (L.mopt == MOPT)].sort_values('rep'); assert len(L) == 3
neu = glob.glob(os.path.join(E2, 'batches_ohne', '*.csv')); assert len(neu) == 1; KN = os.path.basename(neu[0])[:-4]
def lade(wurzel, kennung, name):
    d = pd.read_csv(os.path.join(wurzel, 'batches_ohne', kennung + '.csv')).rename(columns={'b': 'batch'}); roh = len(d)
    j = pd.read_csv(os.path.join(wurzel, 'jobklassen', kennung + '.csv.gz'), usecols=['batch', 'n_A_v', 'n_A_w', 'n_A_n', 'n_V', 'n_Q', 'd_A_v', 'd_A_n', 'D_app']); d = d.merge(j, on='batch', how='left')
    f = os.path.join(wurzel, 'driverlog', 'delta', kennung + '.csv.gz')
    if os.path.exists(f): d = d.merge(pd.read_csv(f, usecols=['batch', 'v_n', 'v_ms', 'n_n', 'n_ms']), on='batch', how='left')
    else: d['v_n'] = np.nan; d['n_n'] = np.nan
    d = d[(d.batch > 0) & (d.rows > 0.6 * MOPT)].copy(); d['lauf'] = name; d['pos'] = d.batch % 10; d['verz'] = (d.maxw - d.medw) > 250; d['roh'] = roh; return d
REF = ['mit Optionen %d' % r for r in L.rep]; NEU = 'ohne Optionen'
A = pd.concat([lade(E, k, n) for k, n in zip(L.kennung, REF)] + [lade(E2, KN, NEU)], ignore_index=True); G = dict(tuple(A.groupby('lauf'))); N = A[A.pos.between(1, 8)]
def ref(f):
    v = [f(G[r]) for r in REF]; return np.median(v), min(v), max(v)
def zeile(name, f, fmt='%.0f'):
    m, lo, hi = ref(f); return '  %-52s ohne Optionen %s | mit Optionen %s (%s bis %s)' % (name, fmt % f(G[NEU]), fmt % m, fmt % lo, fmt % hi)
V = []
def merk(gruppe, groesse, f):
    m, lo, hi = ref(f); V.append(dict(gruppe=gruppe, groesse=groesse, ohne_optionen=f(G[NEU]), mit_optionen_median=m, mit_optionen_min=lo, mit_optionen_max=hi))

p('=== 1 Laeufe'); p('  Lauf ohne die Optionen:', KN)
for n, g in G.items(): p('  %-16s Micro-Batches im Event Log %d, gewertet %d | Datensaetze %d | Beginn %s | Ende %s (UTC)' % (n, g.roh.iloc[0], len(g), g.rows.sum(), pd.to_datetime(g.x_start.min(), unit='ms').strftime('%d.%m.%Y %H:%M:%S'), pd.to_datetime(g.x_end.max(), unit='ms').strftime('%d.%m.%Y %H:%M:%S')))

p('\n=== 2 Jobs je Micro-Batch nach Position (Median) und Job vor dem Write-Job')
p(A.groupby(['lauf', 'pos']).njobs.median().unstack().astype(int).to_string())
p('  Jobs des Appends vor der Write-Stage (Event Log, Klasse A_v), Zahl der Micro-Batches je Anzahl, Positionen 1 bis 8:'); p(N.groupby('lauf').n_A_v.value_counts().unstack(fill_value=0).to_string())
p('  ebenso alle Positionen:'); p(A.groupby('lauf').n_A_v.value_counts().unstack(fill_value=0).to_string())
p('  Driver-Log, Zahl der Micro-Batches mit "Compute snapshot for version" der Zieltabelle vor dem Write (v) und nach dem Commit (n), je Position:')
p(A.groupby(['lauf', 'pos']).agg(v=('v_n', lambda x: int((x > 0).sum())), n=('n_n', lambda x: int((x > 0).sum())), batches=('batch', 'count')).unstack(0).swaplevel(axis=1).sort_index(axis=1).to_string())

p('\n=== 3 Stoerungen (alle gewerteten Micro-Batches)')
p(A.groupby('lauf').apply(lambda g: pd.Series(dict(trig_ueber_10s=int((g.trig > 10000).sum()), trig_ueber_20s=int((g.trig > 20000).sum()), trig_ueber_60s=int((g.trig > 60000).sum()), summe_trig_ueber_10s_s=round(g[g.trig > 10000].trig.sum() / 1000), trig_max_ms=int(g.trig.max()), tasks_fehlgeschlagen_oder_wiederholt=int(g.fail.sum()), batches_mit_4_executoren=int((g.nexec == 4).sum()), anteil_verzoegerte_schreibtask=round(g.verz.mean(), 3)))).to_string())
g = G[NEU]; x = g[g.trig > 10000].batch.values; br = np.split(x, np.where(np.diff(x) > 20)[0] + 1)
p('  Lauf ohne die Optionen: Micro-Batches mit Trigger ueber 10 s in Gruppen (erster, letzter, Anzahl, Summe Trigger in s):', [(int(b[0]), int(b[-1]), len(b), int(g[g.batch.isin(b)].trig.sum() / 1000)) for b in br])
p('  Lauf ohne die Optionen: vier statt fuenf schreibende Executoren in den Micro-Batches %d bis %d (%d); fehlgeschlagene oder wiederholte Tasks in Micro-Batch %s' % (g[g.nexec == 4].batch.min(), g[g.nexec == 4].batch.max(), (g.nexec == 4).sum(), g[g.fail > 0].batch.tolist()))
p('  Anteil der Micro-Batches mit verzoegerter Schreib-Task je 1000 Commits:'); p(A.assign(k=(A.batch - 1) // 1000 * 1000 + 500).groupby(['lauf', 'k']).verz.mean().unstack().round(3).to_string())

p('\n=== 4 Positionen 1 bis 8: Mediane je Commit-Fenster (ms)')
for lo, hi in [(1, 899), (900, 2999), (3000, 5999), (6000, 8999), (1, 1000), (8000, 8999), (1, 8999)]:
    p('  Fenster %d bis %d' % (lo, hi))
    for y in ['append', 'preWrite', 'physWrite', 'postWrite', 'jobs_pre', 'D_app', 'preAppend', 'trig']:
        f = lambda d, y=y, lo=lo, hi=hi: d[d.pos.between(1, 8) & d.batch.between(lo, hi)][y].median(); p(zeile('  ' + y, f)); merk('Positionen 1-8, Median, Fenster %d-%d' % (lo, hi), y, f)

def steig(d, y, w=100):
    c = d.assign(k=d.batch // w * w + w / 2).groupby('k')[y].median(); s, a = np.polyfit(c.index, c.values, 1); return a, s * 1000, np.corrcoef(c.index, c.values)[0, 1] ** 2
p('\n=== 5 Steigungen: Gerade durch die Klassenmediane; ms je 1000 Commits (Achsenabschnitt in ms; R2)')
for sel, w, nm, ys in ((lambda d: d[d.pos.between(1, 8)], 100, 'Positionen 1 bis 8, Klassen von 100 Commits', ['preWrite', 'jobs_pre', 'D_app', 'physWrite', 'postWrite', 'append', 'trig', 'preAppend']), (lambda d: d[d.pos == 9], 1000, 'Position 9, Klassen von 1000 Commits', ['postWrite', 'jobs_post', 'append'])):
    p('  ' + nm)
    for y in ys:
        t = {n: steig(sel(g), y, w) for n, g in G.items()}; r = np.array([t[n] for n in REF])
        p('    %-10s ohne Optionen %7.1f (Achse %6.0f; R2 %.2f) | mit Optionen %7.1f (%.1f bis %.1f; Achse %.0f; R2 %.2f bis %.2f)' % (y, t[NEU][1], t[NEU][0], t[NEU][2], np.median(r[:, 1]), r[:, 1].min(), r[:, 1].max(), np.median(r[:, 0]), r[:, 2].min(), r[:, 2].max()))
        merk('Steigung ms je 1000 Commits, ' + nm, y, lambda d, y=y, sel=sel, w=w: steig(sel(d), y, w)[1])

p('\n=== 6 Beziehung (3) fuer regulaere Micro-Batches (Positionen 1 bis 8): T_append = Achsenabschnitt + s * Commits/1000, Klassen von 100 Commits')
for var, sel in (('alle', lambda d: d[d.pos.between(1, 8)]), ('ohne verzoegerte Schreib-Task', lambda d: d[d.pos.between(1, 8) & ~d.verz])):
    def fit(d, sel=sel):
        c = sel(d).assign(k=lambda x: x.batch // 100 * 100 + 50).groupby('k').append.median(); return np.polyfit(c.index / 1000, c.values, 1)
    t = {n: fit(g) for n, g in G.items()}; r = np.array([t[n] for n in REF])
    p('  %-30s ohne Optionen: s = %.2f, Achsenabschnitt %.0f | mit Optionen: s = %.2f (%.2f bis %.2f), Achsenabschnitt %.0f (%.0f bis %.0f)' % (var, t[NEU][0], t[NEU][1], np.median(r[:, 0]), r[:, 0].min(), r[:, 0].max(), np.median(r[:, 1]), r[:, 1].min(), r[:, 1].max()))
    merk('Beziehung (3), ' + var, 's', lambda d, fit=fit: fit(d)[0]); merk('Beziehung (3), ' + var, 'Achsenabschnitt', lambda d, fit=fit: fit(d)[1])
f = lambda d: d[d.pos.between(1, 8) & ~d.verz & d.batch.between(501, 1000)].append.median(); p(zeile('Median Append, regulaer ohne verz., Commits 501-1000', f))
f = lambda d: d[d.pos.between(1, 8) & ~d.verz & d.batch.between(8500, 8999)].append.median(); p(zeile('Median Append, regulaer ohne verz., Commits 8500-8999', f))

p('\n=== 7 Jeder zehnte Commit (Position 9) und der folgende (Position 0): Mediane in den ersten und letzten 1000 Commits (ms)')
for lo, hi in [(1, 1000), (8000, 8999)]:
    for pos, y in ((9, 'postWrite'), (9, 'jobs_post'), (9, 'append'), (9, 'trig'), (0, 'preAppend'), (0, 'preWrite'), (0, 'append')):
        f = lambda d, pos=pos, y=y, lo=lo, hi=hi: d[(d.pos == pos) & d.batch.between(lo, hi)][y].median(); p(zeile('Commits %d-%d, Position %d, %s' % (lo, hi, pos, y), f)); merk('Position %d, Median, Fenster %d-%d' % (pos, lo, hi), y, f)

p('\n=== 8 Alle Positionen je Fenster (Definitionen von Abschnitt 4.3.5): Trigger, Append, Durchsatz = Datensaetze / Summe der Trigger-Dauern (Tsd. je s)')
K = [('trig_median', lambda h: h.trig.median(), '%.0f'), ('trig_mittel', lambda h: h.trig.mean(), '%.0f'), ('append_median', lambda h: h.append.median(), '%.0f'), ('append_mittel', lambda h: h.append.mean(), '%.0f'), ('durchsatz_tsd_je_s', lambda h: h.rows.sum() / h.trig.sum(), '%.1f'), ('anteil_zeit_position9', lambda h: h[h.pos == 9].trig.sum() / h.trig.sum(), '%.3f'), ('anteil_append_am_trigger', lambda h: h.append.sum() / h.trig.sum(), '%.3f')]
for lo, hi in [(1, 500), (501, 1000), (8500, 8999), (1, 8999)]:
    p('  Fenster %d bis %d' % (lo, hi))
    for nm, fk, fmt in K:
        f = lambda d, fk=fk, lo=lo, hi=hi: fk(d[d.batch.between(lo, hi)]); p(zeile('  ' + nm, f, fmt)); merk('alle Positionen, Fenster %d-%d' % (lo, hi), nm, f)
for nm, a, b in (('Fenster 1-500 -> 8500-8999', (1, 500), (8500, 8999)), ('Fenster 501-1000 -> 8500-8999', (501, 1000), (8500, 8999))):
    f = lambda d, a=a, b=b: (1 - (d[d.batch.between(*b)].rows.sum() / d[d.batch.between(*b)].trig.sum()) / (d[d.batch.between(*a)].rows.sum() / d[d.batch.between(*a)].trig.sum())) * 100
    p(zeile('Rueckgang des Durchsatzes in %, ' + nm, f, '%.1f')); merk('alle Positionen', 'Rueckgang Durchsatz %, ' + nm, f)
p('  Durchsatz je 500 Commits (Tsd. je s); letzte Spalten: Lauf ohne die Optionen ohne Micro-Batches mit Trigger ueber 10 s, und deren Zahl')
T = A.assign(k=(A.batch - 1) // 500 * 500 + 250); t = T.groupby(['lauf', 'k']).apply(lambda h: h.rows.sum() / h.trig.sum()).unstack(0)
g = T[T.lauf == NEU]; t['ohne Opt., Trigger bis 10 s'] = g[g.trig <= 10000].groupby('k').apply(lambda h: h.rows.sum() / h.trig.sum()); t['Zahl ueber 10 s'] = g.groupby('k').apply(lambda h: int((h.trig > 10000).sum())); p(t.round(1).to_string())
t.to_csv(os.path.join(E2, 'vergleich_durchsatz_je_500.csv'))

p('\n=== 9 Dauer des Laufs (Stunden)')
for nm, f in (('erster bis letzter Micro-Batch', lambda d: (d.x_end.max() - d.x_start.min()) / 3.6e6), ('Summe Trigger', lambda d: d.trig.sum() / 3.6e6), ('Summe Append', lambda d: d.append.sum() / 3.6e6), ('Summe Zeit vor dem Write', lambda d: d.preWrite.sum() / 3.6e6), ('Summe Jobs vor dem Write-Job', lambda d: d.jobs_pre.sum() / 3.6e6), ('Summe Trigger der Position 9', lambda d: d[d.pos == 9].trig.sum() / 3.6e6), ('Summe Trigger ueber 10 s', lambda d: d[d.trig > 10000].trig.sum() / 3.6e6)):
    p(zeile(nm, f, '%.2f')); merk('Dauer in Stunden', nm, f)
pd.DataFrame(V).to_csv(os.path.join(E2, 'vergleich_kennwerte.csv'), index=False); out.close()
