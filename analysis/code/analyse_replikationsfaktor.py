#!/usr/bin/env python3
# Angaben des Artikels zum Replikationsfaktor der Laeufe.
# Quellen: results/replikation_laeufe.csv (aus extract_replikationsfaktor.py), results/verzoegerung_commit_laeufe_ev.csv.
# Anteil = Micro-Batches eines Laufs mit verzoegerter Schreib-Task (Regel aus 3.5); Commit = Anteil der Micro-Batches mit 300 bis 500 ms Ueberschuss in T_postWrite.
# Aendert nichts. Ausgabe: results/analyse_replikationsfaktor_ausgabe.txt
import os, pandas as pd, numpy as np, laufliste as L
E = L.ERGEBNISSE; out = open(os.path.join(E, 'analyse_replikationsfaktor_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
R = pd.read_csv(os.path.join(E, 'replikation_laeufe.csv')); assert len(R) == 96
F = R[R.repl.notna()].copy(); F['repl'] = F.repl.astype(int)
# 3.1 und Tabelle A1
z2 = F[F.repl == 2]; z3 = F[F.repl == 3]; ref = R[R.messung == 'ohne']
p('3.1: Replikation 2: %d Laeufe (davon mit interner Messung %d; Delta %d, Iceberg %d) | Replikation 3: %d Laeufe | Referenzlaeufe mit 3: %d von %d | nicht festgestellt: %s' % (
  len(z2), (z2.messung == 'mit').sum(), (z2.format == 'delta').sum(), (z2.format == 'iceberg').sum(), len(z3), (ref.repl == 3).sum(), len(ref), R[R.repl.isna()][['format', 'messung', 'sf', 'mopt', 'rep']].values.tolist()))
assert (len(z2), (z2.messung == 'mit').sum(), (z2.format == 'delta').sum(), (z2.format == 'iceberg').sum(), len(z3), (ref.repl == 3).sum(), len(ref)) == (43, 43, 34, 9, 50, 21, 24)
# 4.3.3: Anteil der Micro-Batches mit verzoegerter Schreib-Task
for mo in (160000, 640000):
    a = F[(F.mopt == mo) & (F.repl == 2)].verz_mb_pct; b = F[(F.mopt == mo) & (F.repl == 3)].verz_mb_pct
    p('4.3.3 MOPT %d: Replikation 2 %.1f bis %.1f %% (%d Laeufe) -> %.0f bis %.0f | Replikation 3 %.1f bis %.1f %% (%d Laeufe) -> %.0f bis %.0f' % (mo, a.min(), a.max(), len(a), a.min(), a.max(), b.min(), b.max(), len(b), b.min(), b.max()))
a = F[(F.mopt == 160000) & (F.repl == 2)].verz_mb_pct; b = F[(F.mopt == 160000) & (F.repl == 3)].verz_mb_pct
assert (round(a.min()), round(a.max()), len(a), round(b.min()), round(b.max()), len(b)) == (37, 64, 14, 2, 14, 19)
a = F[(F.mopt == 640000) & (F.repl == 2)].verz_mb_pct; b = F[(F.mopt == 640000) & (F.repl == 3)].verz_mb_pct
assert (round(a.min()), round(a.max()), len(a), round(b.min()), round(b.max()), len(b)) == (77, 89, 15, 11, 30, 15)
# innerhalb eines Replikationsfaktors: Format und interne Messung (Aussage "more than with the format, the scale factor or the instrumentation")
p('4.3.3 innerhalb eines Faktors bei 160k (Format, Messung: min bis max):', {k: (round(g.verz_mb_pct.min(), 1), round(g.verz_mb_pct.max(), 1), len(g)) for k, g in F[F.mopt == 160000].groupby(['repl', 'format', 'messung'])})
# 4.3.3: Verzoegerung im Iceberg-Commit
V = pd.read_csv(os.path.join(E, 'verzoegerung_commit_laeufe_ev.csv')); I = V[(V.format == 'iceberg') & (V.messung == 'mit')]
p('4.3.3 Commit: Anteil ueber die 36 Iceberg-Laeufe mit interner Messung %.2f %% (im Artikel 6.2 %%)' % (100 * (I.anteil_q_pct * I.batches).sum() / 100 / I.batches.sum())); assert round(100 * (I.anteil_q_pct * I.batches).sum() / 100 / I.batches.sum(), 1) == 6.2
c2 = F[(F.format == 'iceberg') & (F.mopt == 160000) & (F.repl == 2)].commit_04s_pct; c3 = F[(F.format == 'iceberg') & (F.mopt == 160000) & (F.repl == 3)].commit_04s_pct
p('4.3.3 Commit 160k: Replikation 2 %.2f bis %.2f %% (%d Laeufe) | Replikation 3 hoechstens %.2f %% (%d Laeufe)' % (c2.min(), c2.max(), len(c2), c3.max(), len(c3)))
assert (round(c2.min()), round(c2.max()), len(c2), round(c3.max(), 1), len(c3)) == (14, 21, 4, 1.9, 14)
# 4.4.1: Zellen bei SF 50 und Delta SF 500 / 160k
def zelle(f, ms, sf, mo): g = R[(R.format == f) & (R.messung == ms) & (R.sf == sf) & (R.mopt == mo)].sort_values('rep'); return [None if x != x else int(x) for x in g.repl], [round(x, 1) for x in g.verz_mb_pct]
for k in (('delta', 50, 640000), ('delta', 50, 160000), ('iceberg', 50, 160000), ('iceberg', 50, 640000), ('iceberg', 50, 2560000), ('delta', 500, 160000)):
    p('4.4.1 %s SF %d MOPT %d: mit %s | ohne %s' % (k + (zelle(k[0], 'mit', *k[1:]), zelle(k[0], 'ohne', *k[1:]))))
assert zelle('delta', 'mit', 50, 640000)[0] == [2, 2, 2] and zelle('delta', 'ohne', 50, 640000)[0] == [3, 3, 3]
assert zelle('delta', 'mit', 50, 160000)[0] == [2, 3, 3] and zelle('delta', 'ohne', 50, 160000)[0] == [3, 3, 3] and round(zelle('delta', 'mit', 50, 160000)[1][0]) == 37
assert all(zelle('iceberg', m, 50, mo)[0] == [3, 3, 3] for m in ('mit', 'ohne') for mo in (160000, 640000, 2560000))
assert zelle('delta', 'mit', 500, 160000)[0] == [2, 2, 2]
p('alle Pruefungen bestanden'); out.close()
