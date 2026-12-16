# Tabelle der Zustandsabfragen (Laufzeit der Zustandsabfragen bei gleichem Tabellenzustand) je Lauf.
# Die Tabelle nimmt je Zelle den Median ueber die Micro-Batches aller drei Laeufe im Commit-Fenster (analyse_interne_zeiten2.py).
# Frage: Verschiebt ein einzelner Lauf (insbesondere Iceberg SF 100 / 2,56M Lauf 1, app-20261110182640-1105) einen Wert?
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
E = L.ERGEBNISSE; D = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'd_Q'])
    d = j[(j.batch > 0) & (j.rc > 0.6 * int(r['mopt']))].copy()
    for k in ['format', 'sf', 'mopt', 'rep']: d[k] = r[k] if k == 'format' else int(r[k])
    D.append(d)
D = pd.concat(D, ignore_index=True); G = ['format', 'sf', 'mopt']; out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 300); Z = []
for lo, hi in [(1, 50), (150, 220), (800, 899), (1700, 1799), (3400, 3599), (8500, 8999)]:
    x = D[(D.batch >= lo) & (D.batch <= hi)]
    pool = x.groupby(G).d_Q.median().rename('gepoolt'); lm = x.groupby(G + ['rep']).d_Q.median().groupby(level=[0, 1, 2]).agg(['median', 'min', 'max', 'count'])
    t = pd.concat([pool, lm], axis=1).reset_index(); t['fenster'] = '%d-%d' % (lo, hi); t['abw_pct'] = (t.gepoolt / t['median'] - 1) * 100; t['spanne_pct'] = (t['max'] / t['min'] - 1) * 100
    t = t[t['count'] == 3] if lo > 1 else t; Z.append(t)
    for f in ('iceberg', 'delta'):
        y = t[t.format == f]
        p('Commits %-10s %-7s Zellen %2d | gepoolt %4.0f-%4.0f | Median der Laufmediane %4.0f-%4.0f | groesste Abweichung gepoolt gegen Median der Laeufe %.1f %% | groesste Spanne der drei Laeufe %.1f %%'
          % ('%d-%d' % (lo, hi), f, len(y), y.gepoolt.min(), y.gepoolt.max(), y['median'].min(), y['median'].max(), y.abw_pct.abs().max(), y.spanne_pct.max()))
Z = pd.concat(Z); Z.to_csv(os.path.join(E, 'zustandsabfragen_fenster_laeufe.csv'), index=False)
p(); p('Iceberg SF 100 / 2,56M, Fenster 1-50, je Lauf:'); x = D[(D.format == 'iceberg') & (D.sf == 100) & (D.mopt == 2560000) & (D.batch <= 50)]
p(x.groupby('rep').d_Q.agg(['median', 'mean', 'count']).round(1).to_string()); p('gepoolt: %.1f | ohne Lauf 1: %.1f' % (x.d_Q.median(), x[x.rep != 1].d_Q.median()))
p(); p('Zellen mit Spanne der drei Laeufe ueber 5 % oder Abweichung gepoolt gegen Median der Laeufe ueber 2 %:')
p(Z[(Z.spanne_pct > 5) | (Z.abw_pct.abs() > 2)].round(1).to_string(index=False))
open(os.path.join(E, 'analyse_zustandsabfragen_fenster_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
