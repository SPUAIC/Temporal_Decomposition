#!/usr/bin/env python3
"""Neuausrichtung: zusammenfassende Beziehung, Fassung fuer den Artikel. Je Format:
    T_append(n, c) = T0(n) + s * c     fuer regulaere Micro-Batches (Delta: Positionen 1 bis 8; Iceberg: ohne Commits mit Zusammenfuehrung),
T0(n) aus den Referenzlaeufen ohne Messung bei SF 50 (auf Commit 0 zurueckgerechnet), s aus den Referenzlaeufen ohne Messung bei SF 500 / 160k.
Zwei Varianten: ALLE regulaeren Micro-Batches (wie Tabelle 11) und OHNE Micro-Batches mit verzoegerter Schreib-Task.
Pruefung: (a) Referenzlaeufe SF 500 / 160k mit T0 aus SF 50; (b) alle 12 Zellen mit Messung je Format. Anker aus dem Event Log.
Schreibt results/modell3_parameter.csv und modell3_pruefung.csv. Stand 5.12.2026."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 400)
E = L.ERGEBNISSE; KB = {160000: 100, 640000: 25, 2560000: 10}; D = []
for r in L.laeufe():
    f = os.path.join(E, 'batches_mit_eventloganker' if r['messung'] == 'mit' else 'batches_ohne', r['kennung'] + '.csv')
    if not os.path.exists(f): continue
    d = pd.read_csv(f, usecols=['b', 'rows', 'trig', 'append', 'postWrite', 'maxw', 'medw']); mo = int(r['mopt'])
    if r['messung'] == 'mit': d['rows'] = d['rows'] / 6.0
    d = d[(d.b > 0) & (d.rows > 0.6 * mo)].sort_values('b'); d['pos'] = d.b % 10
    d['lang'] = (d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()) > 500 if r['format'] == 'iceberg' else False
    d['reg'] = ~d.pos.isin([9, 0]) if r['format'] == 'delta' else ~d.lang; d['verz'] = (d.maxw - d.medw) > 250
    for k, v in dict(format=r['format'], messung=r['messung'], sf=int(r['sf']), mopt=mo, rep=int(r['rep'])).items(): d[k] = v
    d['k'] = d.b // KB[mo] * KB[mo] + KB[mo] / 2; D.append(d)
D = pd.concat(D); PA = []; PR = []
for var, X in (('alle', D[D.reg]), ('ohne_verz', D[D.reg & ~D.verz])):
    print('\n================ Variante:', var)
    for f in ('delta', 'iceberg'):
        g = X[(X.format == f) & (X.messung == 'ohne') & (X.sf == 500) & (X.mopt == 160000)]
        c = np.array([np.polyfit(h.groupby('k').append.median().index / 1000, h.groupby('k').append.median().values, 1) for _, h in g.groupby('rep')]); s = np.median(c[:, 0])
        T0 = {}
        for mo in KB:
            h = X[(X.format == f) & (X.messung == 'ohne') & (X.sf == 50) & (X.mopt == mo)]; lm = h.groupby('rep').agg(a=('append', 'median'), c=('b', 'median')); t = lm.a - s * lm.c / 1000; T0[mo] = t.median()
            PA.append(dict(variante=var, format=f, mopt=mo, T0=t.median(), T0_min=t.min(), T0_max=t.max(), s=s, s_min=c[:, 0].min(), s_max=c[:, 0].max(), T0_aus_SF500=np.median(c[:, 1]) if mo == 160000 else np.nan))
        print('  %-7s s = %.1f (%.1f bis %.1f) ms je 1000 Commits | T0 aus SF 50: %s | T0 aus der Anpassung bei SF 500 / 160k: %.0f (%.0f bis %.0f)' % (f, s, c[:, 0].min(), c[:, 0].max(), {k: round(v) for k, v in T0.items()}, np.median(c[:, 1]), c[:, 1].min(), c[:, 1].max()))
        for (m, sf, mo), g in X[X.format == f].groupby(['messung', 'sf', 'mopt']):
            km = g.groupby(['rep', 'k']).append.median().reset_index(); km['fe'] = (km.append - (T0[mo] + s * km.k / 1000)) / (T0[mo] + s * km.k / 1000) * 100; e = km.groupby('rep').fe.median()
            PR.append(dict(variante=var, format=f, messung=m, sf=sf, mopt=mo, abw=e.median(), abw_min=e.min(), abw_max=e.max(), pruefung=('Parameterzelle' if (m == 'ohne' and sf == 50) else 'ohne Messung, SF 500' if m == 'ohne' else 'mit Messung')))
PA = pd.DataFrame(PA); PA.to_csv(os.path.join(E, 'modell3_parameter.csv'), index=False); PR = pd.DataFrame(PR); PR.to_csv(os.path.join(E, 'modell3_pruefung.csv'), index=False)
for var in ('alle', 'ohne_verz'):
    x = PR[PR.variante == var]; print('\n-- Pruefung, Variante', var); print(x[x.pruefung != 'Parameterzelle'].drop(columns='variante').round(1).to_string(index=False))
    for f in ('delta', 'iceberg'):
        y = x[(x.format == f) & (x.pruefung == 'mit Messung')]; z = x[(x.format == f) & (x.pruefung == 'ohne Messung, SF 500')]
        print('   %s: ohne Messung SF 500/160k %.1f %% | mit Messung: %d von 12 innerhalb ±6 %%, Spanne %.1f bis %.1f %%, ueber 10 %%: %s' % (f, z['abw'].iloc[0], int((y['abw'].abs() <= 6).sum()), y['abw'].min(), y['abw'].max(), y[y['abw'].abs() > 10][['sf', 'mopt', 'abw']].round(0).values.tolist()))
print('\n=== Mittel ueber alle Micro-Batches, Referenzlaeufe SF 500 / 160k: beobachtet am Anfang und Ende (je Lauf, dann Median) und Verhaeltnis Mittel aller zu Mittel der regulaeren')
for f in ('delta', 'iceberg'):
    g = D[(D.format == f) & (D.messung == 'ohne') & (D.sf == 500) & (D.mopt == 160000)]; o = []
    for rep, h in g.groupby('rep'):
        a = h[h.b <= 500]; e = h[h.b >= 8500]; o.append((a.append.mean(), e.append.mean(), a.trig.mean(), e.trig.mean(), h.append.mean() / h[h.reg].append.mean(), 160 / a.trig.mean() * 1000, 160 / e.trig.mean() * 1000, a.append.median(), e.append.median()))
    o = np.array(o); print('  ', f, 'Append Mittel %.0f -> %.0f ms | Trigger Mittel %.0f -> %.0f ms | alle/regulaer %.3f (%.3f bis %.3f) | Durchsatz %.1f -> %.1f Tsd./s | Append Median %.0f -> %.0f' % (np.median(o[:, 0]), np.median(o[:, 1]), np.median(o[:, 2]), np.median(o[:, 3]), np.median(o[:, 4]), o[:, 4].min(), o[:, 4].max(), np.median(o[:, 5]), np.median(o[:, 6]), np.median(o[:, 7]), np.median(o[:, 8])))
print('\n=== Mittel aus der Beziehung, Delta, Referenzlaeufe SF 500 / 160k: T0 + s*c + (Mehrzeit Position 9 + Position 0) / 10 + Anteil verzoegerter Schreib-Tasks * ihre Mehrzeit')
g = D[(D.format == 'delta') & (D.messung == 'ohne') & (D.sf == 500) & (D.mopt == 160000)]; pa = PA[(PA.variante == 'ohne_verz') & (PA.format == 'delta') & (PA.mopt == 160000)].iloc[0]; T0, s = pa.T0, pa.s; o = []
for rep, h in g.groupby('rep'):
    basis = h[h.reg & ~h.verz].groupby('k').append.median(); h = h.assign(mehr=h.append - h.k.map(basis))
    x9 = h[h.pos == 9].groupby('k').mehr.median().dropna(); c9 = np.polyfit(x9.index / 1000, x9.values, 1); e0 = h[h.pos == 0].mehr.median(); r = h[h.reg]; o.append((c9[1], c9[0], e0, r.verz.mean(), r[r.verz].mehr.median()))
o = np.median(np.array(o), axis=0); print('   Position 9: %.0f + %.0f * c | Position 0: %.0f | verzoegert: Anteil %.3f, Mehrzeit %.0f ms' % tuple(o))
for c in (0.25, 8.75):
    reg = T0 + s * c; mittel = reg + (o[0] + o[1] * c + o[2]) / 10 + 0.8 * o[3] * o[4]; print('   c = %.2f Tsd. Commits: regulaer %.0f ms, Mittel aus der Beziehung %.0f ms' % (c, reg, mittel))
