#!/usr/bin/env python3
"""Summarising relation, version for the article. Per format:
    T_append(n, c) = T0(n) + s * c     for regular micro-batches (Delta Lake: positions 1 to 8; Iceberg: without commits that merge manifests),
T0(n) from the reference runs without instrumentation at SF 50 (extrapolated to commit 0), s from the reference runs without instrumentation at SF 500 / 160k.
Two variants: ALL regular micro-batches (as Table 8) and WITHOUT micro-batches with a delayed write task.
Check: (a) reference runs SF 500 / 160k with T0 from SF 50; (b) all 12 instrumented cells per format. Anchors from the event log.
Writes results/model3_parameter.csv and model3_check.csv."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import run_list as L
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 400)
E = L.RESULTS; KB = {160000: 100, 640000: 25, 2560000: 10}; D = []
for r in L.runs():
    f = os.path.join(E, 'batches_with_eventlog_anchors' if r['run_type'] == 'instrumented' else 'batches_without', r['run_key'] + '.csv')
    if not os.path.exists(f): continue
    d = pd.read_csv(f, usecols=['b', 'rows', 'trig', 'append', 'postWrite', 'maxw', 'medw']); mo = int(r['mopt'])
    if r['run_type'] == 'instrumented': d['rows'] = d['rows'] / 6.0
    d = d[(d.b > 0) & (d.rows > 0.6 * mo)].sort_values('b'); d['pos'] = d.b % 10
    d['long'] = (d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()) > 500 if r['format'] == 'iceberg' else False
    d['reg'] = ~d.pos.isin([9, 0]) if r['format'] == 'delta' else ~d.long; d['delay'] = (d.maxw - d.medw) > 250
    for k, v in dict(format=r['format'], run_type=r['run_type'], sf=int(r['sf']), mopt=mo, rep=int(r['rep'])).items(): d[k] = v
    d['k'] = d.b // KB[mo] * KB[mo] + KB[mo] / 2; D.append(d)
D = pd.concat(D); PA = []; PR = []
for var, X in (('all', D[D.reg]), ('without_delay', D[D.reg & ~D.delay])):
    print('\n================ variant:', var)
    for f in ('delta', 'iceberg'):
        g = X[(X.format == f) & (X.run_type == 'reference') & (X.sf == 500) & (X.mopt == 160000)]
        c = np.array([np.polyfit(h.groupby('k').append.median().index / 1000, h.groupby('k').append.median().values, 1) for _, h in g.groupby('rep')]); s = np.median(c[:, 0])
        T0 = {}
        for mo in KB:
            h = X[(X.format == f) & (X.run_type == 'reference') & (X.sf == 50) & (X.mopt == mo)]; lm = h.groupby('rep').agg(a=('append', 'median'), c=('b', 'median')); t = lm.a - s * lm.c / 1000; T0[mo] = t.median()
            PA.append(dict(variant=var, format=f, mopt=mo, T0=t.median(), T0_min=t.min(), T0_max=t.max(), s=s, s_min=c[:, 0].min(), s_max=c[:, 0].max(), T0_from_SF500=np.median(c[:, 1]) if mo == 160000 else np.nan))
        print('  %-7s s = %.1f (%.1f to %.1f) ms per 1000 commits | T0 from SF 50: %s | T0 from the fit at SF 500 / 160k: %.0f (%.0f to %.0f)' % (f, s, c[:, 0].min(), c[:, 0].max(), {k: round(v) for k, v in T0.items()}, np.median(c[:, 1]), c[:, 1].min(), c[:, 1].max()))
        for (m, sf, mo), g in X[X.format == f].groupby(['run_type', 'sf', 'mopt']):
            km = g.groupby(['rep', 'k']).append.median().reset_index(); km['fe'] = (km.append - (T0[mo] + s * km.k / 1000)) / (T0[mo] + s * km.k / 1000) * 100; e = km.groupby('rep').fe.median()
            PR.append(dict(variant=var, format=f, run_type=m, sf=sf, mopt=mo, dev=e.median(), dev_min=e.min(), dev_max=e.max(), check=('parameter cell' if (m == 'reference' and sf == 50) else 'without instrumentation, SF 500' if m == 'reference' else 'with instrumentation')))
PA = pd.DataFrame(PA); PA.to_csv(os.path.join(E, 'model3_parameter.csv'), index=False); PR = pd.DataFrame(PR); PR.to_csv(os.path.join(E, 'model3_check.csv'), index=False)
for var in ('all', 'without_delay'):
    x = PR[PR.variant == var]; print('\n-- check, variant', var); print(x[x.check != 'parameter cell'].drop(columns='variant').round(1).to_string(index=False))
    for f in ('delta', 'iceberg'):
        y = x[(x.format == f) & (x.check == 'with instrumentation')]; z = x[(x.format == f) & (x.check == 'without instrumentation, SF 500')]
        print('   %s: without instrumentation SF 500/160k %.1f %% | with instrumentation: %d of 12 within ±6 %%, range %.1f to %.1f %%, over 10 %%: %s' % (f, z['dev'].iloc[0], int((y['dev'].abs() <= 6).sum()), y['dev'].min(), y['dev'].max(), y[y['dev'].abs() > 10][['sf', 'mopt', 'dev']].round(0).values.tolist()))
print('\n=== Mean over all micro-batches, reference runs SF 500 / 160k: observed at the start and the end (per run, then median) and ratio of the mean of all to the mean of the regular ones')
for f in ('delta', 'iceberg'):
    g = D[(D.format == f) & (D.run_type == 'reference') & (D.sf == 500) & (D.mopt == 160000)]; o = []
    for rep, h in g.groupby('rep'):
        a = h[h.b <= 500]; e = h[h.b >= 8500]; o.append((a.append.mean(), e.append.mean(), a.trig.mean(), e.trig.mean(), h.append.mean() / h[h.reg].append.mean(), 160 / a.trig.mean() * 1000, 160 / e.trig.mean() * 1000, a.append.median(), e.append.median()))
    o = np.array(o); print('  ', f, 'append mean %.0f -> %.0f ms | trigger mean %.0f -> %.0f ms | all/regular %.3f (%.3f to %.3f) | throughput %.1f -> %.1f thousand/s | append median %.0f -> %.0f' % (np.median(o[:, 0]), np.median(o[:, 1]), np.median(o[:, 2]), np.median(o[:, 3]), np.median(o[:, 4]), o[:, 4].min(), o[:, 4].max(), np.median(o[:, 5]), np.median(o[:, 6]), np.median(o[:, 7]), np.median(o[:, 8])))
print('\n=== Mean from the relation, Delta Lake, reference runs SF 500 / 160k: T0 + s*c + (extra time position 9 + position 0) / 10 + share of delayed write tasks * their extra time')
g = D[(D.format == 'delta') & (D.run_type == 'reference') & (D.sf == 500) & (D.mopt == 160000)]; pa = PA[(PA.variant == 'without_delay') & (PA.format == 'delta') & (PA.mopt == 160000)].iloc[0]; T0, s = pa.T0, pa.s; o = []
for rep, h in g.groupby('rep'):
    base = h[h.reg & ~h.delay].groupby('k').append.median(); h = h.assign(more=h.append - h.k.map(base))
    x9 = h[h.pos == 9].groupby('k').more.median().dropna(); c9 = np.polyfit(x9.index / 1000, x9.values, 1); e0 = h[h.pos == 0].more.median(); r = h[h.reg]; o.append((c9[1], c9[0], e0, r.delay.mean(), r[r.delay].more.median()))
o = np.median(np.array(o), axis=0); print('   position 9: %.0f + %.0f * c | position 0: %.0f | delayed: share %.3f, extra time %.0f ms' % tuple(o))
for c in (0.25, 8.75):
    reg = T0 + s * c; avg = reg + (o[0] + o[1] * c + o[2]) / 10 + 0.8 * o[3] * o[4]; print('   c = %.2f thousand commits: regular %.0f ms, mean from the relation %.0f ms' % (c, reg, avg))
