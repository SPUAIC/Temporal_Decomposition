#!/usr/bin/env python3
# Commits of the Iceberg context that merge manifests, counted completely:
# Number of commits that merge manifests in the Iceberg context, counted completely.
# Narrow count: commits in which the number of manifests falls (d < 0).
# Commits in which the number stays equal are counted too (d = 0; two manifests become one while the new one is added), i.e. d <= 0.
# Cross-check via the total size of the manifests and via the listing of the metadata folder of the table of the third reference run
# (<metrics>/iceberg/iceberg_metadata_listing.txt; it holds 121 merged manifests).
# Runs from results/runs.csv; anchors from the event log (data_ev.load); selection of the micro-batches as everywhere (batch > 0, records > 0.6 x MOPT);
# long commit: T_postWrite > 3 x median of the surrounding 201 micro-batches (centred, at least 20 values).
# Changes no existing file. Output: results/analyse_merges_output.txt, results/merges_complete.csv
import os, re, glob, collections, numpy as np, pandas as pd, run_list as L, data_ev as EV
pd.set_option('display.width', 250)
E = L.RESULTS; M = L.METRICS
out = open(os.path.join(E, 'analyse_merges_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
LA = pd.read_csv(os.path.join(E, 'runs.csv')); ICE = [r for r in LA[LA.format == 'iceberg'].to_dict('records')]
assert len(ICE) == 48 and sum(r['run_type'] == 'instrumented' for r in ICE) == 36

# ---------- A) metrics files of the 36 instrumented runs: change of the number of manifests per commit
A = []
for r in ICE:
    j = EV.load(r, ['batch', 'rc', 'postWrite', 'append', 'trig']); j = j[(j.batch > 0) & (j.rc > 0.6 * int(r['mopt']))].sort_values('batch').copy()
    if r['run_type'] == 'instrumented':
        m = pd.read_csv(os.path.join(M, r['run_folder'], r['metrics_file']), usecols=['micro_batch_id', 'record_count', 'manifest_file_count', 'manifest_total_size_mib']).rename(columns={'micro_batch_id': 'batch', 'manifest_file_count': 'mf', 'manifest_total_size_mib': 'mib'}).sort_values('batch').reset_index(drop=True)
        assert m.batch.is_unique and (m.batch.diff().dropna() == 1).all(), r['run_folder']
        m['mf_before'] = m.mf.shift(1); m['mib_before'] = m.mib.shift(1); m['d'] = m.mf - m.mf_before; m['dmib'] = m.mib - m.mib_before
        n0 = len(j); j = j.merge(m[['batch', 'record_count', 'mf', 'mib', 'mf_before', 'mib_before', 'd', 'dmib']], on='batch', how='left'); assert len(j) == n0 and j.d.notna().all(), r['run_folder']
        assert ((j.record_count > 0.6 * int(r['mopt']))).all()
    else:
        for c in ('mf', 'mib', 'mf_before', 'mib_before', 'd', 'dmib'): j[c] = np.nan
    j['med'] = j.postWrite.rolling(201, center=True, min_periods=20).median(); j['long'] = j.postWrite > 3 * j.med
    for k in ('run_type', 'sf', 'mopt', 'rep'): j[k] = r[k] if k == 'run_type' else int(r[k])
    A.append(j)
A = pd.concat(A, ignore_index=True); MI = A[A.run_type == 'instrumented'].copy()
p('=== A) 36 instrumented Iceberg runs: change d of the number of manifests against the previous micro-batch')
p('evaluated micro-batches', len(MI), '| d = +1:', int((MI.d == 1).sum()), '| d < 0:', int((MI.d < 0).sum()), '| d = 0:', int((MI.d == 0).sum()), '| d > 1:', int((MI.d > 1).sum()))
assert ((MI.d <= 1)).all()
MI['old'] = MI.d < 0; MI['new'] = MI.d <= 0
# cross-check via the total size: a commit without merge increases it by one new manifest
nor = MI[MI.d == 1].dmib; p('increase of the total size (MiB) at d = +1: min %.3f, median %.3f, max %.3f | at d = 0: min %.3f, max %.3f | at d < 0: min %.3f, max %.3f' % (nor.min(), nor.median(), nor.max(), MI[MI.d == 0].dmib.min(), MI[MI.d == 0].dmib.max(), MI[MI.d < 0].dmib.min(), MI[MI.d < 0].dmib.max()))
gr = MI.dmib < 0.006; p('Cross-check: commits with an increase of the total size below 0.006 MiB: %d | of which d <= 0: %d | d <= 0 with an increase from 0.006 MiB: %d' % (int(gr.sum()), int((gr & MI.new).sum()), int((MI.new & ~gr).sum())))
p('\nMerging commits: narrow count (d < 0) %d | complete (d <= 0) %d | difference %d' % (MI.old.sum(), MI.new.sum(), MI.new.sum() - MI.old.sum()))
Z0 = MI[MI.d == 0]
p('Commits with d = 0 per run:'); p(Z0.groupby(['sf', 'mopt', 'rep']).agg(n=('batch', 'size'), micro_batches=('batch', lambda x: list(x)), manifeste_before=('mf_before', lambda x: sorted(set(x.astype(int)))), mib_before_min=('mib_before', 'min'), mib_before_max=('mib_before', 'max'), increase_kib=('dmib', lambda x: round(x.mean() * 1024, 1)), postWrite_median=('postWrite', 'median'), long=('long', 'sum')).to_string())
ZN = MI[MI.new].copy(); ZA = MI[MI.old]
p('\nBy position (complete): 99 to 101 manifests before: %d | fewer than 99: %d | more than 101: %d   (narrow count %d | %d | %d)' % (ZN.mf_before.between(99, 101).sum(), (ZN.mf_before < 99).sum(), (ZN.mf_before > 101).sum(), ZA.mf_before.between(99, 101).sum(), (ZA.mf_before < 99).sum(), (ZA.mf_before > 101).sum()))
u = ZN[ZN.mf_before < 99].copy(); u['dist'] = (u.mib_before / 8.0 - (u.mib_before / 8.0).round()).abs() * 8.0
p('Cases with fewer than 99 manifests: total size before %.3f to %.3f MiB | next multiple of 8 MiB: %s | largest distance to it %.3f MiB | per (SF, MOPT): %s' % (u.mib_before.min(), u.mib_before.max(), (u.mib_before / 8.0).round().value_counts().sort_index().to_dict(), u.dist.max(), u.groupby(['sf', 'mopt']).size().to_dict()))
p('Number of manifests before in the cases below 99 (value: cases):', {int(k): int(v) for k, v in u.mf_before.value_counts().sort_index().items()})
p('Long commit (T_postWrite > 3 x median of the surrounding 201): %d of %d merging commits (narrow count %d of %d) | not long: %s' % (ZN.long.sum(), len(ZN), ZA.long.sum(), len(ZA), ZN[~ZN.long][['sf', 'mopt', 'rep', 'batch', 'd', 'mf_before', 'postWrite', 'med']].to_dict('records')))
zz = pd.DataFrame(dict(zus_previous=ZA.groupby(['sf', 'mopt']).size(), zus=ZN.groupby(['sf', 'mopt']).size(), commits=MI.groupby(['sf', 'mopt']).size())).fillna(0).astype(int); zz['commits_per_zus'] = (zz.commits / zz.zus.replace(0, np.nan)).round(1)
p('\nPer cell (sum of the three runs):'); p(zz.to_string())
p('Commits per merging commit over all 36 runs: %.1f (narrow count %.1f)' % (len(MI) / len(ZN), len(MI) / len(ZA)))
ZN[['sf', 'mopt', 'rep', 'batch', 'd', 'mf_before', 'mib_before', 'mf', 'mib', 'postWrite', 'long']].to_csv(os.path.join(E, 'merges_complete.csv'), index=False)

# ---------- B) duration of the merging commits at SF 500
p('\n=== B) SF 500, instrumented runs: duration of a merging commit (T_postWrite, ms)')
for nm, zs in (('narrow count (d < 0)', ZA), ('complete (d <= 0)', ZN), ('only d = 0', Z0)):
    S = zs[zs.sf == 500]; p('  %-22s n %3d | p10 %.0f | Median %.0f | p90 %.0f | min %.0f | max %.0f' % (nm, len(S), S.postWrite.quantile(.1), S.postWrite.median(), S.postWrite.quantile(.9), S.postWrite.min(), S.postWrite.max()))
p('  other commits at SF 500: median %.0f ms (narrow count %.0f)' % (MI[(MI.sf == 500) & ~MI.new].postWrite.median(), MI[(MI.sf == 500) & ~MI.old].postWrite.median()))
S = ZN[(ZN.sf == 500) & (ZN.mopt == 160000)]; p('  only SF 500 / 160k (complete): n %d | p10 %.0f | median %.0f | p90 %.0f' % (len(S), S.postWrite.quantile(.1), S.postWrite.median(), S.postWrite.quantile(.9)))

# ---------- C) reference runs at SF 500 / 160k: long commit at the place of a merge of the instrumented runs
p('\n=== C) SF 500 / 160k: places of the merges and comparison with the runs without in-process instrumentation')
for nm, zs in (('narrow count (d < 0)', ZA), ('complete (d <= 0)', ZN)):
    P = {rep: np.array(sorted(g.batch)) for rep, g in zs[(zs.sf == 500) & (zs.mopt == 160000)].groupby('rep')}; m = P[1]
    p('%s: merges per run %s | places equal in all three runs: %s | commits per merge %.1f' % (nm, {k: len(v) for k, v in P.items()}, all(len(P[1]) == len(P[k]) and (P[1] == P[k]).all() for k in P), 8999 / len(m)))
    if not all(len(P[1]) == len(P[k]) and (P[1] == P[k]).all() for k in P):
        for k in P: p('   run %d: not in run 1: %s | only in run 1: %s' % (k, sorted(set(P[k]) - set(m)), sorted(set(m) - set(P[k]))))
    for sel in ('instrumented', 'reference'):
        for rep, d in A[(A.run_type == sel) & (A.sf == 500) & (A.mopt == 160000)].groupby('rep'):
            lb = np.array(d[d.long].batch); tre = [x for x in lb if ((x - m >= 0) & (x - m <= 4)).any()]; gef = sum(1 for q in m if ((lb - q >= 0) & (lb - q <= 4)).any()); t = d[d.batch.isin(tre)]
            p('   %s run %d: evaluated %d | long commits %d | merges (of %d) with a long commit at the place or up to 4 commits after: %d | these micro-batches: %d, share of the run time %.2f %% | their T_postWrite median %.0f ms | others %.0f ms' % (sel, rep, len(d), d.long.sum(), len(m), gef, len(t), t.trig.sum() / d.trig.sum() * 100, t.postWrite.median(), d[~d.long].postWrite.median()))
PN = np.array(sorted(ZN[(ZN.sf == 500) & (ZN.mopt == 160000) & (ZN.rep == 1)].batch)); P0 = np.array(sorted(Z0[(Z0.sf == 500) & (Z0.mopt == 160000) & (Z0.rep == 1)].batch))
p('The eight additional places (d = 0, run 1 with in-process instrumentation): %s' % list(P0))
for sel in ('instrumented', 'reference'):
    for rep, d in A[(A.run_type == sel) & (A.sf == 500) & (A.mopt == 160000)].groupby('rep'):
        x = d[d.batch.isin(P0)]; p('   %s run %d: T_postWrite at these places %s | rolling median %s | long: %d of %d' % (sel, rep, [int(v) for v in x.postWrite], [int(v) for v in x.med], int(x.long.sum()), len(x)))

# ---------- D) table of the third reference run (listing): time of the merged manifests against the time of the commits at the places
p('\n=== D) Third reference run without in-process instrumentation, SF 500 / 160k: listing of the metadata folder against the places from the instrumented runs')
T500 = '/iceberg_warehouse/LAKEHOUSE_TPCDS_SF500/store_sales_bronze/metadata/'; m1 = []
for ln in open(os.path.join(M, 'iceberg', 'iceberg_metadata_listing.txt'), encoding='utf-8'):
    t = ln.split(None, 7)
    if t[7].startswith(T500) and re.search(r'-m1\.avro$', t[7].strip()): m1.append(t[5] + ' ' + t[6])
f = glob.glob(os.path.join(E, 'driverlog', 'commitreports', 'B10_01_iceberg142_nometrics_r03_store_sales_sf500_mopt160000_*.csv.gz')); assert len(f) == 1
R = pd.read_csv(f[0]); R = R[R.tab == 'target'].copy(); R['minute'] = '20' + R.tstamp.str.slice(0, 2) + '-' + R.tstamp.str.slice(3, 5) + '-' + R.tstamp.str.slice(6, 8) + ' ' + R.tstamp.str.slice(9, 14)
for nm, pos in (('narrow count (113 places)', np.array(sorted(ZA[(ZA.sf == 500) & (ZA.mopt == 160000) & (ZA.rep == 1)].batch))), ('complete (121 places)', PN)):
    a = pd.Series(m1).value_counts(); b = R[R.batch.isin(pos)].minute.value_counts(); J = pd.DataFrame(dict(lst=a, places=b)).fillna(0).sort_index(); J['kl'] = J.lst.cumsum(); J['ks'] = J.places.cumsum()
    p('  %-27s merged manifests in the listing %d | places %d | minutes with equal count %d of %d | cumulative: largest difference %d, at the end %d' % (nm, len(m1), len(pos), int((J.lst == J.places).sum()), len(J), int((J.kl - J.ks).abs().max()), int(J.kl.iloc[-1] - J.ks.iloc[-1])))
x = R[R.batch.isin(PN)]; y = R[(R.batch > 0) & (R.ds_new > 0.6 * 160000) & ~R.batch.isin(PN)]
p('  commit duration according to the library in this run at the 121 places: p10 %.0f | median %.0f | p90 %.0f ms | at the eight additional places: %s | other commits median %.0f ms' % (x.commit_ms.quantile(.1), x.commit_ms.median(), x.commit_ms.quantile(.9), [int(v) for v in R[R.batch.isin(P0)].commit_ms], y.commit_ms.median()))

# ---------- E) statement in 4.3.1: difference between T_postWrite and the commit duration according to the library, also in the merging commits
p('\n=== E) T_postWrite minus commit duration according to the library in the merging commits (instrumented runs with a complete driver log)')
B = pd.read_csv(os.path.join(E, 'driverlog', 'commitreports_existing.csv')); n = 0; DD = []
for r in ICE:
    if r['run_type'] != 'instrumented': continue
    cf = os.path.join(E, 'driverlog', 'commitreports', r['run_key'] + '.csv.gz')
    if not os.path.exists(cf): continue
    c = pd.read_csv(cf); c = c[c.tab == 'target'][['batch', 'commit_ms']]; h = MI[(MI.sf == int(r['sf'])) & (MI.mopt == int(r['mopt'])) & (MI.rep == int(r['rep']))].merge(c, on='batch', how='inner'); h['diff'] = h.postWrite - h.commit_ms; n += 1; DD.append(h)
DD = pd.concat(DD, ignore_index=True); zd = DD[DD.new]; z0 = DD[DD.d == 0]
p('Instrumented runs with commit reports: %d | merging commits in them: %d (of which d = 0: %d)' % (n, len(zd), len(z0)))
p('Difference (ms): all commits median %.1f | merging median %.1f, p10 %.1f, p90 %.1f | d = 0: median %s, min %s, max %s' % (DD['diff'].median(), zd['diff'].median(), zd['diff'].quantile(.1), zd['diff'].quantile(.9), ('%.1f' % z0['diff'].median()) if len(z0) else '-', ('%.1f' % z0['diff'].min()) if len(z0) else '-', ('%.1f' % z0['diff'].max()) if len(z0) else '-'))
h1 = zd[zd.batch <= zd.groupby(['sf', 'mopt', 'rep']).batch.transform('median')]['diff'].median(); h2 = zd[zd.batch > zd.groupby(['sf', 'mopt', 'rep']).batch.transform('median')]['diff'].median()
p('merging commits, first against second half of a run: median %.1f against %.1f ms' % (h1, h2))
out.close()
