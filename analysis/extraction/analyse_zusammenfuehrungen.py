#!/usr/bin/env python3
# Commits des Iceberg-Kontexts, die Manifeste zusammenfuehren, vollstaendig gezaehlt:
# Zahl der Commits, die im Iceberg-Kontext Manifeste zusammenfuehren, vollstaendig gezaehlt.
# Enger gezaehlt: Commits, bei denen die Zahl der Manifeste faellt (d < 0).
# Gezaehlt werden auch Commits, bei denen die Zahl gleich bleibt (d = 0; zwei Manifeste werden zu einem, waehrend das neue hinzukommt), also d <= 0.
# Gegenprobe ueber die Gesamtgroesse der Manifeste und ueber die Auflistung des Ordners metadata der Tabelle des dritten Referenzlaufs
# (metriken/iceberg/iceberg_metadata_listing.txt; dort liegen 121 zusammengefuehrte Manifeste).
# Laeufe aus results/laeufe.csv; Anker aus dem Event Log (daten_ev.lade); Auswahl der Micro-Batches wie ueberall (batch > 0, Datensaetze > 0,6 x MOPT);
# langer Commit: T_postWrite > 3 x Median der umliegenden 201 Micro-Batches (zentriert, mindestens 20 Werte).
# Aendert nichts an vorhandenen Dateien. Ausgabe: results/analyse_zusammenfuehrungen_ausgabe.txt, results/zusammenfuehrungen_vollstaendig.csv
import os, re, glob, collections, numpy as np, pandas as pd, laufliste as L, daten_ev as EV
pd.set_option('display.width', 250)
E = L.ERGEBNISSE; M = L.METRIKEN
out = open(os.path.join(E, 'analyse_zusammenfuehrungen_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
LA = pd.read_csv(os.path.join(E, 'laeufe.csv')); ICE = [r for r in LA[LA.format == 'iceberg'].to_dict('records')]
assert len(ICE) == 48 and sum(r['messung'] == 'mit' for r in ICE) == 36

# ---------- A) Metrikdateien der 36 Laeufe mit interner Messung: Aenderung der Zahl der Manifeste je Commit
A = []
for r in ICE:
    j = EV.lade(r, ['batch', 'rc', 'postWrite', 'append', 'trig']); j = j[(j.batch > 0) & (j.rc > 0.6 * int(r['mopt']))].sort_values('batch').copy()
    if r['messung'] == 'mit':
        m = pd.read_csv(os.path.join(M, r['ordner'], r['metrikdatei']), usecols=['micro_batch_id', 'record_count', 'manifest_file_count', 'manifest_total_size_mib']).rename(columns={'micro_batch_id': 'batch', 'manifest_file_count': 'mf', 'manifest_total_size_mib': 'mib'}).sort_values('batch').reset_index(drop=True)
        assert m.batch.is_unique and (m.batch.diff().dropna() == 1).all(), r['ordner']
        m['mf_vor'] = m.mf.shift(1); m['mib_vor'] = m.mib.shift(1); m['d'] = m.mf - m.mf_vor; m['dmib'] = m.mib - m.mib_vor
        n0 = len(j); j = j.merge(m[['batch', 'record_count', 'mf', 'mib', 'mf_vor', 'mib_vor', 'd', 'dmib']], on='batch', how='left'); assert len(j) == n0 and j.d.notna().all(), r['ordner']
        assert ((j.record_count > 0.6 * int(r['mopt']))).all()
    else:
        for c in ('mf', 'mib', 'mf_vor', 'mib_vor', 'd', 'dmib'): j[c] = np.nan
    j['med'] = j.postWrite.rolling(201, center=True, min_periods=20).median(); j['lang'] = j.postWrite > 3 * j.med
    for k in ('messung', 'sf', 'mopt', 'rep'): j[k] = r[k] if k == 'messung' else int(r[k])
    A.append(j)
A = pd.concat(A, ignore_index=True); MI = A[A.messung == 'mit'].copy()
p('=== A) 36 Iceberg-Laeufe mit interner Messung: Aenderung d der Zahl der Manifeste gegenueber dem vorigen Micro-Batch')
p('ausgewertete Micro-Batches', len(MI), '| d = +1:', int((MI.d == 1).sum()), '| d < 0:', int((MI.d < 0).sum()), '| d = 0:', int((MI.d == 0).sum()), '| d > 1:', int((MI.d > 1).sum()))
assert ((MI.d <= 1)).all()
MI['alt'] = MI.d < 0; MI['neu'] = MI.d <= 0
# Gegenprobe ueber die Gesamtgroesse: ein Commit ohne Zusammenfuehrung vergroessert sie um ein neues Manifest
nor = MI[MI.d == 1].dmib; p('Zuwachs der Gesamtgroesse (MiB) bei d = +1: min %.3f, Median %.3f, max %.3f | bei d = 0: min %.3f, max %.3f | bei d < 0: min %.3f, max %.3f' % (nor.min(), nor.median(), nor.max(), MI[MI.d == 0].dmib.min(), MI[MI.d == 0].dmib.max(), MI[MI.d < 0].dmib.min(), MI[MI.d < 0].dmib.max()))
gr = MI.dmib < 0.006; p('Gegenprobe: Commits mit Zuwachs der Gesamtgroesse unter 0,006 MiB: %d | davon d <= 0: %d | d <= 0 mit Zuwachs ab 0,006 MiB: %d' % (int(gr.sum()), int((gr & MI.neu).sum()), int((MI.neu & ~gr).sum())))
p('\nZusammenfuehrende Commits: enger gezaehlt (d < 0) %d | vollstaendig (d <= 0) %d | Unterschied %d' % (MI.alt.sum(), MI.neu.sum(), MI.neu.sum() - MI.alt.sum()))
Z0 = MI[MI.d == 0]
p('Commits mit d = 0 je Lauf:'); p(Z0.groupby(['sf', 'mopt', 'rep']).agg(n=('batch', 'size'), micro_batches=('batch', lambda x: list(x)), manifeste_davor=('mf_vor', lambda x: sorted(set(x.astype(int)))), mib_davor_min=('mib_vor', 'min'), mib_davor_max=('mib_vor', 'max'), zuwachs_kib=('dmib', lambda x: round(x.mean() * 1024, 1)), postWrite_median=('postWrite', 'median'), lang=('lang', 'sum')).to_string())
ZN = MI[MI.neu].copy(); ZA = MI[MI.alt]
p('\nNach der Lage (vollstaendig): 99 bis 101 Manifeste davor: %d | weniger als 99: %d | mehr als 101: %d   (bisher %d | %d | %d)' % (ZN.mf_vor.between(99, 101).sum(), (ZN.mf_vor < 99).sum(), (ZN.mf_vor > 101).sum(), ZA.mf_vor.between(99, 101).sum(), (ZA.mf_vor < 99).sum(), (ZA.mf_vor > 101).sum()))
u = ZN[ZN.mf_vor < 99].copy(); u['abst'] = (u.mib_vor / 8.0 - (u.mib_vor / 8.0).round()).abs() * 8.0
p('Faelle mit weniger als 99 Manifesten: Gesamtgroesse davor %.3f bis %.3f MiB | naechstes Vielfaches von 8 MiB: %s | groesster Abstand dazu %.3f MiB | je (SF, MOPT): %s' % (u.mib_vor.min(), u.mib_vor.max(), (u.mib_vor / 8.0).round().value_counts().sort_index().to_dict(), u.abst.max(), u.groupby(['sf', 'mopt']).size().to_dict()))
p('Zahl der Manifeste davor bei den Faellen unter 99 (Wert: Faelle):', {int(k): int(v) for k, v in u.mf_vor.value_counts().sort_index().items()})
p('Langer Commit (T_postWrite > 3 x Median der umliegenden 201): %d von %d zusammenfuehrenden Commits (bisher %d von %d) | nicht lang: %s' % (ZN.lang.sum(), len(ZN), ZA.lang.sum(), len(ZA), ZN[~ZN.lang][['sf', 'mopt', 'rep', 'batch', 'd', 'mf_vor', 'postWrite', 'med']].to_dict('records')))
zz = pd.DataFrame(dict(zus_bisher=ZA.groupby(['sf', 'mopt']).size(), zus=ZN.groupby(['sf', 'mopt']).size(), commits=MI.groupby(['sf', 'mopt']).size())).fillna(0).astype(int); zz['commits_je_zus'] = (zz.commits / zz.zus.replace(0, np.nan)).round(1)
p('\nJe Zelle (Summe der drei Laeufe):'); p(zz.to_string())
p('Commits je zusammenfuehrendem Commit ueber alle 36 Laeufe: %.1f (bisher %.1f)' % (len(MI) / len(ZN), len(MI) / len(ZA)))
ZN[['sf', 'mopt', 'rep', 'batch', 'd', 'mf_vor', 'mib_vor', 'mf', 'mib', 'postWrite', 'lang']].to_csv(os.path.join(E, 'zusammenfuehrungen_vollstaendig.csv'), index=False)

# ---------- B) Dauer der zusammenfuehrenden Commits bei SF 500
p('\n=== B) SF 500, Laeufe mit interner Messung: Dauer eines zusammenfuehrenden Commits (T_postWrite, ms)')
for nm, zs in (('bisher (d < 0)', ZA), ('vollstaendig (d <= 0)', ZN), ('nur d = 0', Z0)):
    S = zs[zs.sf == 500]; p('  %-22s n %3d | p10 %.0f | Median %.0f | p90 %.0f | min %.0f | max %.0f' % (nm, len(S), S.postWrite.quantile(.1), S.postWrite.median(), S.postWrite.quantile(.9), S.postWrite.min(), S.postWrite.max()))
p('  uebrige Commits bei SF 500: Median %.0f ms (bisher %.0f)' % (MI[(MI.sf == 500) & ~MI.neu].postWrite.median(), MI[(MI.sf == 500) & ~MI.alt].postWrite.median()))
S = ZN[(ZN.sf == 500) & (ZN.mopt == 160000)]; p('  nur SF 500 / 160k (vollstaendig): n %d | p10 %.0f | Median %.0f | p90 %.0f' % (len(S), S.postWrite.quantile(.1), S.postWrite.median(), S.postWrite.quantile(.9)))

# ---------- C) Referenzlaeufe bei SF 500 / 160k: langer Commit an der Stelle einer Zusammenfuehrung der Laeufe mit interner Messung
p('\n=== C) SF 500 / 160k: Stellen der Zusammenfuehrungen und Vergleich mit den Laeufen ohne interne Messung')
for nm, zs in (('bisher (d < 0)', ZA), ('vollstaendig (d <= 0)', ZN)):
    P = {rep: np.array(sorted(g.batch)) for rep, g in zs[(zs.sf == 500) & (zs.mopt == 160000)].groupby('rep')}; m = P[1]
    p('%s: Zusammenfuehrungen je Lauf %s | Stellen in allen drei Laeufen gleich: %s | Commits je Zusammenfuehrung %.1f' % (nm, {k: len(v) for k, v in P.items()}, all(len(P[1]) == len(P[k]) and (P[1] == P[k]).all() for k in P), 8999 / len(m)))
    if not all(len(P[1]) == len(P[k]) and (P[1] == P[k]).all() for k in P):
        for k in P: p('   Lauf %d: nicht in Lauf 1: %s | nur in Lauf 1: %s' % (k, sorted(set(P[k]) - set(m)), sorted(set(m) - set(P[k]))))
    for sel in ('mit', 'ohne'):
        for rep, d in A[(A.messung == sel) & (A.sf == 500) & (A.mopt == 160000)].groupby('rep'):
            lb = np.array(d[d.lang].batch); tre = [x for x in lb if ((x - m >= 0) & (x - m <= 4)).any()]; gef = sum(1 for q in m if ((lb - q >= 0) & (lb - q <= 4)).any()); t = d[d.batch.isin(tre)]
            p('   %s Lauf %d: ausgewertet %d | lange Commits %d | Zusammenfuehrungen (von %d) mit langem Commit an der Stelle oder bis 4 Commits danach: %d | diese Micro-Batches: %d, Anteil an der Laufzeit %.2f %% | deren T_postWrite Median %.0f ms | uebrige %.0f ms' % (sel, rep, len(d), d.lang.sum(), len(m), gef, len(t), t.trig.sum() / d.trig.sum() * 100, t.postWrite.median(), d[~d.lang].postWrite.median()))
PN = np.array(sorted(ZN[(ZN.sf == 500) & (ZN.mopt == 160000) & (ZN.rep == 1)].batch)); P0 = np.array(sorted(Z0[(Z0.sf == 500) & (Z0.mopt == 160000) & (Z0.rep == 1)].batch))
p('Die acht zusaetzlichen Stellen (d = 0, Lauf 1 mit interner Messung): %s' % list(P0))
for sel in ('mit', 'ohne'):
    for rep, d in A[(A.messung == sel) & (A.sf == 500) & (A.mopt == 160000)].groupby('rep'):
        x = d[d.batch.isin(P0)]; p('   %s Lauf %d: T_postWrite an diesen Stellen %s | gleitender Median %s | lang: %d von %d' % (sel, rep, [int(v) for v in x.postWrite], [int(v) for v in x.med], int(x.lang.sum()), len(x)))

# ---------- D) Tabelle des dritten Referenzlaufs (Auflistung): Zeit der zusammengefuehrten Manifeste gegen die Zeit der Commits an den Stellen
p('\n=== D) Dritter Referenzlauf ohne interne Messung, SF 500 / 160k: Auflistung des Ordners metadata gegen die Stellen aus den Laeufen mit interner Messung')
T500 = '/iceberg_warehouse/LAKEHOUSE_TPCDS_SF500/store_sales_bronze/metadata/'; m1 = []
for ln in open(os.path.join(M, 'iceberg', 'iceberg_metadata_listing.txt'), encoding='utf-8'):
    t = ln.split(None, 7)
    if t[7].startswith(T500) and re.search(r'-m1\.avro$', t[7].strip()): m1.append(t[5] + ' ' + t[6])
f = glob.glob(os.path.join(E, 'driverlog', 'commitreports', 'B10_01_iceberg142_nometrics_r03_store_sales_sf500_mopt160000_*.csv.gz')); assert len(f) == 1
R = pd.read_csv(f[0]); R = R[R.tab == 'ziel'].copy(); R['minute'] = '20' + R.zeit.str.slice(0, 2) + '-' + R.zeit.str.slice(3, 5) + '-' + R.zeit.str.slice(6, 8) + ' ' + R.zeit.str.slice(9, 14)
for nm, pos in (('bisher (113 Stellen)', np.array(sorted(ZA[(ZA.sf == 500) & (ZA.mopt == 160000) & (ZA.rep == 1)].batch))), ('vollstaendig (121 Stellen)', PN)):
    a = pd.Series(m1).value_counts(); b = R[R.batch.isin(pos)].minute.value_counts(); J = pd.DataFrame(dict(liste=a, stellen=b)).fillna(0).sort_index(); J['kl'] = J.liste.cumsum(); J['ks'] = J.stellen.cumsum()
    p('  %-27s zusammengefuehrte Manifeste in der Auflistung %d | Stellen %d | Minuten mit gleicher Zahl %d von %d | kumuliert: groesster Unterschied %d, am Ende %d' % (nm, len(m1), len(pos), int((J.liste == J.stellen).sum()), len(J), int((J.kl - J.ks).abs().max()), int(J.kl.iloc[-1] - J.ks.iloc[-1])))
x = R[R.batch.isin(PN)]; y = R[(R.batch > 0) & (R.ds_neu > 0.6 * 160000) & ~R.batch.isin(PN)]
p('  Commit-Dauer laut Bibliothek in diesem Lauf an den 121 Stellen: p10 %.0f | Median %.0f | p90 %.0f ms | an den acht zusaetzlichen Stellen: %s | uebrige Commits Median %.0f ms' % (x.commit_ms.quantile(.1), x.commit_ms.median(), x.commit_ms.quantile(.9), [int(v) for v in R[R.batch.isin(P0)].commit_ms], y.commit_ms.median()))

# ---------- E) Aussage in 4.3.1: Unterschied zwischen T_postWrite und der Commit-Dauer laut Bibliothek, auch in den zusammenfuehrenden Commits
p('\n=== E) T_postWrite minus Commit-Dauer laut Bibliothek in den zusammenfuehrenden Commits (Laeufe mit interner Messung und vollstaendigem Driver-Log)')
B = pd.read_csv(os.path.join(E, 'driverlog', 'commitreports_bestand.csv')); n = 0; DD = []
for r in ICE:
    if r['messung'] != 'mit': continue
    cf = os.path.join(E, 'driverlog', 'commitreports', r['kennung'] + '.csv.gz')
    if not os.path.exists(cf): continue
    c = pd.read_csv(cf); c = c[c.tab == 'ziel'][['batch', 'commit_ms']]; h = MI[(MI.sf == int(r['sf'])) & (MI.mopt == int(r['mopt'])) & (MI.rep == int(r['rep']))].merge(c, on='batch', how='inner'); h['diff'] = h.postWrite - h.commit_ms; n += 1; DD.append(h)
DD = pd.concat(DD, ignore_index=True); zd = DD[DD.neu]; z0 = DD[DD.d == 0]
p('Laeufe mit interner Messung und Commit-Berichten: %d | zusammenfuehrende Commits darin: %d (davon d = 0: %d)' % (n, len(zd), len(z0)))
p('Unterschied (ms): alle Commits Median %.1f | zusammenfuehrende Median %.1f, p10 %.1f, p90 %.1f | d = 0: Median %s, min %s, max %s' % (DD['diff'].median(), zd['diff'].median(), zd['diff'].quantile(.1), zd['diff'].quantile(.9), ('%.1f' % z0['diff'].median()) if len(z0) else '-', ('%.1f' % z0['diff'].min()) if len(z0) else '-', ('%.1f' % z0['diff'].max()) if len(z0) else '-'))
h1 = zd[zd.batch <= zd.groupby(['sf', 'mopt', 'rep']).batch.transform('median')]['diff'].median(); h2 = zd[zd.batch > zd.groupby(['sf', 'mopt', 'rep']).batch.transform('median')]['diff'].median()
p('zusammenfuehrende Commits, erste gegen zweite Haelfte eines Laufs: Median %.1f gegen %.1f ms' % (h1, h2))
out.close()
