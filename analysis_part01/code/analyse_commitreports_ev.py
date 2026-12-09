#!/usr/bin/env python3
"""Fassung mit Ankern aus dem Event Log in allen Laeufen (Weg a, 6.12.2026): erzeugt aus analyse_commitreports.py durch Ersetzen des Einlesens (daten_ev.lade) und der Ausgabenamen (Endung _ev). Rechnung unveraendert.
Commit-Dauer, die die Iceberg-Bibliothek im Driver-Log meldet (CommitReport, totalDuration), gegen die rekonstruierte Zeit nach dem Write; alle Iceberg-Laeufe mit vollstaendigem Driver-Log.
Eingabe: results/driverlog/commitreports/<kennung>.csv.gz (extract_commitreports.py), results/jobklassen/<kennung>.csv.gz.
Steigung je Lauf: Gerade durch die Klassenmediane (Klassen von 100 Commits, bei weniger als 800 Commits von 10). Zellenwert: Median der Laeufe der Zelle.
Ausgabe: commitreports_laeufe.csv, commitreports_zellen.csv und Text."""
import os, numpy as np, pandas as pd, warnings; warnings.filterwarnings('ignore')
import laufliste as L
import daten_ev as EV
E = L.ERGEBNISSE; pd.set_option('display.width', 260); pd.set_option('display.max_columns', 60)
def fit(g, y):
    n = g.batch.max(); w = 100 if n >= 800 else 10; c = g.assign(c=g.batch // w * w + w / 2).groupby('c')[y].median()
    if len(c) < 4: return np.nan, np.nan, np.nan, np.nan, np.nan
    s, a = np.polyfit(c.index, c.values, 1); return a, s * 1000, np.corrcoef(c.index, c.values)[0, 1] ** 2, c.iloc[0], c.iloc[-1]
Z = pd.read_csv(os.path.join(E, 'prozess_iceberg_zusammenfuehrungen.csv')); zk = [c for c in Z.columns if c in ('batch', 'micro_batch_id', 'b')][0]
R = []; A = []; MT = []
for r in sorted([r for r in L.laeufe() if r['format'] == 'iceberg'], key=lambda r: (r['messung'], r['sf'], r['mopt'], r['rep'])):
    f = os.path.join(E, 'driverlog', 'commitreports', r['kennung'] + '.csv.gz')
    if not os.path.exists(f): continue
    C = pd.read_csv(f); J = EV.lade(r, usecols=['batch', 'rc', 'append', 'preWrite', 'physWrite', 'postWrite', 'D_app'])
    z = C[C.tab == 'ziel']; d = dict(messung=r['messung'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], commits_log=len(z), seq_gleich_batch_plus_1=bool((z.seq == z.batch + 1).all()), doppelt=int(z.batch.duplicated().sum()), versuche_max=int(z.versuche.max()), dateien_neu_min=int(z.dateien_neu.min()), dateien_neu_max=int(z.dateien_neu.max()), dateien_neu_median=float(z.dateien_neu.median()))
    m = J.merge(z[['batch', 'commit_ms', 'dateien_neu', 'dateien', 'bytes']], on='batch', how='inner'); m = m[(m.batch > 0) & (m.rc > 0.6 * r['mopt'])].copy(); m['diff'] = m.postWrite - m.commit_ms
    d.update(n=len(m), anteil=len(m) / max(1, ((J.batch > 0) & (J.rc > 0.6 * r['mopt'])).sum()), commit_median=m.commit_ms.median(), post_median=m.postWrite.median(), diff_median=m['diff'].median(), diff_p05=m['diff'].quantile(.05), diff_p95=m['diff'].quantile(.95), diff_min=m['diff'].min(), diff_max=m['diff'].max(), r_je_batch=np.corrcoef(m.commit_ms, m.postWrite)[0, 1], anteil_commit=(m.commit_ms / m.postWrite).median())
    for y in ('commit_ms', 'postWrite', 'diff'):
        a, b, r2, e, l = fit(m, y); d[y + '_a'] = a; d[y + '_b'] = b; d[y + '_r2'] = r2; d[y + '_erste'] = e; d[y + '_letzte'] = l
    if r['messung'] == 'mit':
        zz = Z[(Z.sf == r['sf']) & (Z.mopt == r['mopt']) & (Z.rep == r['rep'])]; mm = m[m.batch.isin(zz[zk])]
        d.update(zusammenf=len(mm), zusammenf_commit_median=mm.commit_ms.median() if len(mm) else np.nan, zusammenf_post_median=mm.postWrite.median() if len(mm) else np.nan, zusammenf_diff_median=mm['diff'].median() if len(mm) else np.nan, zusammenf_diff_max=mm['diff'].abs().max() if len(mm) else np.nan)
        t = C[C.tab == 'metrik']
        if len(t): MT.append(dict(sf=r['sf'], mopt=r['mopt'], rep=r['rep'], n=len(t), seq_von=t.seq.min(), seq_bis=t.seq.max(), dateien_von=t.dateien.min(), dateien_bis=t.dateien.max(), commit_median=t.commit_ms.median(), commit_p95=t.commit_ms.quantile(.95), zeit=t.zeit.iloc[0][:8]))
    R.append(d); m['messung'] = r['messung']; m['sf'] = r['sf']; m['mopt'] = r['mopt']; m['rep'] = r['rep']; A.append(m)
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'commitreports_laeufe_ev.csv'), index=False); A = pd.concat(A, ignore_index=True)
num = [c for c in R.columns if c not in ('messung', 'sf', 'mopt', 'rep', 'seq_gleich_batch_plus_1')]; Zc = R.groupby(['messung', 'sf', 'mopt'])[num].median().reset_index(); Zc['laeufe'] = R.groupby(['messung', 'sf', 'mopt']).size().values; Zc.to_csv(os.path.join(E, 'commitreports_zellen_ev.csv'), index=False)
print('Laeufe mit Driver-Log und CommitReports:', R.groupby('messung').size().to_dict(), '| Micro-Batches zugeordnet:', A.groupby('messung').size().to_dict())
print('\n=== 1 Zuordnung und Inhalt der CommitReports der Zieltabelle')
print('    Sequenznummer = Batch + 1 in allen Laeufen:', bool(R.seq_gleich_batch_plus_1.all()), '| doppelte Batches:', int(R.doppelt.sum()), '| Anteil der ausgewerteten Batches mit CommitReport: Minimum %.4f' % R.anteil.min(), '| Versuche je Commit, Maximum:', int(R.versuche_max.max()), '| neue Datendateien je Commit: Minimum %d, Median %.0f, Maximum %d' % (R.dateien_neu_min.min(), R.dateien_neu_median.median(), R.dateien_neu_max.max()))
print('    neue Datendateien je Commit nach Batchgroesse (Anteil der Commits):'); print((A.groupby('mopt').dateien_neu.value_counts(normalize=True).unstack(fill_value=0) * 100).round(2).to_string())
print('\n=== 2 Zeit nach dem Write minus gemeldete Commit-Dauer je Micro-Batch (ms), je Zelle (Median der Laeufe): Median, 5. und 95. Perzentil; Korrelation je Batch; Anteil der Commit-Dauer an der Zeit nach dem Write')
print(Zc[['messung', 'sf', 'mopt', 'laeufe', 'n', 'post_median', 'commit_median', 'diff_median', 'diff_p05', 'diff_p95', 'r_je_batch', 'anteil_commit']].round(3).to_string(index=False))
print('    ueber alle Laeufe: Median der Differenz je Lauf %.1f bis %.1f ms; nach Messung:' % (R.diff_median.min(), R.diff_median.max()), R.groupby('messung').diff_median.agg(['min', 'median', 'max']).round(1).to_dict('index'))
print('\n=== 3 Steigung ms je 1000 Commits, Laeufe ab 800 Commits: gemeldete Commit-Dauer und Zeit nach dem Write; erste und letzte Klasse')
x = R[R.commits_log >= 800]; print(x[['messung', 'sf', 'mopt', 'rep', 'commit_ms_b', 'postWrite_b', 'diff_b', 'commit_ms_r2', 'commit_ms_erste', 'commit_ms_letzte', 'postWrite_erste', 'postWrite_letzte']].round(2).to_string(index=False))
print('    Zellen:'); print(Zc[Zc.commits_log >= 800][['messung', 'sf', 'mopt', 'laeufe', 'commit_ms_b', 'postWrite_b', 'diff_b', 'commit_ms_erste', 'commit_ms_letzte']].round(2).to_string(index=False))
print('\n=== 4 Hoehe mit und ohne Messung bei gleichem Tabellenzustand: Median der gemeldeten Commit-Dauer je Commit-Fenster (Median der Laufmediane), ms')
def fen(lo, hi, sel):
    g = A[(A.batch >= lo) & (A.batch <= hi) & sel]; return g.groupby(['messung', 'sf', 'mopt', 'rep']).commit_ms.median().groupby(level=[0, 1, 2]).median()
for lo, hi in ((1, 55), (100, 220), (500, 899)):
    v = fen(lo, hi, A.sf == 50).unstack('messung'); v['verh'] = v['mit'] / v['ohne']; v['diff'] = v['mit'] - v['ohne']; print('  SF 50, Commits %d-%d' % (lo, hi)); print(v.round(3).to_string())
for lo, hi in ((1, 899), (900, 2999), (3000, 5999), (6000, 8999)):
    v = fen(lo, hi, (A.sf == 500) & (A.mopt == 160000)).unstack('messung'); print('  SF 500/160k, Commits %d-%d:' % (lo, hi), v.round(1).to_dict('index'))
print('    alle Zellen mit Messung, Commits 1-55 (Zellenmediane):'); print(fen(1, 55, A.messung == 'mit').unstack('mopt').round(1).to_string())
print('\n=== 5 Commits mit Zusammenfuehrung der Manifeste (Laeufe mit Messung): gemeldete Commit-Dauer und Zeit nach dem Write, ms')
x = R[(R.messung == 'mit') & (R.zusammenf > 0)]; print(x[['sf', 'mopt', 'rep', 'zusammenf', 'zusammenf_commit_median', 'zusammenf_post_median', 'zusammenf_diff_median', 'zusammenf_diff_max']].round(1).to_string(index=False))
print('\n=== 6 Metriktabelle der Messung (ein Commit je Micro-Batch): Sequenznummer, Zahl der Datendateien, gemeldete Commit-Dauer (ms)')
print(pd.DataFrame(MT).sort_values('zeit').round(1).to_string(index=False))
print('\n=== 7 Metriktabelle: gemeldete Commit-Dauer innerhalb eines Laufs gegen die Sequenznummer; Steigung ms je 1000 Commits (Klassenmediane wie oben), erste und letzte Klasse; Laeufe ab 400 Commits')
M7 = []
for r in sorted([r for r in L.laeufe() if r['format'] == 'iceberg' and r['messung'] == 'mit'], key=lambda r: (r['sf'], r['mopt'], r['rep'])):
    f = os.path.join(E, 'driverlog', 'commitreports', r['kennung'] + '.csv.gz')
    if not os.path.exists(f): continue
    C = pd.read_csv(f); t = C[C.tab == 'metrik'].copy(); z = C[C.tab == 'ziel'].copy()
    if len(t) < 400: continue
    t['batch'] = t.seq - t.seq.min(); a, b, r2, e, l = fit(t, 'commit_ms'); a2, b2, r22, e2, l2 = fit(z, 'commit_ms')
    lang = t.commit_ms > 3 * t.commit_ms.rolling(201, center=True, min_periods=50).median()
    M7.append(dict(sf=r['sf'], mopt=r['mopt'], rep=r['rep'], tag=t.zeit.iloc[0][:8], n=len(t), seq_von=t.seq.min(), dateien_von=t.dateien.min(), dateien_neu=t.dateien_neu.median(), metrik_b=b, metrik_r2=r2, metrik_erste=e, metrik_letzte=l, ziel_b=b2, ziel_r2=r22, ziel_erste=e2, ziel_letzte=l2, metrik_lange=int(lang.sum()), metrik_lange_abstand=float(np.median(np.diff(t.batch[lang].values))) if lang.sum() > 2 else np.nan, metrik_lange_median=t.commit_ms[lang].median()))
M7 = pd.DataFrame(M7).sort_values(['tag', 'seq_von']); M7.to_csv(os.path.join(E, 'commitreports_metriktabelle_ev.csv'), index=False); print(M7.round(2).to_string(index=False))
