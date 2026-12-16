#!/usr/bin/env python3
"""Mehrwert der Messung im Prozess: (1) Zustandsgroessen der Tabelle gegen die Abschnitte des Appends (RQ2),
(2) selbst berichteter Aufwand und bereinigte Batchdauer gegen die Kontrolllaeufe (RQ3, RQ4).
Quellen: metrics_ingestion*.csv je Lauf mit Messung, results/jobklassen (Zerlegung), results/batches_ohne (Kontrolllaeufe).
Zellenwert = Median der Laufwerte; Spanne = Minimum und Maximum der Laeufe. Schreibt results/prozess_*.csv."""
import os, glob, sys, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
pd.set_option('display.width', 260); pd.set_option('display.max_columns', 60); pd.set_option('display.max_rows', 300); E = L.ERGEBNISSE; WURZEL = os.path.dirname(os.path.dirname(E)) if os.path.isdir(os.path.join(os.path.dirname(os.path.dirname(E)), 'iceberg')) else os.path.dirname(E)
while not os.path.isdir(os.path.join(WURZEL, 'iceberg')): WURZEL = os.path.dirname(WURZEL)
NUR = sys.argv[1] if len(sys.argv) > 1 else 'alle'
M = ['manifest_file_count', 'manifest_total_size_mib', 'metadata_commit_duration_ms', 'data_write_duration_ms', 'commit_overhead_ratio', 'spark_duration_triggerExecution_ms', 'spark_duration_addBatch_ms', 'spark_net_triggerExec_ms', 'spark_net_addBatch_ms', 'spark_internal_overhead_ms', 'metrics_overhead_ms', 'metrics_overhead_in_foreachBatch_ms', 'metrics_function_wall_ms', 'metrics_alignment_wait_ms', 'trigger_total_wall_ms', 'processed_records_per_sec', 'input_records_per_sec', 'batch_scheduling_delay_ms', 'avg_file_size_mib', 'file_count_output', 'compression_ratio', 'record_count']
D = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    r = dict(r, sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']))
    if NUR == 'kern' and not (r['sf'] == 50 or (r['sf'] == 500 and r['mopt'] == 160000)): continue
    f = glob.glob(os.path.join(WURZEL, r['ordner'], 'metrics_ingestion*.csv'))
    if not f: print('keine Metrikdatei', r['ordner']); continue
    m = pd.read_csv(f[0], usecols=lambda c: c in M + ['micro_batch_id']).rename(columns={'micro_batch_id': 'batch'})
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'trig', 'addBatch', 'append', 'preWrite', 'physWrite', 'postWrite', 'w_max', 'w_med'])
    d = j.merge(m, on='batch', how='left'); d = d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])].sort_values('batch').copy()
    for k in ['format', 'sf', 'mopt', 'rep']: d[k] = r[k]
    d['lang'] = d.postWrite > 3 * d.postWrite.rolling(201, center=True, min_periods=20).median(); d['dmf'] = d.manifest_file_count.diff(); D.append(d)
D = pd.concat(D, ignore_index=True); G = ['format', 'sf', 'mopt']; print('Laeufe mit Messung', D.groupby(G + ['rep']).ngroups, '| Batches', len(D), '| ohne Metrikzeile', int(D.record_count.isna().sum()))
def med3(x, cols, by=G): q = x.groupby(by + ['rep'])[cols].median().groupby(level=list(range(len(by)))); return q.median()
print('\n=== 1 Zustandsgroessen: Wertebereich je Format (alle Laeufe)'); print(D.groupby('format')[['manifest_file_count', 'manifest_total_size_mib', 'avg_file_size_mib', 'file_count_output', 'compression_ratio']].agg(['min', 'median', 'max', 'nunique']).round(3).T.to_string())
print('\n=== 1a Iceberg: Zeit nach dem Write gegen Zustandsgroessen, je Lauf (Batches ohne langen Commit)')
R = []
for (sf, mopt, rep), g in D[D.format == 'iceberg'].groupby(['sf', 'mopt', 'rep']):
    h = g[~g.lang & g.manifest_total_size_mib.notna()]
    if len(h) < 50: continue
    X = np.column_stack([np.ones(len(h)), h.manifest_total_size_mib, h.manifest_file_count]); b, *_ = np.linalg.lstsq(X, h.postWrite, rcond=None); r2 = 1 - ((h.postWrite - X @ b) ** 2).sum() / ((h.postWrite - h.postWrite.mean()) ** 2).sum()
    R.append(dict(sf=sf, mopt=mopt, rep=rep, n=len(h), commits=g.batch.max(), mib_ende=g.manifest_total_size_mib.max(), mib_je_1000_commits=np.polyfit(h.batch, h.manifest_total_size_mib, 1)[0] * 1000, a=b[0], ms_je_mib=b[1], ms_je_manifest=b[2], r2=r2, r_groesse=np.corrcoef(h.manifest_total_size_mib, h.postWrite)[0, 1], r_commits=np.corrcoef(h.batch, h.postWrite)[0, 1], lange=int(g.lang.sum()), lange_mit_abfall=int((g.lang & (g.dmf < -20)).sum()), abfaelle=int((g.dmf < -20).sum()), mf_vor_lang=g.manifest_file_count.shift(1)[g.lang].median(), mf_bei_lang=g.manifest_file_count[g.lang].median()))
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'prozess_iceberg_zustand.csv'), index=False); print(R.round(3).to_string(index=False))
print('    Median je Zelle:'); print(R.groupby(['sf', 'mopt'])[['mib_ende', 'mib_je_1000_commits', 'a', 'ms_je_mib', 'ms_je_manifest', 'r2', 'lange', 'lange_mit_abfall', 'abfaelle']].median().round(3).to_string())
x = D[(D.format == 'iceberg') & (D.sf == 500) & (D.mopt == 160000) & (D.rep == 1)]
print('\n    Iceberg SF 500/160k r1: lange Commits und Zahl der Manifeste davor/dabei (erste 12, dann um 2863-3150):'); print(x[x.lang].assign(vor=x.manifest_file_count.shift(1))[['batch', 'postWrite', 'vor', 'manifest_file_count', 'manifest_total_size_mib', 'metadata_commit_duration_ms']].iloc[list(range(12)) + list(range(22, 44))].round(1).to_string(index=False))
print('    Zeit nach dem Write der langen Commits gegen Gesamtgroesse der Manifeste: r =', round(np.corrcoef(x[x.lang].manifest_total_size_mib, x[x.lang].postWrite)[0, 1], 3), '| Steigung ms je MiB', round(np.polyfit(x[x.lang].manifest_total_size_mib, x[x.lang].postWrite, 1)[0], 1))
print('\n=== 1b Delta: was die Zustandsgroessen enthalten (SF 500/160k r1), Position im Zehnerzyklus'); y = D[(D.format == 'delta') & (D.sf == 500) & (D.mopt == 160000) & (D.rep == 1)]
print(y.groupby(y.batch % 10)[['manifest_file_count', 'manifest_total_size_mib', 'postWrite', 'metadata_commit_duration_ms', 'data_write_duration_ms']].median().round(2).to_string()); print('    je 1000 Commits:', y.assign(k=y.batch // 1000).groupby('k')[['manifest_file_count', 'manifest_total_size_mib', 'preWrite']].median().round(2).to_dict('list'))
# Kontrolllaeufe
C = []
for r in [r for r in L.laeufe() if r['messung'] == 'ohne']:
    r = dict(r, sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep'])); c = pd.read_csv(os.path.join(E, 'batches_ohne', r['kennung'] + '.csv')).rename(columns={'b': 'batch'}); c = c[(c.batch > 0) & (c.rows > 0.6 * r['mopt'])].copy()
    for k in ['format', 'sf', 'mopt', 'rep']: c[k] = r[k]
    C.append(c)
C = pd.concat(C, ignore_index=True)
print('\n=== 2 Selbst berichteter Aufwand und bereinigte Batchdauer gegen die Kontrolllaeufe (Mediane, ms)')
Z = med3(D, ['trig', 'addBatch', 'append', 'spark_duration_triggerExecution_ms', 'spark_net_triggerExec_ms', 'spark_net_addBatch_ms', 'metrics_overhead_ms', 'metrics_overhead_in_foreachBatch_ms', 'metrics_alignment_wait_ms', 'trigger_total_wall_ms', 'processed_records_per_sec', 'input_records_per_sec', 'rc']); K = med3(C, ['trig', 'addBatch', 'append', 'rows']).add_suffix('_ohne')
V = Z.join(K, how='inner'); V['aufwand_tatsaechlich'] = V.trig - V.trig_ohne; V['verh_bereinigt_trig'] = V.spark_net_triggerExec_ms / V.trig_ohne; V['verh_bereinigt_addBatch'] = V.spark_net_addBatch_ms / V.addBatch_ohne; V['verh_aufwand'] = V.metrics_overhead_in_foreachBatch_ms / V.aufwand_tatsaechlich; V['kds_ohne'] = V.rows_ohne / V.trig_ohne; V['kds_processed'] = V.processed_records_per_sec / 1000; V['kds_input'] = V.input_records_per_sec / 1000; V['kds_bereinigt'] = V.rc / V.spark_net_triggerExec_ms
V.to_csv(os.path.join(E, 'prozess_bereinigung.csv')); print(V[['trig', 'trig_ohne', 'aufwand_tatsaechlich', 'metrics_overhead_ms', 'metrics_overhead_in_foreachBatch_ms', 'verh_aufwand', 'spark_net_triggerExec_ms', 'verh_bereinigt_trig', 'spark_net_addBatch_ms', 'addBatch_ohne', 'verh_bereinigt_addBatch', 'append', 'append_ohne', 'kds_ohne', 'kds_bereinigt', 'kds_processed', 'kds_input']].round(2).to_string())
print('\n=== 2a SF 500/160k je Commit-Fenster'); W = []
for lo, hi in [(1, 899), (900, 2999), (3000, 5999), (6000, 8999)]:
    z = med3(D[(D.sf == 500) & (D.mopt == 160000) & (D.batch >= lo) & (D.batch <= hi)], ['trig', 'spark_net_triggerExec_ms', 'metrics_overhead_in_foreachBatch_ms', 'metrics_overhead_ms'], ['format']); k = med3(C[(C.sf == 500) & (C.batch >= lo) & (C.batch <= hi)], ['trig'], ['format']).add_suffix('_ohne'); w = z.join(k); w['fenster'] = '%d-%d' % (lo, hi); w['aufwand_tatsaechlich'] = w.trig - w.trig_ohne; w['verh_bereinigt'] = w.spark_net_triggerExec_ms / w.trig_ohne; W.append(w.reset_index())
W = pd.concat(W); W.to_csv(os.path.join(E, 'prozess_bereinigung_sf500.csv'), index=False); print(W.sort_values(['format', 'fenster']).round(2).to_string(index=False))
print('\n=== 3 Berichtete Aufteilung gegen Zerlegung (alle Zellen, Median der Batchdifferenzen, ms)'); D['d_write'] = D.data_write_duration_ms - D.physWrite; D['d_write_pp'] = D.data_write_duration_ms - D.preWrite - D.physWrite; D['d_commit'] = D.metadata_commit_duration_ms - D.postWrite; print(D.groupby('format')[['d_write', 'd_write_pp', 'd_commit', 'metadata_commit_duration_ms', 'postWrite']].describe(percentiles=[.05, .5, .95]).round(1).T.to_string())
print('\n=== 4 Iceberg, alle Laeufe: Commits mit Abfall der Manifestzahl (Zusammenfuehrung) - Zeit nach dem Write gegen Gesamtgroesse der Manifeste')
I = D[D.format == 'iceberg'].copy(); I['mf_vor'] = I.groupby(['sf', 'mopt', 'rep']).manifest_file_count.shift(1); I['mib_vor'] = I.groupby(['sf', 'mopt', 'rep']).manifest_total_size_mib.shift(1); Z4 = I[I.dmf < -20]
print('    Abfaelle gesamt', len(Z4), '| davon als langer Commit erkannt', int(Z4.lang.sum()), '| Manifestzahl davor: Anteil = 99:', round((Z4.mf_vor == 99).mean(), 3), '| danach Median', Z4.manifest_file_count.median())
print('    Abfaelle je Lauf im Verhaeltnis zu Commits/99:', (I.groupby(['sf', 'mopt', 'rep']).apply(lambda g: (g.dmf < -20).sum() / (g.batch.max() / 99))).groupby(level=[0, 1]).median().round(2).to_dict())
for mopt, g in Z4.groupby('mopt'):
    s, a = np.polyfit(g.mib_vor, g.postWrite, 1); print('    MOPT %7d: n %4d | Zeit nach dem Write = %.0f ms + %.0f ms je MiB (r %.2f) | Median %.0f ms, Spanne %.0f bis %.0f | Groesse davor %.2f bis %.2f MiB' % (mopt, len(g), a, s, np.corrcoef(g.mib_vor, g.postWrite)[0, 1], g.postWrite.median(), g.postWrite.min(), g.postWrite.max(), g.mib_vor.min(), g.mib_vor.max()))
g = Z4[Z4.mf_vor == 99]; s, a = np.polyfit(g.mib_vor, g.postWrite, 1); print('    nur Abfaelle von 99 (alle Zellen): n %d | %.0f ms + %.0f ms je MiB (r %.2f)' % (len(g), a, s, np.corrcoef(g.mib_vor, g.postWrite)[0, 1]))
g = Z4[Z4.mf_vor < 99]; print('    Abfaelle von weniger als 99: n %d | Groesse davor Median %.2f MiB, 5%%-95%%: %.2f bis %.2f | Zeit nach dem Write Median %.0f ms' % (len(g), g.mib_vor.median(), g.mib_vor.quantile(.05), g.mib_vor.quantile(.95), g.postWrite.median()))
N4 = I[~(I.dmf < -20) & ~I.lang]; q = N4.assign(k=(N4.manifest_total_size_mib // 2) * 2 + 1).groupby(['mopt', 'k']).postWrite.median().unstack('mopt').round(0); print('    Zeit nach dem Write ohne Zusammenfuehrung, Median je Groessenklasse der Manifeste (MiB) und MOPT:'); print(q.to_string())
Z4[['sf', 'mopt', 'rep', 'batch', 'mf_vor', 'mib_vor', 'manifest_file_count', 'manifest_total_size_mib', 'postWrite']].to_csv(os.path.join(E, 'prozess_iceberg_zusammenfuehrungen.csv'), index=False)
