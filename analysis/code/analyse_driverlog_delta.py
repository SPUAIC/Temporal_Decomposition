#!/usr/bin/env python3
"""Driver-Logs der Delta-Laeufe (14 Laeufe mit Log: 12 ohne, 2 mit Messung): Snapshot-Job vor dem Write, Groesse des Checkpoints, zehnter Commit.
Eingabe: results/driverlog/delta/<kennung>.csv.gz (extract_driverlog_delta.py), results/jobklassen/<kennung>.csv.gz.
Steigung je Lauf: Gerade durch die Klassenmediane (Klassen von 100 Commits, bei weniger als 800 Commits von 10), Positionen 1-8.  Ausgabe: driverlog_delta_laeufe.csv und Text."""
import os, numpy as np, pandas as pd, warnings; warnings.filterwarnings('ignore')
import laufliste as L
E = L.ERGEBNISSE; pd.set_option('display.width', 260); pd.set_option('display.max_columns', 60)
def fit(g, y):
    g = g[g[y].notna()]
    if len(g) < 20: return np.nan, np.nan, np.nan, np.nan
    n = g.batch.max(); w = 100 if n >= 800 else 10; c = g.assign(c=g.batch // w * w + w / 2).groupby('c')[y].median()
    if len(c) < 4: return np.nan, np.nan, np.nan, np.nan
    s, a = np.polyfit(c.index, c.values, 1); return s * 1000, np.corrcoef(c.index, c.values)[0, 1] ** 2, c.iloc[0], c.iloc[-1]
R = []
for r in sorted([r for r in L.laeufe() if r['format'] == 'delta'], key=lambda r: (r['messung'], r['sf'], r['mopt'], r['rep'])):
    f = os.path.join(E, 'driverlog', 'delta', r['kennung'] + '.csv.gz')
    if not os.path.exists(f): continue
    D = pd.read_csv(f); J = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'preWrite', 'postWrite', 'd_A_v', 'd_A_n', 'n_A_v', 'n_A_n'])
    m = J.merge(D, on='batch', how='left'); m = m[(m.batch > 0) & (m.rc > 0.6 * r['mopt'])].copy(); m['pos'] = m.batch % 10; a = m[m.pos.between(1, 8)]; p9 = m[m.pos == 9]
    d = dict(messung=r['messung'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], n=len(m), commits=int(m.batch.max()), mit_log=float(m.v_n.notna().mean()),
             ein_snapshot_vor=float((m.v_n == 1).mean()), snapshot_nach_pos9=float((p9.n_n == 1).mean()) if len(p9) else np.nan, snapshot_nach_sonst=float((m[m.pos != 9].n_n > 0).mean()),
             diff_eventlog_median=float((a.v_ms - a.d_A_v).median()), diff_eventlog_p95=float((a.v_ms - a.d_A_v).abs().quantile(.95)), anteil_preWrite=float((a.v_ms / a.preWrite).median()), r_je_batch=float(np.corrcoef(a.v_ms, a.preWrite)[0, 1]))
    for y, k in (('v_ms', 'snap'), ('preWrite', 'pre')):
        b, r2, e, l = fit(a, y); d[k + '_b'] = b; d[k + '_r2'] = r2; d[k + '_erste'] = e; d[k + '_letzte'] = l
    if len(p9) >= 20:
        b, r2, e, l = fit(p9, 'n_ms'); d.update(nach_b=b, nach_erste=e, nach_letzte=l); b, r2, e, l = fit(p9, 'postWrite'); d.update(post9_b=b)
    c = m[m.v_parquet.notna()]
    if len(c) >= 3: s, i = np.polyfit(c.batch, c.v_parquet, 1); d.update(cp_n=len(c), cp_bytes_je_commit=s, cp_achse=i, cp_r2=np.corrcoef(c.batch, c.v_parquet)[0, 1] ** 2, cp_erste_kib=c.v_parquet.iloc[0] / 1024, cp_letzte_kib=c.v_parquet.iloc[-1] / 1024, cp_letzter_batch=int(c.batch.iloc[-1]))
    j = m[m.v_json_n.notna()]; d.update(json_n_max=float(j.v_json_n.max()) if len(j) else np.nan, json_bytes_je_datei=float((j.v_json_bytes / j.v_json_n).median()) if len(j) else np.nan, laden_checkpoint_abstand_max=float((m.batch + 1 - m.laden_checkpoint).max()))
    R.append(d)
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'driverlog_delta_laeufe.csv'), index=False)
print('Delta-Laeufe mit Driver-Log:', R.groupby(['messung', 'sf', 'mopt']).size().to_dict(), '| Micro-Batches', int(R.n.sum()))
print('\n=== 1 Zuordnung: Anteil der Micro-Batches mit genau einer Snapshot-Berechnung vor dem Write; nach dem Commit an Position 9 und an den uebrigen Positionen; Jobdauer laut Driver-Log minus Jobdauer laut Event Log (ms)')
print(R[['messung', 'sf', 'mopt', 'rep', 'n', 'mit_log', 'ein_snapshot_vor', 'snapshot_nach_pos9', 'snapshot_nach_sonst', 'diff_eventlog_median', 'diff_eventlog_p95', 'anteil_preWrite', 'r_je_batch']].round(3).to_string(index=False))
print('\n=== 2 Checkpoint-Datei, die die Snapshot-Berechnung liest: Bytes je Commit (Gerade ueber alle Beobachtungen), erste und letzte Groesse (KiB); JSON-Commits je Berechnung')
print(R[['messung', 'sf', 'mopt', 'rep', 'cp_n', 'cp_bytes_je_commit', 'cp_achse', 'cp_r2', 'cp_erste_kib', 'cp_letzte_kib', 'cp_letzter_batch', 'json_n_max', 'json_bytes_je_datei', 'laden_checkpoint_abstand_max']].round(2).to_string(index=False))
print('    Bytes je Commit nach Zelle (Median):'); print(R.groupby(['messung', 'sf', 'mopt']).cp_bytes_je_commit.median().round(1).to_string())
print('\n=== 3 Steigung ms je 1000 Commits, Positionen 1-8: Snapshot-Job (Driver-Log) und Zeit vor dem Write; erste und letzte Klasse; Position 9: Snapshot-Job nach dem Commit')
print(R[['messung', 'sf', 'mopt', 'rep', 'commits', 'snap_b', 'pre_b', 'snap_r2', 'snap_erste', 'snap_letzte', 'pre_erste', 'pre_letzte', 'nach_b', 'nach_erste', 'nach_letzte', 'post9_b']].round(1).to_string(index=False))
z = R.groupby(['messung', 'sf', 'mopt'])[['snap_b', 'pre_b', 'snap_erste', 'snap_letzte', 'nach_b', 'cp_bytes_je_commit', 'anteil_preWrite']].median(); z['laeufe'] = R.groupby(['messung', 'sf', 'mopt']).size(); z['anteil_wachstum'] = z.snap_b / z.pre_b
print('    Zellen (Median der Laeufe):'); print(z.round(2).to_string())
