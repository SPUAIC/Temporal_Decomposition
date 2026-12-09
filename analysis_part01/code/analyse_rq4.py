#!/usr/bin/env python3
"""RQ4: Wie weit entsprechen ueblich berichtete Kennzahlen je Micro-Batch den rekonstruierten Abschnitten?
Quellen der berichteten Kennzahlen: (a) Fortschrittsmeldung von Spark (Dauer triggerExecution, addBatch, numInputRows), (b) Metrikdatei der internen Messung.
1) Zeitspalten gegen Abschnitte (72 Laeufe mit Messung).  2) Wo Zustand und Zehnerzyklus in den berichteten Spalten erscheinen (SF 500).
3) Durchsatz- und CPU-Kennzahlen.  4) Selbst gemeldeter Aufwand der Messung.  5) Fortschrittsmeldung mit und ohne Messung (SF 50).
Schreibt results/rq4_*.csv und abbildungen/rq4_*.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import laufliste as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.ERGEBNISSE; AB = os.path.join(E, 'abbildungen'); R = []; ST = []; ZY = []; LV = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    m = pd.read_csv(L.pfad(r, 'metrikdatei')).rename(columns={'iceberg_append_wall_time_ms': 'append_wall', 'delta_append_wall_time_ms': 'append_wall', 'micro_batch_id': 'batch'})
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz')); b = pd.read_csv(os.path.join(E, 'batches_mit', r['kennung'] + '.csv'))[['micro_batch_id', 'num_input_rows']].rename(columns={'micro_batch_id': 'batch'})
    d = j.merge(m, on='batch', how='inner').merge(b, on='batch', how='left'); d = d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])]; d['dw'] = d.data_write_duration_ms; d['mc'] = d.metadata_commit_duration_ms; d['nonapp'] = d.addBatch - d.append; d['pos'] = d.batch % 10
    q = lambda a, bb: (a / bb).replace([np.inf, -np.inf], np.nan).median(); k = dict(format=r['format'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'])
    R.append({**k, 'trig': q(d.spark_duration_triggerExecution_ms, d.trig), 'addBatch': q(d.spark_duration_addBatch_ms, d.addBatch), 'append_wall': q(d.append_wall, d.append), 'app_add': q(d.append, d.addBatch),
        'dw_phys': q(d.dw, d.physWrite), 'dw_prephys': q(d.dw, d.preWrite + d.physWrite), 'dw_app': q(d.dw, d.append), 'mc_post': q(d.mc, d.postWrite), 'mc_app': q(d.mc, d.append), 'post_app': q(d.postWrite, d.append), 'sum_app': q(d.dw + d.mc, d.append),
        'dw_ms': d.dw.median(), 'mc_ms': d.mc.median(), 'preWrite': d.preWrite.median(), 'physWrite': d.physWrite.median(), 'postWrite': d.postWrite.median(), 'append': d.append.median(), 'mc_minus_post': (d.mc - d.postWrite).abs().median(), 'dw_minus_prephys': (d.dw - d.preWrite - d.physWrite).abs().median(), 'app_minus_dw': (d.append - d.dw).median(),
        'cor_ratio': q(d.commit_overhead_ratio, d.mc / (d.dw + d.mc)) if 'commit_overhead_ratio' in d else np.nan, 'cor': d.commit_overhead_ratio.median() if 'commit_overhead_ratio' in d else np.nan,
        'thr_trig': q(d.processed_records_per_sec, d.rc / d.trig * 1000), 'thr': d.processed_records_per_sec.median(), 'thr_app': (d.rc / d.append * 1000).median(), 'thr_phys': (d.rc / d.physWrite * 1000).median(), 'inp': d.input_records_per_sec.median(), 'inp_x': q(d.input_records_per_sec, d.num_input_rows / d.trig * 1000),
        'io_trig': q(d.io_throughput_mib_s, d.batch_raw_total_input_bytes / 1048576 / (d.trig / 1000)), 'rcpu80': q(d.records_per_cpu_second, d.processed_records_per_sec / 80), 'rcpu_true': q(d.records_per_cpu_second, d.rc / (d.cpu_all / 1000)),
        'cpu_wr': q(d.spark_executor_cpu_time_ms, d.w_cpu), 'cpu_all': q(d.spark_executor_cpu_time_ms, d.cpu_all), 'nir': q(d.num_input_rows, d.rc),
        'ovh_fb': q(d.metrics_overhead_in_foreachBatch_ms, d.nonapp), 'ovh': q(d.metrics_overhead_ms, d.nonapp), 'ovh_fb_ms': d.metrics_overhead_in_foreachBatch_ms.median(), 'nonapp_ms': d.nonapp.median(), 'net_app': q(d.spark_net_addBatch_ms, d.append), 'net_ms': d.spark_net_addBatch_ms.median()})
    if r['sf'] == 500:
        g = d[(d.pos != 9)] if r['format'] == 'delta' else d; w = {160000: 100, 640000: 25, 2560000: 10}[r['mopt']]; c = g.assign(kk=g.batch // w * w + w / 2).groupby('kk')[['dw', 'mc', 'preWrite', 'physWrite', 'postWrite', 'append']].median()
        for y in c.columns: s, a = np.polyfit(c.index, c[y].values, 1); ST.append({**k, 'spalte': y, 'a': a, 'b': s * 1000, 'r2': np.corrcoef(c.index, c[y].values)[0, 1] ** 2, 'erste': c[y].iloc[0], 'letzte': c[y].iloc[-1]})
    if r['format'] == 'delta':
        for y in ['dw', 'mc', 'postWrite', 'append']: ZY.append({**k, 'spalte': y, 'p9': d[d.pos == 9][y].median(), 'sonst': d[d.pos.between(1, 8)][y].median()})
    if r['mopt'] == 160000 and r['sf'] == 500 and r['rep'] == 1: LV.append(d[['format', 'batch', 'pos', 'dw', 'mc', 'preWrite', 'physWrite', 'postWrite']])
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'rq4_abgleich_laeufe.csv'), index=False); ST = pd.DataFrame(ST); ZY = pd.DataFrame(ZY); Z = R.groupby(['format', 'mopt', 'sf']).median(numeric_only=True).drop(columns='rep'); Z.to_csv(os.path.join(E, 'rq4_abgleich_zellen.csv'))
def zeig(t, cols, nd=3):
    g = Z.groupby(level=[0, 1])[cols]; print('\n=== ' + t); print(pd.concat({'median': g.median(), 'min': g.min(), 'max': g.max()}, axis=1).swaplevel(axis=1).sort_index(axis=1, level=0, sort_remaining=False)[cols].round(nd).to_string())
zeig('1a Verhaeltnis berichtete Spalte / rekonstruierter Abschnitt (Zellen; Median, Min, Max ueber SF)', ['trig', 'addBatch', 'append_wall', 'dw_phys', 'dw_prephys', 'dw_app', 'mc_post', 'sum_app'])
zeig('1b Absolutwerte (ms): data_write, metadata_commit, preWrite, physWrite, postWrite, append; |commit - postWrite|, |data_write - (pre+phys)|, append - data_write', ['dw_ms', 'mc_ms', 'preWrite', 'physWrite', 'postWrite', 'append', 'mc_minus_post', 'dw_minus_prephys', 'app_minus_dw'], 0)
zeig('1c Anteile am Append: metadata_commit / Append, postWrite / Append; commit_overhead_ratio (Spalte) und ihr Verhaeltnis zu commit/(write+commit); Append / addBatch', ['mc_app', 'post_app', 'cor', 'cor_ratio', 'app_add'])
print('\n=== 2a Zustand (SF 500): Steigung ms je 1000 Commits, Median der drei Laeufe; erste/letzte Klasse'); x = ST.groupby(['format', 'mopt', 'spalte'])[['a', 'b', 'r2', 'erste', 'letzte']].median(); x.to_csv(os.path.join(E, 'rq4_zustand_spalten.csv')); print(x.round(2).to_string())
print('\n=== 2b Delta Zehnerzyklus: Position 9 gegen Positionen 1-8 (ms), Median ueber Zellen je MOPT'); x = ZY.groupby(['mopt', 'sf', 'spalte'])[['p9', 'sonst']].median().groupby(level=[0, 2]).median(); x.to_csv(os.path.join(E, 'rq4_zyklus_spalten.csv')); print(x.round(0).to_string())
zeig('3 Durchsatz und CPU: processed_records_per_sec / (Datensaetze je Trigger-Sekunde); Werte in Datensaetzen/s: Spalte, je Append-Sekunde, je Write-Sekunde; input_records_per_sec und Verhaeltnis zu numInputRows je Trigger-Sekunde; io / (Roh-MiB je Trigger-s); records_per_cpu_second / (processed/80) und / (Datensaetze je CPU-s aller Tasks); CPU-Spalte / CPU Write-Stage und / CPU aller Tasks; numInputRows / Datensaetze', ['thr_trig', 'thr', 'thr_app', 'thr_phys', 'inp', 'inp_x', 'io_trig', 'rcpu80', 'rcpu_true', 'cpu_wr', 'cpu_all', 'nir'], 2)
zeig('4 Selbst gemeldeter Aufwand: overhead_in_foreachBatch / (addBatch - Append), overhead_ms / (addBatch - Append); ms; net_addBatch / Append, ms', ['ovh_fb', 'ovh', 'ovh_fb_ms', 'nonapp_ms', 'net_app', 'net_ms'], 2)
# 5 Fortschrittsmeldung mit und ohne Messung, SF 50
P = []
for r in [r for r in L.laeufe() if r['sf'] == 50]:
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz')); j = j[(j.batch > 0) & (j.rc > 0.6 * r['mopt'])]
    e = pd.read_csv(os.path.join(E, 'batches_ohne' if r['messung'] == 'ohne' else 'batches_mit_eventloganker', r['kennung'] + '.csv')).rename(columns={'b': 'batch', 'rows': 'nir'}); d = j[['batch', 'rc']].merge(e[['batch', 'nir', 'trig', 'addBatch', 'append', 'physWrite']], on='batch')
    P.append(dict(format=r['format'], mopt=r['mopt'], messung=r['messung'], rep=r['rep'], nir_rc=(d.nir / d.rc).median(), app_add=(d.append / d.addBatch).median(), add_minus_app=(d.addBatch - d.append).median(), proc_rps=(d.nir / d.trig * 1000).median(), rec_trig=(d.rc / d.trig * 1000).median(), rec_app=(d.rc / d.append * 1000).median(), rec_phys=(d.rc / d.physWrite * 1000).median()))
P = pd.DataFrame(P).groupby(['format', 'mopt', 'messung']).median(numeric_only=True).drop(columns='rep'); P.to_csv(os.path.join(E, 'rq4_fortschrittsmeldung_sf50.csv'))
print('\n=== 5 Fortschrittsmeldung von Spark, SF 50, mit/ohne Messung: numInputRows / Datensaetze; Append / addBatch; addBatch - Append (ms); numInputRows je Trigger-s (= processedRowsPerSecond); Datensaetze je Trigger-s, je Append-s, je Write-s'); print(P.round(3).to_string())
# Abbildung 6: berichtete Spalten gegen rekonstruierte Abschnitte
g = Z.groupby(level=[0, 1]).median(); fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); lab = {160000: '160k', 640000: '640k', 2560000: '2.56M'}
for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
    for jx, mo in enumerate([160000, 640000, 2560000]):
        z = g.loc[(f, mo)]; x0 = jx - 0.19; bot = 0
        for c, n, col, h in [('preWrite', 'pre-write', '#bdbdbd', ''), ('physWrite', 'physical write', '#525252', ''), ('postWrite', 'post-write', '#ffffff', '///')]:
            ax[i].bar(x0, z[c], bottom=bot, width=0.34, color=col, edgecolor='black', linewidth=0.5, hatch=h, label=n if jx == 0 else None); bot += z[c]
        x1 = jx + 0.19; ax[i].bar(x1, z.dw_ms, width=0.34, color='#8c8c8c', edgecolor='black', linewidth=0.5, hatch='..', label='reported: data write' if jx == 0 else None); ax[i].bar(x1, z.mc_ms, bottom=z.dw_ms, width=0.34, color='#ffffff', edgecolor='black', linewidth=0.5, hatch='xx', label='reported: metadata commit' if jx == 0 else None)
    ax[i].set_xticks(range(3)); ax[i].set_xticklabels([lab[m] for m in lab]); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('records per micro-batch (MOPT)', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(axis='y', linewidth=0.3)
ax[0].set_ylabel('time (ms)', fontsize=9); ax[0].legend(fontsize=7, frameon=False, loc='upper left'); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq4_berichtet_rekonstruiert.png'), dpi=300); plt.close(fig)
