#!/usr/bin/env python3
# Replikationsfaktor der Laeufe, je Lauf festgestellt:
# Mit welchem HDFS-Replikationsfaktor haben die 96 Laeufe geschrieben, und haengt der Anteil der verzoegerten Schreib-Tasks daran?
# Quellen je Lauf:
#   (1) Metrikdatei der Laeufe mit interner Messung, Spalte hdfs_replication_factor (die interne Messung liest dfs.replication aus der
#       Hadoop-Konfiguration der Spark-Sitzung; ohne Eintrag 3; pipeline/.../lib/lakehouse_ingestion_metrics.py, hdfs_replication_factor),
#   (2) Event Log, Ereignis SparkListenerEnvironmentUpdate: Hadoop Properties (dfs.replication, fs.defaultFS) und Classpath Entries
#       (/usr/local/hadoop/etc/hadoop/ = Konfigurationsordner des Clusters); ohne Eintrag gilt die Vorgabe des HDFS-Clients, 3
#       (Hadoop 3.3.4, HdfsClientConfigKeys.DFS_REPLICATION_DEFAULT),
#   (3) Auflistung metriken/iceberg/iceberg_metadata_listing.txt: Replikation der Dateien im Ordner metadata der Zieltabelle (vier Laeufe).
# Event Logs, die nicht lokal liegen, werden uebergangen (Angabe "nicht gelesen").
# Verzoegerte Schreib-Task wie im Artikel (3.5): laengste Schreib-Task eines Micro-Batches mehr als 250 ms ueber der mittleren.
# Aendert nichts an vorhandenen Dateien. Ausgabe: results/extract_replikationsfaktor_ausgabe.txt, results/replikation_laeufe.csv
import os, re, gzip, json, numpy as np, pandas as pd, laufliste as L
pd.set_option('display.width', 260); pd.set_option('display.max_rows', 200); pd.set_option('display.max_columns', 40)
E = L.ERGEBNISSE; M = L.METRIKEN
out = open(os.path.join(E, 'extract_replikationsfaktor_ausgabe.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
LA = pd.read_csv(os.path.join(E, 'laeufe.csv')); assert len(LA) == 96
def umgebung(pfad):
    try:
        with gzip.open(pfad, 'rt', encoding='utf-8', errors='replace') as f:
            for i, ln in enumerate(f):
                if '"SparkListenerEnvironmentUpdate"' in ln[:60]: return json.loads(ln)
                if i > 400: return {}
    except OSError: return None
# (3) Auflistung: Tabelle -> Replikation der Dateien, erste und letzte Zeit
AUF = {}
for ln in open(os.path.join(M, 'iceberg', 'iceberg_metadata_listing.txt'), encoding='utf-8'):
    t = ln.split(None, 7); m = re.match(r'^/iceberg_warehouse/LAKEHOUSE_TPCDS_SF(\d+)/store_sales_bronze/metadata/', t[7])
    if m: a = AUF.setdefault(int(m.group(1)), dict(rep=set(), von=t[5] + ' ' + t[6], bis=t[5] + ' ' + t[6], n=0)); a['rep'].add(int(t[1])); a['von'] = min(a['von'], t[5] + ' ' + t[6]); a['bis'] = max(a['bis'], t[5] + ' ' + t[6]); a['n'] += 1
VC = pd.read_csv(os.path.join(E, 'verzoegerung_commit_laeufe_ev.csv')).set_index(['format', 'messung', 'sf', 'mopt', 'rep'])
R = []
for r in LA.to_dict('records'):
    d = dict(format=r['format'], messung=r['messung'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], kennung=r['kennung'])
    z = re.search(r'app-(\d{8})(\d{6})', r['kennung']); d['start'] = z.group(1)[:4] + '-' + z.group(1)[4:6] + '-' + z.group(1)[6:] + ' ' + z.group(2)[:2] + ':' + z.group(2)[2:4]
    d['repl_metrik'] = np.nan
    if r['messung'] == 'mit':
        m = pd.read_csv(os.path.join(M, r['ordner'], r['metrikdatei']), usecols=['hdfs_replication_factor', 'hdfs_block_size_mib']); v = m.hdfs_replication_factor.unique(); assert len(v) == 1, r['ordner']; d['repl_metrik'] = int(v[0]); d['block_mib'] = int(m.hdfs_block_size_mib.iloc[0])
    e = umgebung(os.path.join(M, r['ordner'], r['eventlog'])); d['eventlog'] = 'nicht gelesen' if e is None else ('ohne Umgebung' if not e else 'gelesen'); d['repl_eventlog'] = np.nan
    if e:
        h = e.get('Hadoop Properties', {}); cp = e.get('Classpath Entries', {})
        d['ev_dfs_replication'] = h.get('dfs.replication', ''); d['ev_defaultFS'] = h.get('fs.defaultFS', ''); d['ev_hadoop_conf'] = any('/etc/hadoop' in k for k in cp)
        d['repl_eventlog'] = int(h['dfs.replication']) if 'dfs.replication' in h else 3
        assert ('dfs.replication' in h) == d['ev_hadoop_conf'] == (d['ev_defaultFS'].startswith('hdfs://')), (r['kennung'], d)
    d['repl_auflistung'] = np.nan
    if r['format'] == 'iceberg' and r['sf'] in AUF:
        a = AUF[r['sf']]
        if a['von'][:16] == d['start']: assert len(a['rep']) == 1; d['repl_auflistung'] = list(a['rep'])[0]
    q = [x for x in (d['repl_metrik'], d['repl_eventlog'], d['repl_auflistung']) if x == x]; assert len(set(q)) <= 1, (r['kennung'], q)
    d['repl'] = q[0] if q else np.nan; d['quelle'] = '+'.join(n for n, x in (('Metrikdatei', d['repl_metrik']), ('Event Log', d['repl_eventlog']), ('Auflistung', d['repl_auflistung'])) if x == x) or 'nicht festgestellt'
    b = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker' if r['messung'] == 'mit' else 'batches_ohne', r['kennung'] + '.csv'), usecols=['b', 'rows', 'maxw', 'medw', 'physWrite', 'append'])
    b = b[(b.b > 0) & (b.rows / (6.0 if r['messung'] == 'mit' else 1.0) > 0.6 * r['mopt'])]; vz = (b.maxw - b.medw) > 250
    d.update(n=len(b), verz_mb_pct=100 * vz.mean(), phys_median=b.physWrite.median(), phys_ohne_verz=b[~vz].physWrite.median(), phys_mit_verz=b[vz].physWrite.median() if vz.any() else np.nan, append_median=b.append.median())
    tf = os.path.join(E, 'schreibtasks', r['kennung'] + '.csv.gz'); d['verz_tasks_pct'] = np.nan
    if os.path.exists(tf):
        t = pd.read_csv(tf, usecols=['batch', 'launch', 'finish', 'outrecs']); t = t[(t.batch > 0) & (t.outrecs > 0.6 * r['mopt'] / 12)].copy(); t['wall'] = t.finish - t.launch; g = t.groupby('batch').wall; t = t[g.transform('size') == 12]
        d['verz_tasks_pct'] = 100 * ((t.wall - t.groupby('batch').wall.transform('median')) > 250).mean()
    k = (r['format'], r['messung'], r['sf'], r['mopt'], r['rep']); d['commit_04s_pct'] = VC.anteil_q_pct.get(k, np.nan)
    R.append(d)
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'replikation_laeufe.csv'), index=False)

p('=== A) Replikationsfaktor je Lauf: Quellen')
p('Laeufe 96 | festgestellt %d | nicht festgestellt %d: %s' % (R.repl.notna().sum(), R.repl.isna().sum(), R[R.repl.isna()][['format', 'messung', 'sf', 'mopt', 'rep', 'start']].to_dict('records')))
p('Quellen:', R.quelle.value_counts().to_dict())
p('Event Logs gelesen %d (mit dfs.replication %d, ohne %d) | nicht gelesen (nicht lokal) %d' % ((R.eventlog == 'gelesen').sum(), (R.ev_dfs_replication.fillna('') != '').sum(), ((R.eventlog == 'gelesen') & (R.ev_dfs_replication.fillna('') == '')).sum(), (R.eventlog == 'nicht gelesen').sum()))
x = R[(R.eventlog == 'gelesen')]; p('In jedem gelesenen Event Log gilt: dfs.replication ist genau dann eingetragen, wenn /usr/local/hadoop/etc/hadoop/ im Classpath steht und fs.defaultFS mit hdfs:// beginnt (sonst file:///): geprueft an %d Laeufen | Werte von dfs.replication: %s' % (len(x), sorted(set(v for v in x.ev_dfs_replication if v))))
y = R[R.repl_metrik.notna() & R.repl_eventlog.notna()]; p('Metrikdatei und Event Log beide vorhanden: %d Laeufe, gleich in %d | Metrikdatei und Auflistung: %d, gleich in %d | Event Log und Auflistung: %d, gleich in %d' % (len(y), (y.repl_metrik == y.repl_eventlog).sum(), (R.repl_metrik.notna() & R.repl_auflistung.notna()).sum(), (R.repl_metrik == R.repl_auflistung).sum(), (R.repl_eventlog.notna() & R.repl_auflistung.notna()).sum(), (R.repl_eventlog == R.repl_auflistung).sum()))
p('Auflistung:', {('SF %d' % k): (sorted(v['rep']), v['von'], v['bis'], v['n']) for k, v in sorted(AUF.items())})
p('Blockgroesse laut Metrikdatei (MiB):', R.block_mib.dropna().astype(int).value_counts().to_dict())
p('\nReplikationsfaktor nach Format und Art des Laufs (Zahl der Laeufe):'); p(R.assign(repl=R.repl.fillna(-1).astype(int).replace(-1, 'nicht festgestellt')).groupby(['format', 'messung', 'repl']).agg(laeufe=('rep', 'size'), von=('start', 'min'), bis=('start', 'max')).to_string())
p('\nAlle Laeufe in der Reihenfolge des Starts:'); p(R.sort_values('start')[['start', 'format', 'messung', 'sf', 'mopt', 'rep', 'repl', 'quelle', 'n', 'verz_mb_pct', 'verz_tasks_pct', 'phys_median', 'commit_04s_pct']].round(1).to_string(index=False))

p('\n=== B) Anteil der Micro-Batches mit verzoegerter Schreib-Task nach Replikationsfaktor (je Lauf; Minimum, Median, Maximum der Laeufe)')
F = R[R.repl.notna()].copy(); F['repl'] = F.repl.astype(int)
g = F.groupby(['format', 'mopt', 'repl']); p(pd.DataFrame(dict(laeufe=g.size(), mb_min=g.verz_mb_pct.min(), mb_median=g.verz_mb_pct.median(), mb_max=g.verz_mb_pct.max(), tasks_min=g.verz_tasks_pct.min(), tasks_median=g.verz_tasks_pct.median(), tasks_max=g.verz_tasks_pct.max(), phys_median=g.phys_median.median(), phys_ohne_verz=g.phys_ohne_verz.median(), phys_mit_verz=g.phys_mit_verz.median())).round(1).to_string())
g = F.groupby(['mopt', 'repl']); p('\nBeide Formate zusammen:'); p(pd.DataFrame(dict(laeufe=g.size(), mb_min=g.verz_mb_pct.min(), mb_median=g.verz_mb_pct.median(), mb_max=g.verz_mb_pct.max(), tasks_min=g.verz_tasks_pct.min(), tasks_max=g.verz_tasks_pct.max())).round(1).to_string())
for mo in (160000, 640000, 2560000):
    a = F[(F.mopt == mo) & (F.repl == 2)].verz_mb_pct; b = F[(F.mopt == mo) & (F.repl == 3)].verz_mb_pct
    p('MOPT %7d: kleinster Anteil bei Replikation 2: %.1f %% (%d Laeufe) | groesster Anteil bei Replikation 3: %.1f %% (%d Laeufe) | Bereiche getrennt: %s' % (mo, a.min(), len(a), b.max(), len(b), a.min() > b.max()))
p('\nZellen, in denen beide Werte vorkommen:')
for (f, ms, sf, mo), g in F.groupby(['format', 'messung', 'sf', 'mopt']):
    if g.repl.nunique() > 1: p('  %s %s SF %d MOPT %d: %s' % (f, ms, sf, mo, [(int(x.rep), x.start, int(x.repl), round(x.verz_mb_pct, 1), int(x.phys_median)) for x in g.sort_values('rep').itertuples()]) + '   (Lauf, Start, Replikation, Anteil in %, Median T_physWrite in ms)')
p('\n=== C) Vergleich mit und ohne interne Messung je Zelle: Replikationsfaktor der Laeufe und Anteil der Micro-Batches mit verzoegerter Schreib-Task')
for (f, sf, mo), g in R.groupby(['format', 'sf', 'mopt']):
    if set(g.messung) == {'mit', 'ohne'}:
        s = []
        for ms in ('mit', 'ohne'):
            h = g[g.messung == ms].sort_values('rep'); s.append('%s: Replikation %s, Anteil %s %%' % (ms, [('?' if x != x else int(x)) for x in h.repl], [round(x, 1) for x in h.verz_mb_pct]))
        p('  %s SF %d MOPT %d | %s' % (f, sf, mo, ' | '.join(s)))
p('\n=== D) Iceberg: Anteil der Micro-Batches mit rund 0,4 s Ueberschuss in T_postWrite (verzoegerung_commit_laeufe_ev.csv, anteil_q_pct) nach Replikationsfaktor')
I = F[F.format == 'iceberg']; g = I.groupby(['mopt', 'repl']); p(pd.DataFrame(dict(laeufe=g.size(), min=g.commit_04s_pct.min(), median=g.commit_04s_pct.median(), max=g.commit_04s_pct.max())).round(1).to_string())
g = I.groupby(['messung', 'repl']); p(pd.DataFrame(dict(laeufe=g.size(), min=g.commit_04s_pct.min(), median=g.commit_04s_pct.median(), max=g.commit_04s_pct.max())).round(1).to_string())
out.close()
