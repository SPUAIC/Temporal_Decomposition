#!/usr/bin/env python3
# Replication factor of the runs, determined per run:
# With which HDFS replication factor did the 96 runs write, and does the share of delayed write tasks depend on it?
# Sources per run:
# (1) metrics file of the instrumented runs, column hdfs_replication_factor (the in-process instrumentation reads dfs.replication from the
# Hadoop configuration of the Spark session; 3 without an entry; pipeline/.../lib/lakehouse_ingestion_metrics.py, hdfs_replication_factor),
# (2) event log, event SparkListenerEnvironmentUpdate: Hadoop Properties (dfs.replication, fs.defaultFS) and Classpath Entries
# (/usr/local/hadoop/etc/hadoop/ = configuration folder of the cluster); without an entry the default of the HDFS client applies, 3
#       (Hadoop 3.3.4, HdfsClientConfigKeys.DFS_REPLICATION_DEFAULT),
# (3) listing <metrics>/iceberg/iceberg_metadata_listing.txt: replication of the files in the metadata folder of the target table (four runs).
# event logs that are not local are skipped (value "not read").
# delayed write task as in the article (3.5): longest write task of a micro-batch more than 250 ms above the median one.
# Changes no existing file. Output: results/extract_replication_factor_output.txt, results/replication_runs.csv
import os, re, gzip, json, numpy as np, pandas as pd, run_list as L
pd.set_option('display.width', 260); pd.set_option('display.max_rows', 200); pd.set_option('display.max_columns', 40)
E = L.RESULTS; M = L.METRICS
out = open(os.path.join(E, 'extract_replication_factor_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
LA = pd.read_csv(os.path.join(E, 'runs.csv')); assert len(LA) == 96
def environment(path_of):
    try:
        with gzip.open(path_of, 'rt', encoding='utf-8', errors='replace') as f:
            for i, ln in enumerate(f):
                if '"SparkListenerEnvironmentUpdate"' in ln[:60]: return json.loads(ln)
                if i > 400: return {}
    except OSError: return None
# (3) listing: table -> replication of the files, first and last time
ON = {}
for ln in open(os.path.join(M, 'iceberg', 'iceberg_metadata_listing.txt'), encoding='utf-8'):
    t = ln.split(None, 7); m = re.match(r'^/iceberg_warehouse/LAKEHOUSE_TPCDS_SF(\d+)/store_sales_bronze/metadata/', t[7])
    if m: a = ON.setdefault(int(m.group(1)), dict(rep=set(), start_at=t[5] + ' ' + t[6], to=t[5] + ' ' + t[6], n=0)); a['rep'].add(int(t[1])); a['start_at'] = min(a['start_at'], t[5] + ' ' + t[6]); a['to'] = max(a['to'], t[5] + ' ' + t[6]); a['n'] += 1
VC = pd.read_csv(os.path.join(E, 'delay_commit_runs_ev.csv')).set_index(['format', 'run_type', 'sf', 'mopt', 'rep'])
R = []
for r in LA.to_dict('records'):
    d = dict(format=r['format'], run_type=r['run_type'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], run_key=r['run_key'])
    z = re.search(r'app-(\d{8})(\d{6})', r['run_key']); d['start'] = z.group(1)[:4] + '-' + z.group(1)[4:6] + '-' + z.group(1)[6:] + ' ' + z.group(2)[:2] + ':' + z.group(2)[2:4]
    d['repl_metric'] = np.nan
    if r['run_type'] == 'instrumented':
        m = pd.read_csv(os.path.join(M, r['run_folder'], r['metrics_file']), usecols=['hdfs_replication_factor', 'hdfs_block_size_mib']); v = m.hdfs_replication_factor.unique(); assert len(v) == 1, r['run_folder']; d['repl_metric'] = int(v[0]); d['block_mib'] = int(m.hdfs_block_size_mib.iloc[0])
    e = environment(os.path.join(M, r['run_folder'], r['eventlog'])); d['eventlog'] = 'not read' if e is None else ('without environment' if not e else 'read'); d['repl_eventlog'] = np.nan
    if e:
        h = e.get('Hadoop Properties', {}); cp = e.get('Classpath Entries', {})
        d['ev_dfs_replication'] = h.get('dfs.replication', ''); d['ev_defaultFS'] = h.get('fs.defaultFS', ''); d['ev_hadoop_conf'] = any('/etc/hadoop' in k for k in cp)
        d['repl_eventlog'] = int(h['dfs.replication']) if 'dfs.replication' in h else 3
        assert ('dfs.replication' in h) == d['ev_hadoop_conf'] == (d['ev_defaultFS'].startswith('hdfs://')), (r['run_key'], d)
    d['repl_listing'] = np.nan
    if r['format'] == 'iceberg' and r['sf'] in ON:
        a = ON[r['sf']]
        if a['start_at'][:16] == d['start']: assert len(a['rep']) == 1; d['repl_listing'] = list(a['rep'])[0]
    q = [x for x in (d['repl_metric'], d['repl_eventlog'], d['repl_listing']) if x == x]; assert len(set(q)) <= 1, (r['run_key'], q)
    d['repl'] = q[0] if q else np.nan; d['source'] = '+'.join(n for n, x in (('metrics file', d['repl_metric']), ('Event Log', d['repl_eventlog']), ('listing', d['repl_listing'])) if x == x) or 'not determined'
    b = pd.read_csv(os.path.join(E, 'batches_with_eventlog_anchors' if r['run_type'] == 'instrumented' else 'batches_without', r['run_key'] + '.csv'), usecols=['b', 'rows', 'maxw', 'medw', 'physWrite', 'append'])
    b = b[(b.b > 0) & (b.rows / (6.0 if r['run_type'] == 'instrumented' else 1.0) > 0.6 * r['mopt'])]; vz = (b.maxw - b.medw) > 250
    d.update(n=len(b), delay_mb_pct=100 * vz.mean(), phys_median=b.physWrite.median(), phys_without_delay=b[~vz].physWrite.median(), phys_with_delay=b[vz].physWrite.median() if vz.any() else np.nan, append_median=b.append.median())
    tf = os.path.join(E, 'write_tasks', r['run_key'] + '.csv.gz'); d['delay_tasks_pct'] = np.nan
    if os.path.exists(tf):
        t = pd.read_csv(tf, usecols=['batch', 'launch', 'finish', 'outrecs']); t = t[(t.batch > 0) & (t.outrecs > 0.6 * r['mopt'] / 12)].copy(); t['wall'] = t.finish - t.launch; g = t.groupby('batch').wall; t = t[g.transform('size') == 12]
        d['delay_tasks_pct'] = 100 * ((t.wall - t.groupby('batch').wall.transform('median')) > 250).mean()
    k = (r['format'], r['run_type'], r['sf'], r['mopt'], r['rep']); d['commit_04s_pct'] = VC.share_q_pct.get(k, np.nan)
    R.append(d)
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'replication_runs.csv'), index=False)

p('=== A) Replication factor per run: sources')
p('runs 96 | determined %d | not determined %d: %s' % (R.repl.notna().sum(), R.repl.isna().sum(), R[R.repl.isna()][['format', 'run_type', 'sf', 'mopt', 'rep', 'start']].to_dict('records')))
p('sources:', R.source.value_counts().to_dict())
p('event logs read %d (with dfs.replication %d, without %d) | not read (not local) %d' % ((R.eventlog == 'read').sum(), (R.ev_dfs_replication.fillna('') != '').sum(), ((R.eventlog == 'read') & (R.ev_dfs_replication.fillna('') == '')).sum(), (R.eventlog == 'not read').sum()))
x = R[(R.eventlog == 'read')]; p('In every event log read: dfs.replication is set exactly when /usr/local/hadoop/etc/hadoop/ is on the classpath and fs.defaultFS starts with hdfs:// (otherwise file:///): checked on %d runs | values of dfs.replication: %s' % (len(x), sorted(set(v for v in x.ev_dfs_replication if v))))
y = R[R.repl_metric.notna() & R.repl_eventlog.notna()]; p('metrics file and event log both present: %d runs, equal in %d | metrics file and listing: %d, equal in %d | event log and listing: %d, equal in %d' % (len(y), (y.repl_metric == y.repl_eventlog).sum(), (R.repl_metric.notna() & R.repl_listing.notna()).sum(), (R.repl_metric == R.repl_listing).sum(), (R.repl_eventlog.notna() & R.repl_listing.notna()).sum(), (R.repl_eventlog == R.repl_listing).sum()))
p('listing:', {('SF %d' % k): (sorted(v['rep']), v['start_at'], v['to'], v['n']) for k, v in sorted(ON.items())})
p('block size according to the metrics file (MiB):', R.block_mib.dropna().astype(int).value_counts().to_dict())
p('\nReplication factor by format and kind of run (number of runs):'); p(R.assign(repl=R.repl.fillna(-1).astype(int).replace(-1, 'not determined')).groupby(['format', 'run_type', 'repl']).agg(runs=('rep', 'size'), start_at=('start', 'min'), to=('start', 'max')).to_string())
p('\nAll runs in the order of their start:'); p(R.sort_values('start')[['start', 'format', 'run_type', 'sf', 'mopt', 'rep', 'repl', 'source', 'n', 'delay_mb_pct', 'delay_tasks_pct', 'phys_median', 'commit_04s_pct']].round(1).to_string(index=False))

p('\n=== B) Share of micro-batches with a delayed write task by replication factor (per run; minimum, median, maximum of the runs)')
F = R[R.repl.notna()].copy(); F['repl'] = F.repl.astype(int)
g = F.groupby(['format', 'mopt', 'repl']); p(pd.DataFrame(dict(runs=g.size(), mb_min=g.delay_mb_pct.min(), mb_median=g.delay_mb_pct.median(), mb_max=g.delay_mb_pct.max(), tasks_min=g.delay_tasks_pct.min(), tasks_median=g.delay_tasks_pct.median(), tasks_max=g.delay_tasks_pct.max(), phys_median=g.phys_median.median(), phys_without_delay=g.phys_without_delay.median(), phys_with_delay=g.phys_with_delay.median())).round(1).to_string())
g = F.groupby(['mopt', 'repl']); p('\nBoth formats together:'); p(pd.DataFrame(dict(runs=g.size(), mb_min=g.delay_mb_pct.min(), mb_median=g.delay_mb_pct.median(), mb_max=g.delay_mb_pct.max(), tasks_min=g.delay_tasks_pct.min(), tasks_max=g.delay_tasks_pct.max())).round(1).to_string())
for mo in (160000, 640000, 2560000):
    a = F[(F.mopt == mo) & (F.repl == 2)].delay_mb_pct; b = F[(F.mopt == mo) & (F.repl == 3)].delay_mb_pct
    p('MOPT %7d: smallest share at replication 2: %.1f %% (%d runs) | largest share at replication 3: %.1f %% (%d runs) | ranges separate: %s' % (mo, a.min(), len(a), b.max(), len(b), a.min() > b.max()))
p('\nCells in which both values occur:')
for (f, ms, sf, mo), g in F.groupby(['format', 'run_type', 'sf', 'mopt']):
    if g.repl.nunique() > 1: p('  %s %s SF %d MOPT %d: %s' % (f, ms, sf, mo, [(int(x.rep), x.start, int(x.repl), round(x.delay_mb_pct, 1), int(x.phys_median)) for x in g.sort_values('rep').itertuples()]) + '   (run, start, replication, share in %, median T_physWrite in ms)')
p('\n=== C) Comparison with and without in-process instrumentation per cell: replication factor of the runs and share of micro-batches with a delayed write task')
for (f, sf, mo), g in R.groupby(['format', 'sf', 'mopt']):
    if set(g.run_type) == {'instrumented', 'reference'}:
        s = []
        for ms in ('instrumented', 'reference'):
            h = g[g.run_type == ms].sort_values('rep'); s.append('%s: replication %s, share %s %%' % (ms, [('?' if x != x else int(x)) for x in h.repl], [round(x, 1) for x in h.delay_mb_pct]))
        p('  %s SF %d MOPT %d | %s' % (f, sf, mo, ' | '.join(s)))
p('\n=== D) Iceberg: share of micro-batches with about 0.4 s excess in T_postWrite (delay_commit_runs_ev.csv, share_q_pct) by replication factor')
I = F[F.format == 'iceberg']; g = I.groupby(['mopt', 'repl']); p(pd.DataFrame(dict(runs=g.size(), min=g.commit_04s_pct.min(), median=g.commit_04s_pct.median(), max=g.commit_04s_pct.max())).round(1).to_string())
g = I.groupby(['run_type', 'repl']); p(pd.DataFrame(dict(runs=g.size(), min=g.commit_04s_pct.min(), median=g.commit_04s_pct.median(), max=g.commit_04s_pct.max())).round(1).to_string())
out.close()
