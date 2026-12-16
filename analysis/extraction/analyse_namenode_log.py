#!/usr/bin/env python3
"""Service log of the NameNode (Hadoop 3.3.6) for the run
Iceberg, SF 500, MOPT 160k, with in-process instrumentation, repetition 3 (16 Nov 2026, 04:43 to 22:37 UTC; replication factor 2).
Source: <metrics>/namenode logs/iceberg_sf500_mopt160k_rep03_namenode_20261116_0443-2240_UTC.log.gz.
Part 1: lines "... is COMMITTED but not COMPLETE(numNodes= 0 < minimum = 1) in file ..." (the NameNode rejects the completion of a file)
        by kind of file; time to the line "DIR* completeFile: ... is closed by ..." of the same file; replicas per block allocation.
Part 2: assignment of the data files to the write tasks (micro-batch via the time, task via the partition index in the file name) and
        comparison with the delayed write tasks by the rule of the article (task duration more than 250 ms above the median of the micro-batch).
Part 3: micro-batches with a delayed write task (maxw - medw > 250 ms) against micro-batches with a rejected completion of a data file.
Part 4: commits with a time after the write 300 to 500 ms above the rolling median (rule from analyse_delay_commit_ev.py)
        against rejected completions of metadata files in the same micro-batch.
Reads the log and result files (batches_with_eventlog_anchors, write_tasks). Output: results/analyse_namenode_log_output.txt and
results/namenode_rejections_iceberg_sf500_mopt160_r03.csv (one row per rejected completion). Changes nothing."""
import os, re, gzip, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); AA = os.path.dirname(H); E = os.path.join(AA, 'results'); M = os.path.dirname(AA)
NN = os.path.join(M, 'namenode logs', 'iceberg_sf500_mopt160k_rep03_namenode_20261116_0443-2240_UTC.log.gz'); K = 'app-20261116044349-0008'; MOPT = 160000
out = open(os.path.join(E, 'analyse_namenode_log_output.txt'), 'x', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 30)
re_rej = re.compile(r'^(\S+ \S+) INFO \S+FSNamesystem: BLOCK\* (blk_\d+_\d+) is (\w+) but not COMPLETE\(numNodes= (\d+) (<|>=) +minimum = (\d+)\) in file (.+)$')
re_cmp = re.compile(r'^(\S+ \S+) INFO \S+StateChange: DIR\* completeFile: (.+) is closed by (\S+)$')
re_all = re.compile(r'^(\S+ \S+) INFO \S+StateChange: BLOCK\* allocate (blk_\d+_\d+), replicas=(.*) for (.+)$')
rej, cmp_, alo = [], [], []; n = 0
with gzip.open(NN, 'rt', encoding='utf-8', errors='replace') as f:
    for ln in f:
        n += 1; ln = ln.rstrip('\n')
        if 'but not COMPLETE' in ln: m = re_rej.match(ln); assert m, ln; rej.append(m.groups())
        elif 'DIR* completeFile' in ln: m = re_cmp.match(ln); assert m, ln; cmp_.append(m.groups())
        elif 'BLOCK* allocate' in ln: m = re_all.match(ln); assert m, ln; alo.append((m.group(1), m.group(3).count(':9866'), m.group(4)))
def ms(s): return pd.to_datetime(s, format='%Y-%m-%d %H:%M:%S,%f').astype('int64') // 10**6
def kind(x):
    if x.startswith('/iceberg_warehouse/LAKEHOUSE_TPCDS_SF500/store_sales_bronze/data/'): return 'target table, data file'
    if x.startswith('/iceberg_warehouse/LAKEHOUSE_TPCDS_SF500/store_sales_bronze/metadata/'): return 'target table, metadata'
    if x.startswith('/iceberg_warehouse/LAKEHOUSE_TPCDS/metrics_ingestion/'): return 'metric table of the in-process instrumentation'
    if x.startswith('/tmp/kafka_ckpt/'): return 'Spark checkpoint'
    if x.startswith('/spark-logs/'): return 'Event Log'
    return 'other'
REJ = pd.DataFrame(rej, columns=['tstamp', 'blk', 'state', 'numnodes', 'cmp', 'minimum', 'path_of']); REJ['t'] = ms(REJ.tstamp)
CMP = pd.DataFrame(cmp_, columns=['tstamp', 'path_of', 'client']); CMP['t'] = ms(CMP.tstamp); ALO = pd.DataFrame(alo, columns=['tstamp', 'nrepl', 'path_of'])
for D in (REJ, CMP, ALO): D['kind'] = D.path_of.map(kind)
p('Part 1. Log:', os.path.basename(NN), '| rows', n, '| from', REJ.tstamp.min()[:0] + CMP.tstamp.min(), 'to', CMP.tstamp.max(), '(UTC)')
assert (REJ.state == 'COMMITTED').all() and (REJ.numnodes == '0').all() and (REJ.cmp == '<').all() and (REJ.minimum == '1').all() and REJ.path_of.is_unique and CMP.path_of.is_unique
p('Rejected completions:', len(REJ), '| all with "COMMITTED but not COMPLETE(numNodes= 0 < minimum = 1)" | each file rejected exactly once')
x = pd.DataFrame({'rejected': REJ.groupby('kind').size(), 'completed_files': CMP.groupby('kind').size()}).fillna(0).astype(int); x['share_pct'] = (100 * x.rejected / x.completed_files).round(2); p(x.to_string())
assert dict(x.rejected) == {'Spark checkpoint': 66, 'metric table of the in-process instrumentation': 2301, 'target table, data file': 7255, 'target table, metadata': 2022} and len(REJ) == 11644
p('Replicas per block allocation (lines "BLOCK* allocate"):', ALO.groupby('nrepl').size().to_dict(), '| allocations', len(ALO)); assert (ALO.nrepl == 2).all() and len(ALO) == 207433
X = REJ.merge(CMP[['path_of', 't']].rename(columns={'t': 't_to'}), on='path_of', how='left', validate='one_to_one'); assert X.t_to.notna().all(); X['dt'] = X.t_to - X.t; X['in'] = X.dt.between(400, 449)
p('Time from the rejection to the completion of the same file (ms):'); p(X.groupby('kind').dt.describe(percentiles=[.01, .5, .99]).round(1).to_string())
zt = X[X.kind.str.startswith('target table')]; z3 = X[X.kind.str.startswith('target table') | (X.kind == 'Spark checkpoint')]
p('target table (data and metadata): %d of %d between 400 and 449 ms; median %.0f ms; 1st to 99th percentile %.0f to %.0f ms; outside: %s' % (zt['in'].sum(), len(zt), zt.dt.median(), zt.dt.quantile(.01), zt.dt.quantile(.99), sorted(zt.dt[~zt['in']].tolist())))
p('target table and checkpoint: %d of %d between 400 and 449 ms' % (z3['in'].sum(), len(z3))); assert (int(zt['in'].sum()), len(zt), int(z3['in'].sum()), len(z3), zt.dt.median()) == (9264, 9277, 9330, 9343, 402.0)

B = pd.read_csv(os.path.join(E, 'batches_with_eventlog_anchors', K + '.csv')).sort_values('b').reset_index(drop=True); T = pd.read_csv(os.path.join(E, 'write_tasks', K + '.csv.gz'))
F = CMP[CMP.kind.str.startswith('target table') & (CMP.t >= B.x_start.iloc[0])].copy(); F['rejected'] = F.path_of.isin(set(REJ.path_of))
F['batch'] = B.b.values[np.searchsorted(B.x_start.values, F.t.values, side='right') - 1]; F = F.merge(B[['b', 'x_end', 's_sub', 's_end', 'jend']], left_on='batch', right_on='b', how='left')
D = F[F.kind == 'target table, data file'].copy(); D['index'] = D.path_of.str.extract(r'/data/(\d{5})-')[0].astype(int); ME = F[F.kind == 'target table, metadata']
assert (F.t <= F.x_end).all() and D.t.between(D.s_sub, D.s_end + 50).all() and (ME.t >= ME.jend).all() and (D.groupby('batch').size() == 12).all() and not D.duplicated(['batch', 'index']).any() and len(D) == len(T) == 108012
p(''); p('Part 2. Assignment: %d data files, 12 per micro-batch, each in the time window of the write stage of its micro-batch; partition index from the file name -> write task' % len(D))
TT = T.merge(D[['batch', 'index', 'rejected', 't']], on=['batch', 'index'], how='left', validate='one_to_one'); assert TT.rejected.notna().all() and (TT.t <= TT.finish).all() and (TT.t >= TT.launch).all()
t = TT[(TT.batch > 0) & (TT.outrecs > 0.6 * MOPT / 12)].copy(); t['wall'] = t.finish - t.launch; t = t[t.groupby('batch').wall.transform('size') == 12].copy()
t['over'] = t.wall - t.groupby('batch').wall.transform('median'); t['delay'] = t.over > 250; t['rejected'] = t.rejected.astype(bool)
kt = pd.crosstab(t.delay, t.rejected, margins=True); kt.index.name = 'task delayed'; kt.columns.name = 'completion rejected'; p(kt.to_string())
p('write tasks %d | delayed %d (%.2f %%) | with rejected completion %d (%.2f %%) | of the delayed ones with rejected completion %.1f %% | of those with rejected completion delayed %.1f %%' % (
    len(t), t.delay.sum(), 100 * t.delay.mean(), t.rejected.sum(), 100 * t.rejected.mean(), 100 * t.rejected[t.delay].mean(), 100 * t.delay[t.rejected].mean()))
p('task duration above the median of the micro-batch (ms), with rejected completion: median %.0f, 5th to 95th percentile %.0f to %.0f | without: median %.0f, 5th to 95th percentile %.0f to %.0f' % (
    t.over[t.rejected].median(), t.over[t.rejected].quantile(.05), t.over[t.rejected].quantile(.95), t.over[~t.rejected].median(), t.over[~t.rejected].quantile(.05), t.over[~t.rejected].quantile(.95)))
assert (len(t), int(t.delay.sum()), int(t.rejected.sum()), int((t.delay & t.rejected).sum())) == (107988, 7359, 7252, 6960)

b = B[(B.b > 0) & (B.rows / 6.0 > 0.6 * MOPT)].copy().sort_values('b'); b['delay'] = (b.maxw - b.medw) > 250
b['n_data'] = b.b.map(D[D.rejected].groupby('batch').size()).fillna(0).astype(int); b['n_meta'] = b.b.map(ME[ME.rejected].groupby('batch').size()).fillna(0).astype(int)
p(''); p('Part 3. Micro-batches (rule of the article: maxw - medw > 250 ms)')
kb = pd.crosstab(b.delay, b.n_data > 0, margins=True); kb.index.name = 'write task delayed'; kb.columns.name = 'completion of a data file rejected'; p(kb.to_string())
p('micro-batches %d | with delayed write task %d (%.2f %%) | with rejected completion of a data file %d | of the former with a rejected completion %.1f %% | conversely %.1f %%' % (
    len(b), b.delay.sum(), 100 * b.delay.mean(), (b.n_data > 0).sum(), 100 * (b.n_data[b.delay] > 0).mean(), 100 * b.delay[b.n_data > 0].mean()))
assert (len(b), int(b.delay.sum()), int((b.n_data > 0).sum()), int((b.delay & (b.n_data > 0)).sum())) == (8999, 4694, 4744, 4642)

b['base'] = b.postWrite.rolling(101, center=True, min_periods=21).median(); b['exc'] = b.postWrite - b.base; b['q'] = (b.exc >= 300) & (b.exc <= 500); b['long'] = b.exc > 500
p(''); p('Part 4. Commit (time after the write 300 to 500 ms above the rolling median = q; over 500 ms = long) against the number of rejected completions of metadata files in the micro-batch')
kq = pd.crosstab(b.q, b.n_meta, margins=True); kq.index.name = 'q'; kq.columns.name = 'rejected completions'; p(kq.to_string()); kl = pd.crosstab(b.long, b.n_meta, margins=True); kl.index.name = 'long'; kl.columns.name = 'rejected completions'; p(kl.to_string())
p('commits with q %d (%.2f %%) | of which with a rejected completion of a metadata file %d (%.1f %%) | micro-batches with exactly one rejected completion %d, of which q %.1f %%' % (
    b.q.sum(), 100 * b.q.mean(), (b.q & (b.n_meta > 0)).sum(), 100 * (b.n_meta[b.q] > 0).mean(), (b.n_meta == 1).sum(), 100 * b.q[b.n_meta == 1].mean()))
g = b.groupby('n_meta').exc; p('time after the write above the rolling median (ms) by number of rejected completions: ' + '; '.join('%d: median %.0f (10th to 90th percentile %.0f to %.0f; n %d)' % (k, v.median(), v.quantile(.1), v.quantile(.9), len(v)) for k, v in g))
assert (int(b.q.sum()), int((b.q & (b.n_meta > 0)).sum()), int((b.n_meta == 1).sum()), int((b.n_meta == 2).sum())) == (1852, 1823, 1993, 14)
Y = X.merge(F[['path_of', 'batch']], on='path_of', how='left'); Y['fname'] = Y.path_of.str.rsplit('/', n=1).str[-1]
Y[['kind', 'fname', 'tstamp', 't', 't_to', 'dt', 'batch']].rename(columns={'tstamp': 'time_rejection_utc', 't': 't_rejection_ms', 't_to': 't_completion_ms', 'dt': 'ms_to_completion', 'batch': 'micro_batch'}).to_csv(os.path.join(E, 'namenode_rejections_iceberg_sf500_mopt160_r03.csv'), index=False)
out.close()
