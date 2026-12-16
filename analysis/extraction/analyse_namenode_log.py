#!/usr/bin/env python3
"""Dienstlog des NameNode (Hadoop 3.3.6) fuer den Lauf
Iceberg, SF 500, MOPT 160k, mit interner Messung, Wiederholung 3 (16.11.2026, 04:43 bis 22:37 UTC; Replikationsfaktor 2).
Quelle: metriken/namenode logs/iceberg_sf500_mopt160k_rep03_namenode_20261116_0443-2240_UTC.log.gz.
Teil 1: Zeilen "... is COMMITTED but not COMPLETE(numNodes= 0 < minimum = 1) in file ..." (der NameNode lehnt den Abschluss einer Datei ab)
        nach Art der Datei; Zeit bis zur Zeile "DIR* completeFile: ... is closed by ..." derselben Datei; Replikate je Zuteilung eines Blocks.
Teil 2: Zuordnung der Datendateien zu den Schreib-Tasks (Micro-Batch ueber die Zeit, Task ueber den Partitionsindex im Dateinamen) und
        Vergleich mit den verzoegerten Schreib-Tasks nach der Regel des Artikels (Dauer der Task mehr als 250 ms ueber dem Median des Micro-Batches).
Teil 3: Micro-Batches mit verzoegerter Schreib-Task (maxw - medw > 250 ms) gegen Micro-Batches mit abgelehntem Abschluss einer Datendatei.
Teil 4: Commits mit einer Zeit nach dem Write von 300 bis 500 ms ueber dem laufenden Median (Regel aus analyse_verzoegerung_commit_ev.py)
        gegen abgelehnte Abschluesse von Metadaten-Dateien im selben Micro-Batch.
Liest das Log und Ergebnisdateien (batches_mit_eventloganker, schreibtasks). Ausgabe: results/analyse_namenode_log_ausgabe.txt und
results/namenode_ablehnungen_iceberg_sf500_mopt160_r03.csv (je abgelehntem Abschluss eine Zeile). Aendert nichts."""
import os, re, gzip, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); AA = os.path.dirname(H); E = os.path.join(AA, 'results'); M = os.path.dirname(AA)
NN = os.path.join(M, 'namenode logs', 'iceberg_sf500_mopt160k_rep03_namenode_20261116_0443-2240_UTC.log.gz'); K = 'app-20261116044349-0008'; MOPT = 160000
out = open(os.path.join(E, 'analyse_namenode_log_ausgabe.txt'), 'x', encoding='utf-8')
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
def art(x):
    if x.startswith('/iceberg_warehouse/LAKEHOUSE_TPCDS_SF500/store_sales_bronze/data/'): return 'Zieltabelle, Datendatei'
    if x.startswith('/iceberg_warehouse/LAKEHOUSE_TPCDS_SF500/store_sales_bronze/metadata/'): return 'Zieltabelle, Metadaten'
    if x.startswith('/iceberg_warehouse/LAKEHOUSE_TPCDS/metrics_ingestion/'): return 'Metriktabelle der internen Messung'
    if x.startswith('/tmp/kafka_ckpt/'): return 'Checkpoint von Spark'
    if x.startswith('/spark-logs/'): return 'Event Log'
    return 'sonst'
REJ = pd.DataFrame(rej, columns=['zeit', 'blk', 'zustand', 'numnodes', 'vgl', 'minimum', 'pfad']); REJ['t'] = ms(REJ.zeit)
CMP = pd.DataFrame(cmp_, columns=['zeit', 'pfad', 'client']); CMP['t'] = ms(CMP.zeit); ALO = pd.DataFrame(alo, columns=['zeit', 'nrepl', 'pfad'])
for D in (REJ, CMP, ALO): D['art'] = D.pfad.map(art)
p('Teil 1. Log:', os.path.basename(NN), '| Zeilen', n, '| von', REJ.zeit.min()[:0] + CMP.zeit.min(), 'bis', CMP.zeit.max(), '(UTC)')
assert (REJ.zustand == 'COMMITTED').all() and (REJ.numnodes == '0').all() and (REJ.vgl == '<').all() and (REJ.minimum == '1').all() and REJ.pfad.is_unique and CMP.pfad.is_unique
p('Abgelehnte Abschluesse:', len(REJ), '| alle mit "COMMITTED but not COMPLETE(numNodes= 0 < minimum = 1)" | jede Datei genau einmal abgelehnt')
x = pd.DataFrame({'abgelehnt': REJ.groupby('art').size(), 'abgeschlossene_dateien': CMP.groupby('art').size()}).fillna(0).astype(int); x['anteil_pct'] = (100 * x.abgelehnt / x.abgeschlossene_dateien).round(2); p(x.to_string())
assert dict(x.abgelehnt) == {'Checkpoint von Spark': 66, 'Metriktabelle der internen Messung': 2301, 'Zieltabelle, Datendatei': 7255, 'Zieltabelle, Metadaten': 2022} and len(REJ) == 11644
p('Replikate je Zuteilung eines Blocks (Zeilen "BLOCK* allocate"):', ALO.groupby('nrepl').size().to_dict(), '| Zuteilungen', len(ALO)); assert (ALO.nrepl == 2).all() and len(ALO) == 207433
X = REJ.merge(CMP[['pfad', 't']].rename(columns={'t': 't_zu'}), on='pfad', how='left', validate='one_to_one'); assert X.t_zu.notna().all(); X['dt'] = X.t_zu - X.t; X['in'] = X.dt.between(400, 449)
p('Zeit von der Ablehnung bis zum Abschluss derselben Datei (ms):'); p(X.groupby('art').dt.describe(percentiles=[.01, .5, .99]).round(1).to_string())
zt = X[X.art.str.startswith('Zieltabelle')]; z3 = X[X.art.str.startswith('Zieltabelle') | (X.art == 'Checkpoint von Spark')]
p('Zieltabelle (Daten und Metadaten): %d von %d zwischen 400 und 449 ms; Median %.0f ms; 1. bis 99. Perzentil %.0f bis %.0f ms; ausserhalb: %s' % (zt['in'].sum(), len(zt), zt.dt.median(), zt.dt.quantile(.01), zt.dt.quantile(.99), sorted(zt.dt[~zt['in']].tolist())))
p('Zieltabelle und Checkpoint: %d von %d zwischen 400 und 449 ms' % (z3['in'].sum(), len(z3))); assert (int(zt['in'].sum()), len(zt), int(z3['in'].sum()), len(z3), zt.dt.median()) == (9264, 9277, 9330, 9343, 402.0)

B = pd.read_csv(os.path.join(E, 'batches_mit_eventloganker', K + '.csv')).sort_values('b').reset_index(drop=True); T = pd.read_csv(os.path.join(E, 'schreibtasks', K + '.csv.gz'))
F = CMP[CMP.art.str.startswith('Zieltabelle') & (CMP.t >= B.x_start.iloc[0])].copy(); F['abgelehnt'] = F.pfad.isin(set(REJ.pfad))
F['batch'] = B.b.values[np.searchsorted(B.x_start.values, F.t.values, side='right') - 1]; F = F.merge(B[['b', 'x_end', 's_sub', 's_end', 'jend']], left_on='batch', right_on='b', how='left')
D = F[F.art == 'Zieltabelle, Datendatei'].copy(); D['index'] = D.pfad.str.extract(r'/data/(\d{5})-')[0].astype(int); ME = F[F.art == 'Zieltabelle, Metadaten']
assert (F.t <= F.x_end).all() and D.t.between(D.s_sub, D.s_end + 50).all() and (ME.t >= ME.jend).all() and (D.groupby('batch').size() == 12).all() and not D.duplicated(['batch', 'index']).any() and len(D) == len(T) == 108012
p(''); p('Teil 2. Zuordnung: %d Datendateien, je Micro-Batch 12, jede im Zeitfenster der Schreib-Stufe ihres Micro-Batches; Partitionsindex aus dem Dateinamen -> Schreib-Task' % len(D))
TT = T.merge(D[['batch', 'index', 'abgelehnt', 't']], on=['batch', 'index'], how='left', validate='one_to_one'); assert TT.abgelehnt.notna().all() and (TT.t <= TT.finish).all() and (TT.t >= TT.launch).all()
t = TT[(TT.batch > 0) & (TT.outrecs > 0.6 * MOPT / 12)].copy(); t['wall'] = t.finish - t.launch; t = t[t.groupby('batch').wall.transform('size') == 12].copy()
t['ueber'] = t.wall - t.groupby('batch').wall.transform('median'); t['verz'] = t.ueber > 250; t['abgelehnt'] = t.abgelehnt.astype(bool)
kt = pd.crosstab(t.verz, t.abgelehnt, margins=True); kt.index.name = 'Task verzoegert'; kt.columns.name = 'Abschluss abgelehnt'; p(kt.to_string())
p('Schreib-Tasks %d | verzoegert %d (%.2f %%) | mit abgelehntem Abschluss %d (%.2f %%) | von den verzoegerten mit abgelehntem Abschluss %.1f %% | von denen mit abgelehntem Abschluss verzoegert %.1f %%' % (
    len(t), t.verz.sum(), 100 * t.verz.mean(), t.abgelehnt.sum(), 100 * t.abgelehnt.mean(), 100 * t.abgelehnt[t.verz].mean(), 100 * t.verz[t.abgelehnt].mean()))
p('Dauer der Task ueber dem Median des Micro-Batches (ms), mit abgelehntem Abschluss: Median %.0f, 5. bis 95. Perzentil %.0f bis %.0f | ohne: Median %.0f, 5. bis 95. Perzentil %.0f bis %.0f' % (
    t.ueber[t.abgelehnt].median(), t.ueber[t.abgelehnt].quantile(.05), t.ueber[t.abgelehnt].quantile(.95), t.ueber[~t.abgelehnt].median(), t.ueber[~t.abgelehnt].quantile(.05), t.ueber[~t.abgelehnt].quantile(.95)))
assert (len(t), int(t.verz.sum()), int(t.abgelehnt.sum()), int((t.verz & t.abgelehnt).sum())) == (107988, 7359, 7252, 6960)

b = B[(B.b > 0) & (B.rows / 6.0 > 0.6 * MOPT)].copy().sort_values('b'); b['verz'] = (b.maxw - b.medw) > 250
b['n_daten'] = b.b.map(D[D.abgelehnt].groupby('batch').size()).fillna(0).astype(int); b['n_meta'] = b.b.map(ME[ME.abgelehnt].groupby('batch').size()).fillna(0).astype(int)
p(''); p('Teil 3. Micro-Batches (Regel des Artikels: maxw - medw > 250 ms)')
kb = pd.crosstab(b.verz, b.n_daten > 0, margins=True); kb.index.name = 'Schreib-Task verzoegert'; kb.columns.name = 'Abschluss einer Datendatei abgelehnt'; p(kb.to_string())
p('Micro-Batches %d | mit verzoegerter Schreib-Task %d (%.2f %%) | mit abgelehntem Abschluss einer Datendatei %d | von den ersten haben einen abgelehnten Abschluss %.1f %% | umgekehrt %.1f %%' % (
    len(b), b.verz.sum(), 100 * b.verz.mean(), (b.n_daten > 0).sum(), 100 * (b.n_daten[b.verz] > 0).mean(), 100 * b.verz[b.n_daten > 0].mean()))
assert (len(b), int(b.verz.sum()), int((b.n_daten > 0).sum()), int((b.verz & (b.n_daten > 0)).sum())) == (8999, 4694, 4744, 4642)

b['basis'] = b.postWrite.rolling(101, center=True, min_periods=21).median(); b['ueb'] = b.postWrite - b.basis; b['q'] = (b.ueb >= 300) & (b.ueb <= 500); b['lang'] = b.ueb > 500
p(''); p('Teil 4. Commit (Zeit nach dem Write 300 bis 500 ms ueber dem laufenden Median = q; ueber 500 ms = lang) gegen die Zahl abgelehnter Abschluesse von Metadaten-Dateien im Micro-Batch')
kq = pd.crosstab(b.q, b.n_meta, margins=True); kq.index.name = 'q'; kq.columns.name = 'abgelehnte Abschluesse'; p(kq.to_string()); kl = pd.crosstab(b.lang, b.n_meta, margins=True); kl.index.name = 'lang'; kl.columns.name = 'abgelehnte Abschluesse'; p(kl.to_string())
p('Commits mit q %d (%.2f %%) | davon mit abgelehntem Abschluss einer Metadaten-Datei %d (%.1f %%) | Micro-Batches mit genau einem abgelehnten Abschluss %d, davon q %.1f %%' % (
    b.q.sum(), 100 * b.q.mean(), (b.q & (b.n_meta > 0)).sum(), 100 * (b.n_meta[b.q] > 0).mean(), (b.n_meta == 1).sum(), 100 * b.q[b.n_meta == 1].mean()))
g = b.groupby('n_meta').ueb; p('Zeit nach dem Write ueber dem laufenden Median (ms) nach Zahl abgelehnter Abschluesse: ' + '; '.join('%d: Median %.0f (10. bis 90. Perzentil %.0f bis %.0f; n %d)' % (k, v.median(), v.quantile(.1), v.quantile(.9), len(v)) for k, v in g))
assert (int(b.q.sum()), int((b.q & (b.n_meta > 0)).sum()), int((b.n_meta == 1).sum()), int((b.n_meta == 2).sum())) == (1852, 1823, 1993, 14)
Y = X.merge(F[['pfad', 'batch']], on='pfad', how='left'); Y['datei'] = Y.pfad.str.rsplit('/', n=1).str[-1]
Y[['art', 'datei', 'zeit', 't', 't_zu', 'dt', 'batch']].rename(columns={'zeit': 'zeit_ablehnung_utc', 't': 't_ablehnung_ms', 't_zu': 't_abschluss_ms', 'dt': 'ms_bis_abschluss', 'batch': 'micro_batch'}).to_csv(os.path.join(E, 'namenode_ablehnungen_iceberg_sf500_mopt160_r03.csv'), index=False)
out.close()
