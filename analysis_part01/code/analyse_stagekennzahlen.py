#!/usr/bin/env python3
"""Kennzahlen der Stages fuer die zustandsabhaengigen Jobs, alle 96 Laeufe (Eingabe: results/stagekennzahlen/<kennung>.csv.gz aus rechne_stagekennzahlen.py).
Je Lauf: Anpassung einer Geraden an die Klassenmediane (Klassen von 100 Commits; bei weniger als 800 Commits Klassen von 10) gegen die Commit-Nummer.
Zellenwert: Median der drei Laeufe.  Ausgabe: stagekennzahlen_laeufe.csv, stagekennzahlen_zellen.csv und Text."""
import os, numpy as np, pandas as pd, warnings; warnings.filterwarnings('ignore')
import laufliste as L
E = L.ERGEBNISSE; pd.set_option('display.width', 260); pd.set_option('display.max_columns', 60)
def fit(g, y):
    g = g[g[y].notna()]; n = g.batch.max()
    if len(g) < 20: return np.nan, np.nan, np.nan, np.nan, np.nan
    w = 100 if n >= 800 else 10; c = g.assign(c=g.batch // w * w + w / 2).groupby('c')[y].median()
    if len(c) < 4: return np.nan, np.nan, np.nan, np.nan, np.nan
    s, a = np.polyfit(c.index, c.values, 1); r = np.corrcoef(c.index, c.values)[0, 1] if c.std() > 0 else np.nan
    return a, s, r * r, c.iloc[0], c.iloc[-1]
R = []
def zeile(r, was, g, cols):
    d = dict(format=r['format'], messung=r['messung'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], was=was, commits=int(g.batch.max()) if len(g) else 0, n=len(g))
    for y in cols:
        a, s, r2, e, l = fit(g, y); d[y + '_a'] = a; d[y + '_b'] = s * 1000 if y != 'inrecs' else s; d[y + '_r2'] = r2; d[y + '_erste'] = e; d[y + '_letzte'] = l
    R.append(d)
for r in sorted(L.laeufe(), key=lambda r: (r['format'], r['messung'], r['sf'], r['mopt'], r['rep'])):
    K = pd.read_csv(os.path.join(E, 'stagekennzahlen', r['kennung'] + '.csv.gz')); K = K[(K.batch > 0) & (K.rc > 0.6 * r['mopt'])].copy(); K['pos'] = K.batch % 10
    K['rest'] = K.wall - K.run - K.deser      # Summe der Task-Dauern ausserhalb von Laufzeit und Deserialisierung im Executor
    if r['format'] == 'delta':
        av = K[(K.cls == 'A_v') & (K.k == 0)]
        zeile(r, 'D1 Job vor dem Write', av[av.pos.between(1, 8)], ['inrecs', 'dur', 's_in', 's_50', 's_1', 'cpu', 'run', 's_in_cpu', 's_50_cpu', 'shw', 'ntasks'])
        p9 = K[(K.cls == 'A_n') & (K.pos == 9)]
        zeile(r, 'D2 Pos. 9: zweiter Snapshot-Job', p9[p9.k == 1], ['inrecs', 'dur', 's_in', 's_50', 'cpu'])
        zeile(r, 'D3 Pos. 9: Schreiben des Checkpoints', p9[p9.k == 2], ['inrecs', 'dur', 's_1', 's_1_cpu', 'cpu', 'shw'])
        zeile(r, 'D4 Job nach dem Write (Pos. 1-8)', K[(K.cls == 'A_n') & K.pos.between(1, 8) & (K.k == 0)], ['inrecs', 'dur', 'cpu'])
        if r['messung'] == 'mit':
            q = K[(K.cls == 'Q') & (K.ntasks == 80)].copy(); q['i'] = q.groupby('batch').cumcount()
            for i in (0, 1): zeile(r, 'D5 Historie, Aufruf %d' % (i + 1), q[q.i == i], ['inrecs', 'dur', 'run', 'cpu', 'deser', 'wall', 'rest'])
    else:
        if r['messung'] == 'mit':
            q = K[K.cls == 'Q'].copy(); q['v'] = q.inrecs / (q.batch + 1)
            en = q[(q.v > 6) & (q.v < 20)].sort_values('inrecs').groupby('batch').tail(1); zeile(r, 'I1 .entries', en, ['inrecs', 'dur', 's_in', 'run', 'cpu', 'deser', 'wall', 'rest', 'ntasks'])
            sn = q[(q.ntasks == 1) & (q.v > 0.5) & (q.v < 2)].copy(); sn['i'] = sn.groupby('batch').cumcount(); sn['nj'] = sn.groupby('batch').job.transform('count')
            for i in range(4): zeile(r, 'I2 .snapshots, Abfrage %d' % (i + 1), sn[(sn.i == i) & (sn.nj == 4)], ['inrecs', 'dur', 'run', 'cpu', 'deser', 'wall', 'rest'])
    aw = K[(K.cls == 'A_w') & (K.k == 0)]; zeile(r, 'W Write-Job', aw[aw.pos.between(1, 8)], ['inrecs', 'outrecs'] if False else ['dur', 'cpu', 'run'])
R = pd.DataFrame(R); R.to_csv(os.path.join(E, 'stagekennzahlen_laeufe.csv'), index=False)
num = [c for c in R.columns if c not in ('format', 'messung', 'sf', 'mopt', 'rep', 'was')]
Z = R.groupby(['format', 'was', 'messung', 'sf', 'mopt'])[num].median().reset_index(); Z.to_csv(os.path.join(E, 'stagekennzahlen_zellen.csv'), index=False)
print('Laeufe', R[['format', 'messung', 'sf', 'mopt', 'rep']].drop_duplicates().shape[0], '| Zeilen', len(R))
def tab(was, cols, lang=True, fmt=None):
    x = Z[Z.was == was]; x = x[x.commits >= 800] if lang else x
    print(x[['messung', 'sf', 'mopt', 'commits'] + cols].round(2).to_string(index=False))
print('\n=== 1 Delta, Job vor dem Write (Positionen 1-8): gelesene Datensaetze je Commit (inrecs_b), alle 48 Laeufe; Zellenmediane')
x = Z[Z.was == 'D1 Job vor dem Write']; print(x.pivot_table(index=['messung', 'sf'], columns='mopt', values='inrecs_b').round(2).to_string()); y = R[R.was == 'D1 Job vor dem Write']
print('    je Lauf: Minimum %.3f, Maximum %.3f, Median %.3f | Achsenabschnitt Median %.1f | R2 Minimum %.4f | Laeufe %d' % (y.inrecs_b.min(), y.inrecs_b.max(), y.inrecs_b.median(), y.inrecs_a.median(), y.inrecs_r2.min(), len(y)))
print('\n=== 1a Delta, Job vor dem Write, Laeufe ab 800 Commits: Steigung in ms je 1000 Commits (Dauer des Jobs, Stage die das Log liest [s_in], Stage mit 50 Tasks [s_50], Stage mit einer Task [s_1], CPU-Summe), erste und letzte Klasse')
tab('D1 Job vor dem Write', ['dur_b', 's_in_b', 's_50_b', 's_1_b', 'cpu_b', 's_in_cpu_b', 's_50_cpu_b', 'dur_erste', 'dur_letzte', 's_in_erste', 's_in_letzte', 's_50_erste', 's_50_letzte', 'inrecs_letzte', 'shw_letzte', 'ntasks_letzte'])
x = Z[(Z.was == 'D1 Job vor dem Write') & (Z.commits >= 800)].copy(); x['anteil_s_in'] = x.s_in_b / x.dur_b; x['anteil_s_50'] = x.s_50_b / x.dur_b; x['us_je_ds'] = x.dur_b / x.inrecs_b; x['bytes_je_ds'] = x.shw_letzte / x.inrecs_letzte; x['cpu_anteil_s_in'] = x.s_in_cpu_b / x.s_in_b
print('    Anteile am Wachstum des Jobs, Mikrosekunden Jobdauer je gelesenem Datensatz, Shuffle-Bytes je Datensatz, CPU-Zeit der lesenden Stage / ihre Dauer (Steigungen):'); print(x[['messung', 'sf', 'mopt', 'anteil_s_in', 'anteil_s_50', 'us_je_ds', 'bytes_je_ds', 'cpu_anteil_s_in']].round(2).to_string(index=False))
y = R[(R.was == 'D1 Job vor dem Write') & (R.commits >= 800)]; print('    je Lauf (n=%d): Steigung Jobdauer %.0f bis %.0f; s_in %.0f bis %.0f; s_50 %.0f bis %.0f ms je 1000 Commits' % (len(y), y.dur_b.min(), y.dur_b.max(), y.s_in_b.min(), y.s_in_b.max(), y.s_50_b.min(), y.s_50_b.max()))
print('\n=== 2 Delta, Position 9, Laeufe ab 800 Commits: zweiter Snapshot-Job und Schreiben des Checkpoints (Steigung ms je 1000 Commits; s_1 = Stage mit einer Task)')
tab('D2 Pos. 9: zweiter Snapshot-Job', ['inrecs_b', 'dur_b', 's_in_b', 's_50_b', 'dur_erste', 'dur_letzte'])
tab('D3 Pos. 9: Schreiben des Checkpoints', ['inrecs_b', 'dur_b', 's_1_b', 's_1_cpu_b', 'dur_erste', 'dur_letzte', 's_1_erste', 's_1_letzte', 'shw_letzte'])
print('\n=== 3 Delta, Job nach dem Write an den Positionen 1-8, Laeufe ab 800 Commits'); tab('D4 Job nach dem Write (Pos. 1-8)', ['inrecs_b', 'dur_b', 'dur_erste', 'dur_letzte', 'inrecs_letzte'])
print('\n=== 4 Delta, Abfragen der Historie (Jobs mit 80 Tasks), Laeufe mit Messung: Datensaetze je Commit; Steigung ms je 1000 Commits fuer Jobdauer, Laufzeit und CPU-Zeit im Executor (Summe ueber die Tasks); letzte Klasse')
for i in (1, 2): print('  Aufruf', i); tab('D5 Historie, Aufruf %d' % i, ['inrecs_b', 'dur_b', 'run_b', 'cpu_b', 'deser_b', 'dur_erste', 'dur_letzte', 'run_erste', 'run_letzte', 'cpu_letzte', 'deser_letzte', 'inrecs_letzte'])
print('  alle 36 Laeufe, Datensaetze je Commit:'); x = Z[Z.was.str.startswith('D5')]; print(x.pivot_table(index=['was', 'sf'], columns='mopt', values='inrecs_b').round(3).to_string())
print('\n=== 5 Iceberg, Abfrage .entries, Laeufe mit Messung: Datensaetze je Commit (alle 36 Laeufe)'); x = Z[Z.was == 'I1 .entries']; print(x.pivot_table(index='sf', columns='mopt', values='inrecs_b').round(2).to_string())
print('    ab 800 Commits: Steigungen ms je 1000 Commits'); tab('I1 .entries', ['inrecs_b', 'dur_b', 's_in_b', 'run_b', 'cpu_b', 'dur_erste', 'dur_letzte', 'run_letzte', 'cpu_letzte', 'ntasks_erste', 'ntasks_letzte', 'inrecs_letzte'])
print('\n=== 6 Iceberg, Abfragen auf .snapshots (Jobs mit einer Task, gelesene Datensaetze etwa gleich der Zahl der Commits), Laeufe mit Messung')
x = Z[Z.was.str.startswith('I2')]; print('  Datensaetze je Commit, alle Laeufe:'); print(x.pivot_table(index=['was', 'sf'], columns='mopt', values='inrecs_b').round(3).to_string())
for i in range(1, 5): print('  Abfrage', i); tab('I2 .snapshots, Abfrage %d' % i, ['dur_b', 'wall_b', 'run_b', 'cpu_b', 'deser_b', 'rest_b', 'dur_erste', 'dur_letzte', 'run_erste', 'run_letzte', 'deser_erste', 'deser_letzte', 'rest_erste', 'rest_letzte'])
print('\n=== 7 Write-Job (Positionen 1-8), Laeufe ab 800 Commits: Steigung ms je 1000 Commits'); x = Z[(Z.was == 'W Write-Job') & (Z.commits >= 800)]; print(x[['format', 'messung', 'sf', 'mopt', 'dur_b', 'cpu_b', 'dur_erste', 'dur_letzte']].round(1).to_string(index=False))
print('\n=== 8 Spannen der drei Laeufe, SF 500/160k (Minimum, Median, Maximum)')
def sp(was, cols, mess):
    x = R[(R.was == was) & (R.sf == 500) & (R.mopt == 160000) & (R.messung == mess)]
    if len(x): print('  %-36s %-4s ' % (was, mess) + ' | '.join('%s %.4g / %.4g / %.4g' % (c, x[c].min(), x[c].median(), x[c].max()) for c in cols))
for m in ('mit', 'ohne'):
    sp('D1 Job vor dem Write', ['inrecs_b', 'dur_b', 's_in_b', 's_50_b', 'cpu_b', 's_in_cpu_b', 'dur_erste', 'dur_letzte', 's_in_erste', 's_in_letzte', 's_50_erste', 's_50_letzte', 'cpu_erste', 'cpu_letzte', 'shw_letzte'], m)
    sp('D2 Pos. 9: zweiter Snapshot-Job', ['inrecs_b', 'dur_b', 'dur_erste', 'dur_letzte'], m); sp('D3 Pos. 9: Schreiben des Checkpoints', ['inrecs_b', 'dur_b', 's_1_b', 's_1_cpu_b', 'dur_erste', 'dur_letzte', 's_1_erste', 's_1_letzte'], m)
    sp('D4 Job nach dem Write (Pos. 1-8)', ['dur_b', 'dur_erste', 'dur_letzte'], m); sp('W Write-Job', ['run_erste', 'run_letzte', 'cpu_erste', 'cpu_letzte', 'dur_erste', 'dur_letzte'], m)
for w in ('D5 Historie, Aufruf 1', 'D5 Historie, Aufruf 2'): sp(w, ['inrecs_b', 'dur_b', 'run_b', 'cpu_b', 'dur_erste', 'dur_letzte', 'run_erste', 'run_letzte', 'cpu_erste', 'cpu_letzte', 'deser_letzte'], 'mit')
sp('I1 .entries', ['inrecs_b', 'dur_b', 'run_b', 'cpu_b', 'dur_erste', 'dur_letzte', 'run_erste', 'run_letzte', 'cpu_erste', 'cpu_letzte'], 'mit')
for i in range(1, 5): sp('I2 .snapshots, Abfrage %d' % i, ['inrecs_b', 'dur_b', 'run_b', 'deser_b', 'rest_b', 'dur_erste', 'dur_letzte', 'run_erste', 'run_letzte', 'deser_erste', 'deser_letzte', 'rest_erste', 'rest_letzte'], 'mit')
x = R[(R.was == 'D1 Job vor dem Write') & (R.commits >= 800)].copy(); x['us'] = x.dur_b / x.inrecs_b; x['a_in'] = x.s_in_b / x.dur_b; x['a_50'] = x.s_50_b / x.dur_b; x['par'] = x.s_in_cpu_b / x.s_in_b; x['bytes'] = x.shw_letzte / x.inrecs_letzte
print('  Job vor dem Write, alle 24 Laeufe ab 800 Commits: Mikrosekunden je Datensatz %.1f bis %.1f (Median %.1f) | Anteil lesende Stage %.2f bis %.2f | Anteil Stage mit 50 Tasks %.2f bis %.2f | CPU/Dauer der lesenden Stage %.2f bis %.2f | Shuffle-Bytes je Datensatz %.0f bis %.0f' % (x.us.min(), x.us.max(), x.us.median(), x.a_in.min(), x.a_in.max(), x.a_50.min(), x.a_50.max(), x.par.min(), x.par.max(), x.bytes.min(), x.bytes.max()))
print(x.groupby(['messung', 'sf', 'mopt'])[['us', 'a_in', 'a_50', 'par']].agg(['min', 'max']).round(2).to_string())

print('\n=== 9 Gelesene Datensaetze je Commit, direkte Anpassung je Lauf ueber alle Micro-Batches (ohne Klassen): Steigung und R2, alle Laeufe')
D = []
for r in sorted(L.laeufe(), key=lambda r: (r['format'], r['messung'], r['sf'], r['mopt'], r['rep'])):
    K = pd.read_csv(os.path.join(E, 'stagekennzahlen', r['kennung'] + '.csv.gz')); K = K[(K.batch > 0) & (K.rc > 0.6 * r['mopt'])].copy(); K['pos'] = K.batch % 10; G = {}
    if r['format'] == 'delta':
        G['D1 Job vor dem Write'] = K[(K.cls == 'A_v') & (K.k == 0)]; p9 = K[(K.cls == 'A_n') & (K.pos == 9)]; G['D2 Pos. 9: zweiter Snapshot-Job'] = p9[p9.k == 1]; G['D3 Pos. 9: Schreiben des Checkpoints'] = p9[p9.k == 2]
        if r['messung'] == 'mit':
            q = K[(K.cls == 'Q') & (K.ntasks == 80)].copy(); q['i'] = q.groupby('batch').cumcount(); G['D5 Historie, Aufruf 1'] = q[q.i == 0]; G['D5 Historie, Aufruf 2'] = q[q.i == 1]
    elif r['messung'] == 'mit':
        q = K[K.cls == 'Q'].copy(); q['nq'] = q.groupby('batch').job.transform('count'); q = q[q.nq == 10]; G['I1 .entries'] = q[q.k == 1]
        for i, k in enumerate((0, 5, 8, 9)): G['I2 .snapshots, Abfrage %d' % (i + 1)] = q[q.k == k]
        G['I3 .manifests'] = q[q.k == 6]
    for was, g in G.items():
        if len(g) < 10: continue
        s, a = np.polyfit(g.batch, g.inrecs, 1); D.append(dict(format=r['format'], messung=r['messung'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'], was=was, n=len(g), anteil=len(g) / K.batch.nunique(), b=s, a=a, r2=np.corrcoef(g.batch, g.inrecs)[0, 1] ** 2, max_abw=(g.inrecs - (a + s * g.batch)).abs().max()))
D = pd.DataFrame(D); D.to_csv(os.path.join(E, 'stagekennzahlen_datensaetze.csv'), index=False)
print(D.groupby('was').agg(laeufe=('b', 'size'), b_min=('b', 'min'), b_median=('b', 'median'), b_max=('b', 'max'), a_median=('a', 'median'), r2_min=('r2', 'min'), max_abw=('max_abw', 'max'), anteil_min=('anteil', 'min')).round(4).to_string())
x = D[D.was == 'D1 Job vor dem Write']; print('  D1 nach Messung:', x.groupby('messung').b.agg(['size', 'min', 'max']).round(4).to_dict('index'))
