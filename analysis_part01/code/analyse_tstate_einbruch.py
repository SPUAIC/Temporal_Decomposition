# Einbruch von T_state um Commit 6.200 (Iceberg, SF 500 / 160k, Laeufe mit Messung) gegen die Zustandsgroessen geprueft (6.12.2026).
# Aussage in 4.3.4: T_state liegt dort 0,1 bis 0,2 s unter der Geraden; es folgt der Gesamtgroesse der Manifeste (r = 0,82 bis 0,93), nicht ihrer Zahl.
# Geprueft: Verlauf von T_state, Gesamtgroesse und Zahl der Manifeste in Klassen von 100 Commits; Korrelationen roh und nach Abzug des linearen Trends ueber die Commits.
import os, glob, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import laufliste as L
E = L.ERGEBNISSE; Wz = E
while not os.path.isdir(os.path.join(Wz, 'iceberg')): Wz = os.path.dirname(Wz)
out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 400); K = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit' and r['format'] == 'iceberg' and int(r['sf']) == 500 and int(r['mopt']) == 160000]:
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'd_Q', 'postWrite'])
    m = pd.read_csv(glob.glob(os.path.join(Wz, r['ordner'], 'metrics_ingestion*.csv'))[0], usecols=lambda c: c in ['micro_batch_id', 'manifest_file_count', 'manifest_total_size_mib']).rename(columns={'micro_batch_id': 'batch'})
    d = j.merge(m, on='batch', how='left'); d = d[(d.batch > 0) & (d.rc > 0.6 * 160000)].dropna(subset=['manifest_total_size_mib']).copy(); rep = int(r['rep'])
    res = lambda y: y - np.polyval(np.polyfit(d.batch, y, 1), d.batch)
    d['rQ'], d['rS'], d['rN'] = res(d.d_Q), res(d.manifest_total_size_mib), res(d.manifest_file_count)
    c = lambda a, b: np.corrcoef(a, b)[0, 1]
    p('Lauf %d (%s): n = %d | r(Q, Commits) %.3f | r(Q, MiB) %.3f | r(Q, Zahl) %.3f | r(MiB, Commits) %.3f || nach Abzug des Trends: r(Q, MiB) %.3f | r(Q, Zahl) %.3f'
      % (rep, r['kennung'].split('__')[-1], len(d), c(d.d_Q, d.batch), c(d.d_Q, d.manifest_total_size_mib), c(d.d_Q, d.manifest_file_count), c(d.manifest_total_size_mib, d.batch), c(d.rQ, d.rS), c(d.rQ, d.rN)))
    k = d.assign(k=d.batch // 100 * 100 + 50).groupby('k').agg(Q=('d_Q', 'median'), rQ=('rQ', 'median'), MiB=('manifest_total_size_mib', 'median'), rMiB=('rS', 'median'), zahl=('manifest_file_count', 'median'), zahl_min=('manifest_file_count', 'min'), zahl_max=('manifest_file_count', 'max')).reset_index(); k['rep'] = rep; K.append(k)
    p('   Klassenmediane: r(rQ, rMiB) %.3f | r(rQ, Zahl) %.3f | kleinster rQ %.0f ms bei k = %d | MiB je 1000 Commits %.2f' % (c(k.rQ, k.rMiB), c(k.rQ, k.zahl), k.rQ.min(), k.loc[k.rQ.idxmin(), 'k'], np.polyfit(d.batch, d.manifest_total_size_mib, 1)[0] * 1000))
K = pd.concat(K); K.to_csv(os.path.join(E, 'tstate_einbruch_klassen.csv'), index=False)
p(); p('Klassen 5.000 bis 7.500 (Median je Klasse von 100 Commits): rQ = T_state minus Gerade [ms], MiB, rMiB = MiB minus Gerade, Zahl der Manifeste (Median, Min-Max)')
for rep, k in K.groupby('rep'):
    x = k[(k.k >= 5000) & (k.k <= 7500)]
    p('Lauf', rep); p(x[['k', 'Q', 'rQ', 'MiB', 'rMiB', 'zahl', 'zahl_min', 'zahl_max']].round(1).to_string(index=False))
open(os.path.join(E, 'analyse_tstate_einbruch_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')

# --- Nachtrag: Welche Abfrage traegt den Einbruch? (zustandsabfragen_einzeln_batches.csv.gz; Laufzeit je Abfrage und Micro-Batch)
z = pd.read_csv(os.path.join(E, 'zustandsabfragen_einzeln_batches.csv.gz')); z = z[(z.format == 'iceberg') & (z.sf == 500) & (z.mopt == 160000) & (z.batch > 0)]
Q = ['snap_letzter', 'snap_zeile1', 'snap_zeile2', 'snap_zeile3', 'entries', 'manifests', 'tblprops']
p(); p('Abweichung von der Geraden je Abfrage [ms], Median der Klasse; Klassen 5.950 bis 6.450; je Lauf')
for rep, d in z.groupby('rep'):
    d = d.dropna(subset=Q).copy()
    for q in Q: d['r_' + q] = d[q] - np.polyval(np.polyfit(d.batch, d[q], 1), d.batch)
    k = d.assign(k=d.batch // 100 * 100 + 50).groupby('k')[['r_' + q for q in Q] + Q].median()
    x = k.loc[5950:6450, ['r_' + q for q in Q]].round(0); x['summe'] = x.sum(axis=1)
    p('Lauf', rep); p(x.to_string()); p('   Niveau in Klasse 6250 [ms]: ' + ', '.join('%s %.0f' % (q, k.loc[6250, q]) for q in Q))
open(os.path.join(E, 'analyse_tstate_einbruch_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
