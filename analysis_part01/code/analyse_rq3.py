#!/usr/bin/env python3
"""RQ3: Welche Abschnitte bleiben unter interner Messung unveraendert? Vergleich der Laeufe mit und ohne interne Messung bei SF 50 (je 9 Laeufe je Format).
Beide Gruppen mit denselben Ankern aus dem Event Log (ohne: batches_ohne; mit: batches_mit_eventloganker). Zellenwert = Median der drei Laufmediane.
0) Abgleich der Event-Log-Anker mit den prozessinternen Ankern in den Laeufen mit Messung.
1) Ebenen Trigger/addBatch/Append und Phasen ausserhalb von addBatch.  2) Abschnitte des Appends, Jobs im Append.  3) langsamste Schreib-Task.
4) Zehnerzyklus (Delta).  5) Zustandsabhaengigkeit je Lauf.  6) Was die Messung hinzufuegt: Jobs, Lesevorgaenge, Jobklassen ausserhalb des Appends.
Schreibt results/rq3_*.csv und abbildungen/rq3_*.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import laufliste as L
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.ERGEBNISSE; AB = os.path.join(E, 'abbildungen'); D = []; K0 = []
EV = ['trig', 'addBatch', 'preAppend', 'append', 'postAppend', 'preWrite', 'physWrite', 'postWrite', 'latestOffset', 'wal', 'plan', 'commitOff', 'getBatch', 'maxw', 'medw']
JK = ['batch', 'rc', 'd_A_v', 'd_A_w', 'd_A_n', 'd_S_pre', 'd_S_post', 'd_V', 'd_Q', 'd_M', 'n_A_v', 'n_A_n', 'n_jobs', 'D_app', 'D_rest', 'reads', 'tasks']
for r in [r for r in L.laeufe() if r['sf'] == 50]:
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz')); j = j[(j.batch > 0) & (j.rc > 0.6 * r['mopt'])]
    e = pd.read_csv(os.path.join(E, 'batches_ohne' if r['messung'] == 'ohne' else 'batches_mit_eventloganker', r['kennung'] + '.csv')).rename(columns={'b': 'batch'})
    d = j[JK].merge(e[['batch'] + EV], on='batch', how='inner'); assert len(d) == len(j), (r['kennung'], len(d), len(j))
    if r['messung'] == 'mit':
        m = j[['batch', 'append', 'preWrite', 'physWrite', 'postWrite', 'preAppend', 'postAppend']].merge(e[['batch', 'append', 'preWrite', 'physWrite', 'postWrite', 'preAppend', 'postAppend']], on='batch', suffixes=('_p', '_e'))
        K0.append(dict(format=r['format'], mopt=r['mopt'], rep=r['rep'], **{c: (m[c + '_e'] - m[c + '_p']).median() for c in ['append', 'preWrite', 'physWrite', 'postWrite', 'preAppend', 'postAppend']}, **{c + '_max': (m[c + '_e'] - m[c + '_p']).abs().max() for c in ['physWrite', 'postWrite']}))
    d['ausser'] = d.trig - d.addBatch; d['nichtAppend'] = d.addBatch - d.append; d['ex'] = d.maxw - d.medw; d['lang'] = d.ex > 250; d['pos'] = d.batch % 10
    for k in ['format', 'messung', 'mopt', 'rep']: d[k] = r[k]
    D.append(d)
D = pd.concat(D, ignore_index=True); key = ['format', 'mopt', 'messung']; K0 = pd.DataFrame(K0)
print('SF 50: Laeufe', D.groupby(['format', 'messung', 'mopt', 'rep']).ngroups, 'Batches', len(D), D.groupby('messung').size().to_dict())
print('\n=== 0 Laeufe mit Messung: Event-Log-Anker minus prozessinterne Anker, Median je Batch (ms), Median ueber die drei Laeufe'); print(K0.groupby(['format', 'mopt']).median(numeric_only=True).drop(columns='rep').round(1).to_string())
def zelle(cols, sel=None):
    x = D if sel is None else D[sel]; R = x.groupby(key + ['rep'])[cols].median(); return R, R.groupby(level=[0, 1, 2]).median()
def vergleich(cols, titel, datei, sel=None):
    R, Z = zelle(cols, sel); out = []
    for (f, mo), z in Z.groupby(level=[0, 1]):
        for c in cols:
            a = z.loc[(f, mo, 'mit'), c]; b = z.loc[(f, mo, 'ohne'), c]; ra = R.loc[(f, mo, 'mit'), c]; rb = R.loc[(f, mo, 'ohne'), c]
            out.append(dict(format=f, mopt=mo, groesse=c, mit=a, ohne=b, diff=a - b, verh=a / b if b else np.nan, mit_min=ra.min(), mit_max=ra.max(), ohne_min=rb.min(), ohne_max=rb.max(), ueberlappt=(ra.min() <= rb.max()) and (rb.min() <= ra.max())))
    out = pd.DataFrame(out); out.to_csv(os.path.join(E, datei), index=False); print('\n=== ' + titel); print(out.round(3).to_string(index=False)); return out
V1 = vergleich(['trig', 'addBatch', 'ausser', 'preAppend', 'append', 'postAppend', 'nichtAppend', 'latestOffset', 'wal', 'plan', 'commitOff', 'getBatch'], '1 Ebenen (ms): mit / ohne Messung; ueberlappt = Spannen der drei Laufmediane ueberlappen', 'rq3_ebenen.csv')
V2 = vergleich(['append', 'preWrite', 'physWrite', 'postWrite', 'd_A_v', 'd_A_w', 'd_A_n', 'D_app', 'n_A_v', 'n_A_n', 'medw', 'maxw'], '2 Abschnitte des Appends (ms), Delta ohne Zyklus-Batches (pos 9) und ohne pos 0', 'rq3_append.csv', sel=~((D.format == 'delta') & D.pos.isin([9, 0])))
V2a = vergleich(['append', 'preWrite', 'physWrite', 'postWrite'], '2a Abschnitte des Appends (ms), alle Batches', 'rq3_append_alle.csv')
print('\n=== 3 Langsamste Schreib-Task: Anteil Batches (langsamste > Median-Task + 250 ms) je Lauf; phys. Write ohne solche Batches')
a = D.groupby(key + ['rep']).lang.mean().unstack('rep'); print(a.round(2).to_string())
V3 = vergleich(['physWrite', 'medw'], '3a phys. Write und Median-Task nur in Batches ohne langsame Task', 'rq3_physwrite_ohne_langsame_task.csv', sel=~D.lang)
print('\n=== 4 Delta Zehnerzyklus: Median nach Position (pos 1-8, 9, 0), ms')
x = D[D.format == 'delta'].assign(p=lambda d: np.where(d.pos == 9, 'p9', np.where(d.pos == 0, 'p0', 'p1_8')))
Zy = x.groupby(['mopt', 'messung', 'rep', 'p'])[['preWrite', 'postWrite', 'physWrite', 'append', 'd_A_v', 'd_A_n', 'n_A_v', 'n_A_n']].median().groupby(level=[0, 1, 3]).median(); Zy.to_csv(os.path.join(E, 'rq3_zyklus.csv')); print(Zy.round(0).unstack('p').to_string())
print('    Anteil pos 9 mit 3 Jobs nach dem Write:', x[x.pos == 9].groupby('messung').apply(lambda d: (d.n_A_n >= 3).mean()).round(3).to_dict(), '| andere Positionen:', x[x.pos != 9].groupby('messung').apply(lambda d: (d.n_A_n >= 3).mean()).round(3).to_dict())
print('\n=== 5 Zustandsabhaengigkeit je Lauf (160k, 899 Commits): Steigung ms je 1000 Commits auf Klassenmedianen (100 Commits), Median und Spanne der drei Laeufe')
S = []
for (f, m, rep), g in D[(D.mopt == 160000) & ~((D.format == 'delta') & D.pos.isin([9, 0]))].groupby(['format', 'messung', 'rep']):
    b = g.assign(k=g.batch // 100 * 100 + 50).groupby('k')[['preWrite', 'physWrite', 'postWrite', 'd_A_v']].median().iloc[:-1] if False else g.assign(k=g.batch // 100 * 100 + 50).groupby('k')[['preWrite', 'physWrite', 'postWrite', 'd_A_v']].median()
    for c in b.columns: S.append(dict(format=f, messung=m, rep=rep, groesse=c, b=np.polyfit(b.index, b[c].values, 1)[0] * 1000, erste=b[c].iloc[0], letzte=b[c].iloc[-1]))
S = pd.DataFrame(S); S.to_csv(os.path.join(E, 'rq3_steigung_laeufe.csv'), index=False); print(S.groupby(['format', 'groesse', 'messung']).agg(b=('b', 'median'), b_min=('b', 'min'), b_max=('b', 'max'), erste=('erste', 'median'), letzte=('letzte', 'median')).round(1).to_string())
V6 = vergleich(['n_jobs', 'reads', 'tasks', 'd_S_pre', 'd_S_post', 'd_V', 'd_Q', 'd_M', 'D_rest', 'nichtAppend'], '6 Ausserhalb des Appends: Jobs je Batch, Lesevorgaenge der Quelle (Vielfaches der Batchgroesse), Jobklassen (ms)', 'rq3_ausserhalb.csv')
# Abbildung 5: Trigger-Zusammensetzung mit/ohne
R, Z = zelle(['trig', 'append', 'nichtAppend', 'ausser']); fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); lab = {160000: '160k', 640000: '640k', 2560000: '2.56M'}
for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
    for jx, mo in enumerate([160000, 640000, 2560000]):
        for kx, m in enumerate(['mit', 'ohne']):
            z = Z.loc[(f, mo, m)]; x0 = jx + (kx - 0.5) * 0.38; ax[i].bar(x0, z.append, width=0.34, color='#525252', edgecolor='black', linewidth=0.5, label='append' if jx == 0 and kx == 0 else None)
            ax[i].bar(x0, z.nichtAppend + z.ausser, bottom=z.append, width=0.34, color='#ffffff', edgecolor='black', linewidth=0.5, hatch='///', label='rest of the trigger' if jx == 0 and kx == 0 else None); ax[i].text(x0, z.trig + 250, 'with' if m == 'mit' else 'without', ha='center', fontsize=6.5, rotation=90, va='bottom')
    ax[i].set_xticks(range(3)); ax[i].set_xticklabels([lab[m] for m in lab]); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('records per micro-batch (MOPT)', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(axis='y', linewidth=0.3); ax[i].set_ylim(0, 25500)
ax[0].set_ylabel('time (ms)', fontsize=9); ax[0].legend(fontsize=8, frameon=False, loc='upper left'); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq3_trigger_mit_ohne.png'), dpi=300); plt.close(fig)
