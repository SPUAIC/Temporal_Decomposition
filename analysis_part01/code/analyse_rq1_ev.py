#!/usr/bin/env python3
"""Fassung mit Ankern aus dem Event Log in allen Laeufen (Weg a, 6.12.2026): erzeugt aus analyse_rq1.py durch Ersetzen des Einlesens (daten_ev.lade) und der Ausgabenamen (Endung _ev). Rechnung unveraendert.
RQ1: Aufbau des Appends in beiden Ausfuehrungskontexten; Abhaengigkeit der Abschnitte von der Zahl der Datensaetze.
Laeufe mit interner Messung (72). Zellenwert = Median der drei Laufmediane.
Zusaetzlich zustandsgleicher Vergleich: nur die Commits 1 bis 55 jedes Laufs (kleinste Laufzeit im Versuchsplan), damit die Batchgroesse
nicht mit dem Tabellenzustand vermengt ist.
Schreibt results/rq1_zellen.csv, rq1_tabelle_aufbau.csv, rq1_tabelle_abhaengigkeit.csv und abbildungen/rq1_*.png."""
import os, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import laufliste as L
import daten_ev as EV
pd.set_option('display.width', 250); pd.set_option('display.max_columns', 60); E = L.ERGEBNISSE; AB = os.path.join(E, 'abbildungen'); os.makedirs(AB, exist_ok=True)
I = ['append', 'preWrite', 'physWrite', 'postWrite', 'd_A_v', 'd_A_w', 'd_A_n', 'D_app']; R = []; RS = []
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    d = EV.lade(r); d = d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])]
    for c in ['preWrite', 'physWrite', 'postWrite', 'D_app']: d['s_' + c] = d[c] / d.append
    d['n_app_jobs'] = d.n_A_v + d.n_A_w + d.n_A_n; k = dict(format=r['format'], sf=r['sf'], mopt=r['mopt'], rep=r['rep'])
    R.append({**k, 'n': len(d), 'rc': d.rc.median(), **d[I + ['s_preWrite', 's_physWrite', 's_postWrite', 's_D_app', 'n_app_jobs']].median().to_dict()})
    e = d[d.batch <= 55]; RS.append({**k, 'n': len(e), 'rc': e.rc.median(), **e[I].median().to_dict()})
R = pd.DataFrame(R); RS = pd.DataFrame(RS); key = ['format', 'mopt', 'sf']; Z = R.groupby(key).median(numeric_only=True).drop(columns='rep'); ZS = RS.groupby(key).median(numeric_only=True).drop(columns='rep')
Z.to_csv(os.path.join(E, 'rq1_zellen_ev.csv')); ZS.to_csv(os.path.join(E, 'rq1_zellen_commits_1_55_ev.csv'))
g = Z.groupby(level=[0, 1]); A = []
for (f, mo), x in g:
    row = dict(format=f, mopt=mo)
    for c in I: row[c] = x[c].median(); row[c + '_min'] = x[c].min(); row[c + '_max'] = x[c].max()
    for c in ['s_preWrite', 's_physWrite', 's_postWrite', 's_D_app']: row[c + '_min'] = x[c].min() * 100; row[c + '_max'] = x[c].max() * 100
    row['n_app_jobs'] = x.n_app_jobs.median(); A.append(row)
A = pd.DataFrame(A); A.to_csv(os.path.join(E, 'rq1_tabelle_aufbau_ev.csv'), index=False)
print('=== Tabelle Aufbau des Appends (ms; Median ueber SF, in Klammern Spanne ueber SF)')
for _, a in A.iterrows():
    print('%-8s %8d | append %5.0f (%.0f-%.0f) | preWrite %5.0f (%.0f-%.0f) | physWrite %5.0f (%.0f-%.0f) | postWrite %4.0f (%.0f-%.0f) | Anteile %% pre %.0f-%.0f phys %.0f-%.0f post %.0f-%.0f | Jobs im Append %.0f | A_v %.0f A_w %.0f A_n %.0f D_app %.0f (%.0f-%.0f)' % (a.format, a.mopt, a.append, a.append_min, a.append_max, a.preWrite, a.preWrite_min, a.preWrite_max, a.physWrite, a.physWrite_min, a.physWrite_max, a.postWrite, a.postWrite_min, a.postWrite_max, a.s_preWrite_min, a.s_preWrite_max, a.s_physWrite_min, a.s_physWrite_max, a.s_postWrite_min, a.s_postWrite_max, a.n_app_jobs, a.d_A_v, a.d_A_w, a.d_A_n, a.D_app, a.D_app_min, a.D_app_max))
def fit(z, c):
    x = z.rc.values; y = z[c].values; b, a = np.polyfit(x, y, 1); r2 = np.corrcoef(x, y)[0, 1] ** 2 if y.std() > 0 else np.nan; return a, b * 1000, r2
B = []
for src, zz in [('alle Batches', Z), ('Commits 1-55', ZS)]:
    for f in ['iceberg', 'delta']:
        z = zz.loc[f].reset_index(); m = z.groupby('mopt').median(numeric_only=True)
        for c in I:
            a, b, r2 = fit(z, c); v = [m.loc[k, c] for k in (160000, 640000, 2560000)]
            B.append(dict(auswahl=src, format=f, abschnitt=c, ms_160k=v[0], ms_640k=v[1], ms_2560k=v[2], verh_2560k_160k=v[2] / v[0] if v[0] else np.nan, achsenabschnitt_ms=a, steigung_us_je_datensatz=b, r2=r2, anteil_fest_160k=a / v[0] if v[0] else np.nan, anteil_fest_2560k=a / v[2] if v[2] else np.nan))
B = pd.DataFrame(B); B.to_csv(os.path.join(E, 'rq1_tabelle_abhaengigkeit_ev.csv'), index=False)
print('\n=== Tabelle Abhaengigkeit von der Zahl der Datensaetze (Anpassung ueber die 12 Zellen je Format: y = a + b * Datensaetze)'); print(B.round(3).to_string(index=False))
print('\nDatensaetze je Batch (Median):', Z.groupby(level=1).rc.median().round(0).to_dict())
print('Zeit je Datensatz, phys. Write, µs (Median ueber SF):'); print((Z.physWrite / Z.rc * 1000).groupby(level=[0, 1]).median().round(2).unstack().to_string())
# Abbildung 1: Aufbau des Appends
lab = {160000: '160k', 640000: '640k', 2560000: '2.56M'}; fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True)
for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
    a = A[A.format == f].sort_values('mopt'); x = np.arange(3); bot = np.zeros(3)
    for c, n, col, h in [('preWrite', 'pre-write', '#bdbdbd', ''), ('physWrite', 'physical write', '#525252', ''), ('postWrite', 'post-write', '#ffffff', '///')]:
        ax[i].bar(x, a[c].values, bottom=bot, width=0.6, color=col, edgecolor='black', linewidth=0.6, hatch=h, label=n); bot += a[c].values
    ax[i].set_xticks(x); ax[i].set_xticklabels([lab[m] for m in a.mopt]); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('records per micro-batch (MOPT)', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(axis='y', linewidth=0.3)
ax[0].set_ylabel('time (ms)', fontsize=9); ax[1].legend(fontsize=8, frameon=False, loc='upper left'); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq1_aufbau_append_ev.png'), dpi=300); plt.close(fig)
# Abbildung 2: physischer Write gegen Datensaetze
fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); mk = {50: 'o', 100: 's', 200: '^', 500: 'D'}
for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
    z = Z.loc[f].reset_index(); a, b, r2 = fit(z, 'physWrite'); xs = np.array([0, 2.7e6]); ax[i].plot(xs / 1e6, a + b / 1000 * xs, color='black', linewidth=0.8)
    for sf, mm in mk.items():
        q = z[z.sf == sf]; ax[i].scatter(q.rc / 1e6, q.physWrite, marker=mm, s=22, facecolors='none', edgecolors='black', linewidths=0.7, label='SF %d' % sf)
    ax[i].set_title('%s: %.0f ms + %.2f µs per record (R² = %.3f)' % (t, a, b, r2), fontsize=8.5); ax[i].set_xlabel('records per micro-batch (millions)', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(linewidth=0.3)
ax[0].set_ylabel('physical write (ms)', fontsize=9); ax[0].legend(fontsize=8, frameon=False); fig.tight_layout(); fig.savefig(os.path.join(AB, 'rq1_physwrite_datensaetze_ev.png'), dpi=300); plt.close(fig)
