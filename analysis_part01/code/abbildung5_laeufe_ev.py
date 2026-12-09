#!/usr/bin/env python3
"""Abbildung 5 nach der Regel aus 3.8 (8.12.2026).
Zeit nach dem physischen Write (TpostWrite) nach Lage im Zehnerzyklus (Commit-Nummer mod 10), beide Formate, die 72 Laeufe mit interner
Messung, Anker aus dem Event Log (daten_ev.lade), Micro-Batches wie in analyse_rq2_ev.py (batch > 0, rc > 0,6 * MOPT).
Zusammenfassung: Median je Lauf und Position, dann Median der drei Laeufe je Zelle (Regel aus 3.8), dann Median ueber die vier SF je MOPT.
Bisher (analyse_rq2_ev.py, rq2_zyklus_postwrite_ev.png): Median ueber alle Micro-Batches der drei Laeufe je Zelle, dann Median ueber die SF.
Die Zeichnung ist unveraendert aus analyse_rq2_ev.py uebernommen (Funktion zeichne).
Schreibt results/rq2_zyklus_position_laeufe_ev.csv und results/abbildungen/rq2_zyklus_postwrite_laeufe_ev.png;
die bisherige Abbildung rq2_zyklus_postwrite_ev.png bleibt erhalten."""
import os, pandas as pd, numpy as np
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
plt.rcParams['font.family'] = 'sans-serif'   # DejaVu Sans wie in den uebrigen Abbildungen, auch wo eine geaenderte matplotlibrc eine andere Schrift vorgibt
import laufliste as L
import daten_ev as EV
E = L.ERGEBNISSE


def rechne():
    D = []
    for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
        d = EV.lade(r, usecols=['format', 'sf', 'mopt', 'rep', 'batch', 'rc', 'postWrite']); D.append(d[(d.batch > 0) & (d.rc > 0.6 * r['mopt'])])
    D = pd.concat(D, ignore_index=True); D['pos'] = D.batch % 10
    Z = D.groupby(['format', 'mopt', 'sf', 'rep', 'pos']).postWrite.median().groupby(level=['format', 'mopt', 'sf', 'pos']).median()   # Laufmedian, dann Median der drei Laeufe
    Q = Z.groupby(level=['format', 'mopt', 'pos']).median()                                                                               # Median ueber die vier SF
    P = D.groupby(['format', 'mopt', 'sf', 'pos']).postWrite.median().groupby(level=['format', 'mopt', 'pos']).median()                  # bisherige Rechnung (gepoolt), nur zum Vergleich
    return D, Q, P


def zeichne(Q):
    fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); lab = {160000: '160k', 640000: '640k', 2560000: '2.56M'}; col = {160000: '#ffffff', 640000: '#bdbdbd', 2560000: '#525252'}
    for i, (f, t) in enumerate([('iceberg', 'Iceberg'), ('delta', 'Delta Lake')]):
        q = Q.loc[f].unstack('pos')
        for j, mo in enumerate([160000, 640000, 2560000]): ax[i].bar(np.arange(10) + (j - 1) * 0.27, q.loc[mo].values, width=0.27, color=col[mo], edgecolor='black', linewidth=0.5, label=lab[mo])
        ax[i].set_xticks(range(10)); ax[i].set_title(t, fontsize=10); ax[i].set_xlabel('commit number modulo 10', fontsize=9); ax[i].tick_params(labelsize=8); ax[i].grid(axis='y', linewidth=0.3)
    ax[0].set_ylabel('time after the physical write (ms)', fontsize=9); ax[0].legend(fontsize=8, frameon=False, title='MOPT', title_fontsize=8); fig.tight_layout()
    return fig


if __name__ == '__main__':
    D, Q, P = rechne()
    print('Micro-Batches', len(D), '| Laeufe', D.groupby(['format', 'sf', 'mopt', 'rep']).ngroups)
    pd.DataFrame({'postWrite_laeufe': Q, 'postWrite_gepoolt': P}).reset_index().to_csv(os.path.join(E, 'rq2_zyklus_position_laeufe_ev.csv'), index=False)
    print('groesste Abweichung Laufmediane gegen gepoolt (ms):', (Q - P).abs().groupby(level='format').max().round(1).to_dict())
    print(Q.unstack('pos').round(0).to_string())
    fig = zeichne(Q); fig.savefig(os.path.join(E, 'abbildungen', 'rq2_zyklus_postwrite_laeufe_ev.png'), dpi=300); plt.close(fig)
