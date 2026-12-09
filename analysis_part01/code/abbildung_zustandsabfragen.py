#!/usr/bin/env python3
"""Abbildung: Laufzeit der Abfragen des Tabellenzustands (Q) je Micro-Batch gegen die Zahl der Commits, alle 72 Laeufe mit Messung. Schreibt abbildungen/zustandsabfragen.png."""
import os, glob, pandas as pd, numpy as np, warnings; warnings.filterwarnings('ignore')
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
import laufliste as L
E = L.ERGEBNISSE; fig, ax = plt.subplots(1, 2, figsize=(7.2, 3.0), sharey=True); LS = {160000: 'solid', 640000: (0, (4, 2)), 2560000: (0, (1, 1.5))}; LB = {160000: '160k', 640000: '640k', 2560000: '2.56M'}; seen = set()
for r in [r for r in L.laeufe() if r['messung'] == 'mit']:
    j = pd.read_csv(os.path.join(E, 'jobklassen', r['kennung'] + '.csv.gz'), usecols=['batch', 'rc', 'd_Q']); mopt = int(r['mopt']); j = j[(j.batch > 0) & (j.rc > 0.6 * mopt)]; w = 100 if j.batch.max() > 300 else 20
    c = j.assign(k=j.batch // w * w + w / 2).groupby('k').d_Q.median(); a = ax[0 if r['format'] == 'iceberg' else 1]; key = (r['format'], mopt)
    a.plot(c.index, c.values, color='black', linestyle=LS[mopt], linewidth=0.6, label=LB[mopt] if key not in seen else None); seen.add(key)
for a, t in zip(ax, ['Iceberg', 'Delta Lake']):
    a.set_title(t, fontsize=9); a.set_xlabel('commits on the target table', fontsize=9); a.tick_params(labelsize=8); a.grid(linewidth=0.3); a.set_ylim(bottom=0); a.legend(fontsize=8, frameon=False, title='records per micro-batch', title_fontsize=8)
ax[0].set_ylabel('run time of the state queries (ms)', fontsize=9); fig.tight_layout(); fig.savefig(os.path.join(E, 'abbildungen', 'zustandsabfragen.png'), dpi=300); plt.close(fig); print('ok')
