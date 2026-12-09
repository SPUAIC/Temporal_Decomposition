#!/usr/bin/env python3
"""Fassung fuer Weg a (6.12.2026): alle Anker aus dem Event Log (keine Anker aus der internen Messung); zweite Ebene heisst Callback. Erzeugt aus abbildung_messmodell.py.
Schema des Messmodells: Anker und drei Ebenen verschachtelter Abschnitte eines Micro-Batches. Nicht massstaeblich.
Aufruf: abbildung_messmodell.py [AUSGABE.png]"""
import sys, matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle
from matplotlib.lines import Line2D
plt.rcParams.update({'font.family': 'serif', 'font.serif': ['Times New Roman', 'Liberation Serif', 'DejaVu Serif'], 'mathtext.fontset': 'stix', 'font.size': 9})
out = sys.argv[1] if len(sys.argv) > 1 else 'messmodell.png'
X = dict(P0=0.0, S0=2.0, A0=3.6, A1=4.9, A2=7.3, A3=8.6, S1=10.2, E=11.2); H = 0.62
fig, ax = plt.subplots(figsize=(7.0, 2.9)); ax.set_xlim(-1.25, 11.45); ax.set_ylim(-0.75, 4.25); ax.axis('off')
def box(x0, x1, y, text, hatch=None, fc='white', fs=9):
    ax.add_patch(Rectangle((x0, y), x1 - x0, H, fc=fc, ec='black', lw=0.8, hatch=hatch)); ax.text((x0 + x1) / 2, y + H / 2, text, ha='center', va='center', fontsize=fs, bbox=dict(fc='white', ec='none', pad=1.2) if hatch else None)
G = '0.88'
# Ebene Trigger
box(X['P0'], X['S0'], 3, 'engine phases\nbefore addBatch', fs=7.5); box(X['S0'], X['S1'], 3, r'$T_{\mathrm{addBatch}}$'); box(X['S1'], X['E'], 3, r'$T_{\mathrm{commitOffsets}}$', fs=7)
ax.annotate('', xy=(X['P0'], 3.95), xytext=(X['E'], 3.95), arrowprops=dict(arrowstyle='<->', lw=0.8)); ax.text((X['P0'] + X['E']) / 2, 4.02, r'$T_{\mathrm{trigger}}$', ha='center', va='bottom')
# Ebene addBatch
box(X['S0'], X['A0'], 2, r'$T_{\mathrm{preAppend}}$', hatch='////', fs=8.5); box(X['A0'], X['A3'], 2, r'$T_{\mathrm{append}}$', fc=G); box(X['A3'], X['S1'], 2, r'$T_{\mathrm{postAppend}}$', hatch='////', fs=8.5)
# Ebene Append
box(X['A0'], X['A1'], 1, r'$T_{\mathrm{preWrite}}$', fc=G, fs=8.5); box(X['A1'], X['A2'], 1, r'$T_{\mathrm{physWrite}}$', fc=G); box(X['A2'], X['A3'], 1, r'$T_{\mathrm{postWrite}}$', fc=G, fs=8.5)
for y, t in [(3, 'Trigger'), (2, 'Callback'), (1, 'Append')]: ax.text(-1.2, y + H / 2, t, ha='left', va='center', fontsize=9, style='italic')
# Anker
unten = dict(P0=3, S0=2, A0=1, A1=1, A2=1, A3=1, S1=2)
for k, lab in [('P0', r'$P_0$'), ('S0', r'$S_0$'), ('A0', r'$A_0$'), ('A1', r'$A_1$'), ('A2', r'$A_2$'), ('A3', r'$A_3$'), ('S1', r'$S_1$')]:
    ax.plot([X[k], X[k]], [0.45, unten[k]], color='black', lw=0.6, ls=(0, (3, 2)))
    inproc = False; ax.plot(X[k], 0.45, marker='o' if inproc else 's', ms=5.5, mfc='black' if inproc else 'white', mec='black', mew=0.8, clip_on=False); ax.text(X[k], 0.12, lab, ha='center', va='top', fontsize=9.5)
ax.annotate('', xy=(X['E'] + 0.2, 0.45), xytext=(-0.3, 0.45), arrowprops=dict(arrowstyle='->', lw=0.7)); ax.text(X['E'] + 0.2, 0.3, 'time', ha='right', va='top', fontsize=8)
leg = [Line2D([], [], marker='s', ls='', mfc='white', mec='black', ms=5.5, label='anchor from the event log'),
       Rectangle((0, 0), 1, 1, fc='white', ec='black', hatch='////', label='contains instrumentation work'), Rectangle((0, 0), 1, 1, fc=G, ec='black', label='no instrumentation code executed')]
ax.legend(handles=leg, loc='lower center', bbox_to_anchor=(0.5, -0.06), ncol=3, frameon=False, fontsize=7.5, handlelength=1.4, columnspacing=1.2, handletextpad=0.5)
fig.subplots_adjust(left=0.01, right=0.99, top=0.99, bottom=0.04); fig.savefig(out, dpi=300); print('geschrieben', out)
