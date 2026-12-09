# Pruefung der Beziehung an den Referenzlaeufen SF 500 / 160k je Commit-Klasse (6.12.2026).
# analyse_modell3.py berichtet je Lauf den MEDIAN der relativen Abweichung ueber die Klassen (100 Commits);
# hier: Verteilung der Abweichung ueber die Klassen (Median, groesste, erste Klassen). Definitionen wie dort (Variante ohne_verz).
import os, re, glob
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(H, '..', 'results')
PA = pd.read_csv(os.path.join(E, 'modell3_parameter.csv')); out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
Z = []
for f in sorted(glob.glob(os.path.join(E, 'batches_ohne', '*sf500_mopt160000_*.csv'))):
    m = re.search(r'_(delta|iceberg)\d+_nometrics_r(\d+)_', os.path.basename(f)); fmt, rep = m.group(1), int(m.group(2))
    d = pd.read_csv(f, usecols=['b', 'rows', 'append', 'postWrite', 'maxw', 'medw']); d = d[(d.b > 0) & (d.rows > 0.6 * 160000)].sort_values('b')
    d['pos'] = d.b % 10
    lang = (d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()) > 500 if fmt == 'iceberg' else False
    reg = ~d.pos.isin([9, 0]) if fmt == 'delta' else ~lang
    x = d[reg & ((d.maxw - d.medw) <= 250)].copy(); x['k'] = x.b // 100 * 100 + 50
    pa = PA[(PA.variante == 'ohne_verz') & (PA.format == fmt) & (PA.mopt == 160000)].iloc[0]
    km = x.groupby('k').append.median(); fe = (km - (pa.T0 + pa.s * km.index / 1000)) / (pa.T0 + pa.s * km.index / 1000) * 100
    Z.append(dict(format=fmt, rep=rep, klassen=len(fe), median=fe.median(), median_abs=fe.abs().median(), max_abs=fe.abs().max(), k_max=int(fe.abs().idxmax()),
                  innerhalb_2=(fe.abs() <= 2).mean() * 100, innerhalb_5=(fe.abs() <= 5).mean() * 100, erste=fe.iloc[0], zweite=fe.iloc[1], dritte=fe.iloc[2], letzte=fe.iloc[-1]))
Z = pd.DataFrame(Z); pd.set_option('display.width', 250)
p('Referenzlaeufe SF 500 / 160k: relative Abweichung der Klassenmediane (100 Commits, regulaere Micro-Batches ohne verzoegerte Schreib-Task) von T0 + s*c, in %')
p(Z.round(2).to_string(index=False))
open(os.path.join(E, 'analyse_modell3_klassen_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
