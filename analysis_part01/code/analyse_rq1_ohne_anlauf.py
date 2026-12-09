# Laeufe ohne Messung (6.12.2026): Sind die ersten 55 Commits eines Laufs laenger als die folgenden?
# Regulaere Micro-Batches: ohne verzoegerte Schreib-Task (maxw - medw > 250 ms); Delta zusaetzlich nur Appends mit drei Jobs.
# Dazu: Micro-Batches mit Append > 2 x Laufmedian je Lauf (gestoerte Abschnitte).
import os, re, glob
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(H, '..', 'results')
out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
R = []
for f in sorted(glob.glob(os.path.join(E, 'batches_ohne', '*.csv'))):
    m = re.search(r'_(delta|iceberg)\d+_nometrics_r(\d+)_store_sales_sf(\d+)_mopt(\d+)_.*__(app-[\d-]+)\.csv', os.path.basename(f)); assert m, f
    fmt, rep, sf, mopt, app = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4)), m.group(5)
    d = pd.read_csv(f); d = d[(d.b >= 1) & (d.rows >= 0.6 * mopt)]
    med = d.append.median(); lang = d[d.append > 2 * med]
    reg = d[(d.maxw - d.medw) <= 250]
    if fmt == 'delta': reg = reg[reg.njobs == 3]
    w = lambda a, b, D=reg: D[(D.b >= a) & (D.b <= b)].append.median() if len(D[(D.b >= a) & (D.b <= b)]) >= 10 else np.nan
    R.append(dict(format=fmt, sf=sf, mopt=mopt, rep=rep, app=app, n=len(d), median=med, n_lang=len(lang), anteil_lang=len(lang) / len(d),
                  lang_1_55=int((lang.b <= 55).sum()), lang_56_440=int(((lang.b > 55) & (lang.b <= 440)).sum()),
                  mittel=d.append.mean(), reg_1_55=w(1, 55), reg_56_110=w(56, 110), reg_111_220=w(111, 220), alle_1_55=w(1, 55, d), alle_56_110=w(56, 110, d)))
R = pd.DataFrame(R); R['anlauf_%'] = (R.reg_1_55 / R.reg_111_220.where(R.reg_111_220.notna(), R.reg_56_110) - 1) * 100
R['mittel/median'] = R.mittel / R['median']
R.to_csv(os.path.join(E, 'rq1_ohne_anlauf_laeufe.csv'), index=False)
pd.set_option('display.width', 260)
p('Laeufe ohne Messung: Append (ms, Anker aus dem Event Log) je Lauf; "lang" = Append > 2 x Laufmedian')
p(R.drop(columns=['app']).round({'median': 0, 'anteil_lang': 3, 'mittel': 0, 'reg_1_55': 0, 'reg_56_110': 0, 'reg_111_220': 0, 'alle_1_55': 0, 'alle_56_110': 0, 'anlauf_%': 1, 'mittel/median': 2}).to_string(index=False))
p(); p('Apps:'); p(R[['format', 'sf', 'mopt', 'rep', 'app']].to_string(index=False))
open(os.path.join(E, 'analyse_rq1_ohne_anlauf_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
