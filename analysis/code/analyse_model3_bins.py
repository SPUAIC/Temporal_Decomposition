# Check of the relation on the reference runs SF 500 / 160k per commit bin.
# analyse_model3.py reports per run the MEDIAN of the relative deviation over the bins (100 commits);
# here: distribution of the deviation over the bins (median, largest, first bins). Definitions as there (variant without_delay).
import os, re, glob
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(H, '..', 'results')
PA = pd.read_csv(os.path.join(E, 'model3_parameter.csv')); out = []
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.append(s)
Z = []
for f in sorted(glob.glob(os.path.join(E, 'batches_without', '*sf500_mopt160000_*.csv'))):
    m = re.search(r'_(delta|iceberg)\d+_nometrics_r(\d+)_', os.path.basename(f)); fmt, rep = m.group(1), int(m.group(2))
    d = pd.read_csv(f, usecols=['b', 'rows', 'append', 'postWrite', 'maxw', 'medw']); d = d[(d.b > 0) & (d.rows > 0.6 * 160000)].sort_values('b')
    d['pos'] = d.b % 10
    long = (d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median()) > 500 if fmt == 'iceberg' else False
    reg = ~d.pos.isin([9, 0]) if fmt == 'delta' else ~long
    x = d[reg & ((d.maxw - d.medw) <= 250)].copy(); x['k'] = x.b // 100 * 100 + 50
    pa = PA[(PA.variant == 'without_delay') & (PA.format == fmt) & (PA.mopt == 160000)].iloc[0]
    km = x.groupby('k').append.median(); fe = (km - (pa.T0 + pa.s * km.index / 1000)) / (pa.T0 + pa.s * km.index / 1000) * 100
    Z.append(dict(format=fmt, rep=rep, n_bins=len(fe), median=fe.median(), median_abs=fe.abs().median(), max_abs=fe.abs().max(), k_max=int(fe.abs().idxmax()),
                  within_2=(fe.abs() <= 2).mean() * 100, within_5=(fe.abs() <= 5).mean() * 100, first_bin=fe.iloc[0], second=fe.iloc[1], third=fe.iloc[2], last_bin=fe.iloc[-1]))
Z = pd.DataFrame(Z); pd.set_option('display.width', 250)
p('Reference runs SF 500 / 160k: relative deviation of the bin medians (100 commits, regular micro-batches without delayed write task) from T0 + s*c, in %')
p(Z.round(2).to_string(index=False))
open(os.path.join(E, 'analyse_model3_bins_output.txt'), 'w', encoding='utf-8').write('\n'.join(out) + '\n')
