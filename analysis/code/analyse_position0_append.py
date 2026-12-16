#!/usr/bin/env python3
"""Extra time of the append at position 0 (Delta Lake, reference runs without in-process instrumentation, SF 500,
160k) with the procedure of the relation in analyse_model3.py: per run base = bin medians (100 commits) of the regular micro-batches
(positions 1 to 8, without delayed write task), extra time = append minus the base of its bin; position 0: median of the extra time;
position 9 as a cross-check: line through the bin medians of the extra time. Median of the three runs."""
import glob, os, pandas as pd, numpy as np
RES = os.environ.get('RES', os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'results')) + os.sep
o = []
for f in sorted(glob.glob(RES + 'batches_without/*delta320_nometrics*sf500_mopt160000*.csv')):
    h = pd.read_csv(f, usecols=['b', 'rows', 'append', 'maxw', 'medw']); h = h[(h.b > 0) & (h.rows > 0.6 * 160000)].sort_values('b')
    h['pos'] = h.b % 10; h['reg'] = ~h.pos.isin([9, 0]); h['delay'] = (h.maxw - h.medw) > 250; h['k'] = h.b // 100 * 100 + 50
    base = h[h.reg & ~h.delay].groupby('k').append.median(); h = h.assign(more=h.append - h.k.map(base))
    x9 = h[h.pos == 9].groupby('k').more.median().dropna(); c9 = np.polyfit(x9.index / 1000, x9.values, 1); e0 = h[h.pos == 0].more.median()
    o.append((c9[1], c9[0], e0)); print(os.path.basename(f)[:45], '| Pos. 9: %.0f + %.0f * c | Pos. 0: %.1f ms' % (c9[1], c9[0], e0))
o = np.array(o); m = np.median(o, axis=0)
print('median of the three runs: position 9 %.0f ms + %.0f ms per 1,000 commits | position 0 %.1f ms (runs %.1f to %.1f)' % (m[0], m[1], m[2], o[:, 2].min(), o[:, 2].max()))
