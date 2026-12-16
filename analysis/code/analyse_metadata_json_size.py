#!/usr/bin/env python3
"""Size of the Iceberg metadata file (v<N>.metadata.json) per commit, Section 4.3.1.
Input: results/iceberg_metadata_json_size.csv, one row per version of the file (v, bytes), from a recursive listing of the
metadata folder of the target table (hdfs dfs -ls -R) after the third reference run at SF 500, MOPT 160k. Version v is created by commit v - 1.
Output: results/analyse_metadata_json_size_output.txt."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
g = pd.read_csv(os.path.join(E, 'iceberg_metadata_json_size.csv')).sort_values('v'); c = g.v.values - 1; b = g.bytes.values.astype(float)
s, a = np.polyfit(c, b, 1); r2 = 1 - ((b - (a + s * c)) ** 2).sum() / ((b - b.mean()) ** 2).sum()
z = ['versions v1 to v%d (commits 0 to %d)' % (g.v.max(), g.v.max() - 1), 'growth per commit: %.1f bytes = %.3f KiB (linear fit, R2 = %.6f)' % (s, s / 1024, r2),
     'size after 9,000 commits (v9001): %d bytes = %.2f MiB' % (g.bytes[g.v == 9001].iloc[0], g.bytes[g.v == 9001].iloc[0] / 2 ** 20)]
print('\n'.join(z)); open(os.path.join(E, 'analyse_metadata_json_size_output.txt'), 'w', encoding='utf-8').write('\n'.join(z) + '\n')
