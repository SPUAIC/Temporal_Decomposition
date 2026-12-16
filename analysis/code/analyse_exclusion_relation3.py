#!/usr/bin/env python3
"""How many micro-batches of an Iceberg run does the rule of relation (3) exclude?
Rule as in analyse_model3.py, line 18: time after the write more than 500 ms above the rolling median of 101 micro-batches
(centred, at least 21 values). Selection of the micro-batches as there (batch > 0, records > 0.6 x MOPT).
For comparison the commits that merge manifests in the instrumented runs:
  drop of the manifest count by more than 20 from process_iceberg_merges.csv (contains the merges by number of manifests);
  all drops (also those by total size, only at 160k with SF 200 and SF 500) are in analyse_merges_output.txt: 735 in 36 runs, 121 per run at SF 500 / 160k.
Reads result files only (runs.csv, batches_without, batches_with_eventlog_anchors). Output: results/analyse_exclusion_relation3_output.txt. Changes nothing."""
import os, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
out = open(os.path.join(E, 'analyse_exclusion_relation3_output.txt'), 'w', encoding='utf-8')
def p(*a):
    s = ' '.join(str(x) for x in a); print(s); out.write(s + '\n')
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 200)
L = pd.read_csv(os.path.join(E, 'runs.csv')); R = []
for _, r in L[L.format == 'iceberg'].iterrows():
    f = os.path.join(E, 'batches_with_eventlog_anchors' if r['run_type'] == 'instrumented' else 'batches_without', r['run_key'] + '.csv')
    d = pd.read_csv(f, usecols=['b', 'rows', 'postWrite']); mo = int(r['mopt'])
    if r['run_type'] == 'instrumented': d['rows'] = d['rows'] / 6.0
    d = d[(d.b > 0) & (d.rows > 0.6 * mo)].sort_values('b')
    exc = d.postWrite - d.postWrite.rolling(101, center=True, min_periods=21).median(); long = exc > 500
    R.append(dict(run_type=r['run_type'], sf=int(r['sf']), mopt=mo, rep=int(r['rep']), n=len(d), excluded=int(long.sum()), share_pct=100 * long.mean(), excess_median_ms=exc[long].median()))
R = pd.DataFrame(R).sort_values(['run_type', 'sf', 'mopt', 'rep'])
Z = pd.read_csv(os.path.join(E, 'process_iceberg_merges.csv')).groupby(['sf', 'mopt', 'rep']).size().rename('drop_over_20').reset_index()
R = R.merge(Z, on=['sf', 'mopt', 'rep'], how='left'); R.loc[R.run_type == 'reference', 'drop_over_20'] = float('nan')
p('=== Micro-batches excluded by the rule of relation (3) per Iceberg run (drop_over_20: merges with a drop of the manifest count by more than 20, instrumented runs only)')
p(R.round(2).to_string(index=False))
p('\n=== Range of the shares per cell (percent of the evaluated micro-batches of a run)')
p(R.groupby(['run_type', 'sf', 'mopt']).agg(n=('n', 'first'), excluded_min=('excluded', 'min'), excluded_max=('excluded', 'max'), share_min=('share_pct', 'min'), share_max=('share_pct', 'max')).round(2).to_string())
o = R[R.run_type == 'reference']; a = o[o.sf == 500]; b = o[(o.sf == 50) & (o.mopt < 2560000)]; m = R[R.run_type == 'instrumented']
p('\nReference runs SF 500 / 160k: %.1f to %.1f %% | merges 121 per run (analyse_merges_output.txt): %.2f %% of %d' % (a.share_pct.min(), a.share_pct.max(), 100 * 121 / a.n.iloc[0], a.n.iloc[0]))
p('Reference runs SF 50 / 160k and 640k: %.1f to %.1f %% | merges 9 of 899 and 2 of 224: %.2f and %.2f %%' % (b.share_pct.min(), b.share_pct.max(), 100 * 9 / 899, 100 * 2 / 224))
p('Instrumented runs (36): %.1f to %.1f %%, median %.2f %% | at SF 500: %.1f to %.1f %%' % (m.share_pct.min(), m.share_pct.max(), m.share_pct.median(), m[m.sf == 500].share_pct.min(), m[m.sf == 500].share_pct.max()))
out.close()
