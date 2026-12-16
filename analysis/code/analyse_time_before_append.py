#!/usr/bin/env python3
"""(1) Does the time between the start of the callback (root execution) and the start of the append in the event log
(preAppend) grow with the number of commits, also without in-process instrumentation? Comparison with T_call (in-process timestamp to the start of the SQL execution)
in the instrumented runs. SF 500, 160k; anchors from the event log; Delta Lake only positions 1 to 8; medians of bins of 100 commits.
(2) Slope of T_preWrite in the first 899 commits (sentence in 4.4.1: 178 against 130 at SF 500, 185 against 115 at SF 50) and median of the append
in the Iceberg context at SF 500, 160k (576 ms with, 582 to 599 ms without), anchors from the event log in both groups."""
import os, pandas as pd, numpy as np
import run_list as L
E = L.RESULTS
def load(r):
    if r['run_type'] == 'reference': e = pd.read_csv(os.path.join(E, 'batches_without', r['run_key'] + '.csv'))
    else:
        e = pd.read_csv(os.path.join(E, 'batches_with_eventlog_anchors', r['run_key'] + '.csv'))
        j = pd.read_csv(os.path.join(E, 'job_classes', r['run_key'] + '.csv.gz'))[['batch', 'A0', 'A3']].rename(columns={'batch': 'b'}); e = e.merge(j, on='b', how='inner'); e['tcall'] = e.x_start - e.A0
    v = e[(e.b > 0) & (e.outr > 0.6 * r['mopt'])]
    return v[~(v.b % 10).isin([9, 0])] if r['format'] == 'delta' else v
def slope(v, c, w=100):
    g = v.groupby(v.b // w)[c].median(); x = g.index.values * w + w / 2; a = np.polyfit(x, g.values, 1); return a[0] * 1000, g.iloc[:5].median(), g.iloc[-5:].median()
Ls = [r for r in L.runs() if r['mopt'] == 160000 and r['sf'] in (50, 500)]
print('(1) SF 500, 160k: slope in ms per 1,000 commits (median of the first and the last five bins in ms)')
for r in [r for r in Ls if r['sf'] == 500]:
    v = load(r); s = '%-7s %-4s r%d' % (r['format'], r['run_type'], r['rep'])
    for c in ['preAppend', 'preWrite', 'append'] + (['tcall'] if r['run_type'] == 'instrumented' else []):
        b, f, l = slope(v, c); s += ' | %s %+6.1f (%4.0f -> %4.0f)' % (c, b, f, l)
    print(s)
print('\n(2a) Slope of T_preWrite in commits 1 to 899, ms per 1,000 commits, per run')
for sf in (500, 50):
    for fmt in ('delta',):
        for ms in ('instrumented', 'reference'):
            x = [slope(load(r)[lambda d: d.b <= 899], 'preWrite')[0] for r in Ls if r['sf'] == sf and r['format'] == fmt and r['run_type'] == ms]
            print('  %s SF %d %s: %s; Median %.0f' % (fmt, sf, ms, ', '.join('%.0f' % y for y in x), np.median(x)))
print('\n(2b) Iceberg, SF 500, 160k: median of the append per run (ms)')
for ms in ('instrumented', 'reference'):
    print('  %s: %s' % (ms, ', '.join('%.0f' % load(r).append.median() for r in Ls if r['sf'] == 500 and r['format'] == 'iceberg' and r['run_type'] == ms)))
