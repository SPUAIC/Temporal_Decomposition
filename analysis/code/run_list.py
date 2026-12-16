#!/usr/bin/env python3
"""List of all runs for the analysis. Source: the run folders
    <metrics>/iceberg/repeat sf<SF> mopt <MOPT> <REP> [no metrics]   and   <metrics>/delta/repeat ...
The repository contains no run folders; there the list is in results/runs.csv.
Usage: run_list.py   -> writes ../results/runs.csv and prints an overview."""
import os, sys, re, glob, csv
HERE = os.path.dirname(os.path.abspath(__file__))
METRICS = os.path.dirname(os.path.dirname(HERE))            # .../<metrics>
RESULTS = os.path.join(os.path.dirname(HERE), 'results')
PATTERN = re.compile(r'^repeat sf(\d+) mopt (\d+) (\d\d)( no metrics)?$')
def _details(folder):
    p = os.path.join(folder, 'run_details.txt')
    if not os.path.exists(p): return {}
    return dict(l.strip().split('=', 1) for l in open(p, encoding='utf-8') if '=' in l)
def _run_key(ev, folder):
    b = os.path.basename(ev)
    for s in ('.eventlog.json.gz', '.eventlog.gz', '.json.gz', '.gz'):
        if b.endswith(s): b = b[:-len(s)]; break
    if b == 'spark_eventlog':
        d = _details(folder); b = d['run_id'] + '__' + (d.get('application_id') or d.get('spark_application_id'))
    return b
def runs():
    out = []
    if not any(glob.glob(os.path.join(METRICS, fmt, 'repeat*')) for fmt in ('iceberg', 'delta')):
        # without run folders (repository): the list of runs is in results/runs.csv
        with open(os.path.join(RESULTS, 'runs.csv'), newline='', encoding='utf-8') as f:
            out = [dict(r, sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), eventlog_bytes=int(r['eventlog_bytes'])) for r in csv.DictReader(f)]
        return sorted(out, key=lambda r: (r['format'], r['run_type'], r['sf'], r['mopt'], r['rep']))
    for fmt in ('iceberg', 'delta'):
        for folder in sorted(glob.glob(os.path.join(METRICS, fmt, 'repeat*'))):
            m = PATTERN.match(os.path.basename(folder))
            if not m or not os.path.isdir(folder): continue
            run_type = m.group(4) is None
            ev = sorted(glob.glob(os.path.join(folder, '*eventlog*gz'))); mc = sorted(glob.glob(os.path.join(folder, 'metrics_ingestion*.csv')))
            if len(ev) == 0:   # folder in preparation (no event log yet): skipped, not counted as a run
                print('Note: folder without event log skipped: %s' % os.path.basename(folder), file=sys.stderr); continue
            if len(ev) != 1 or (run_type and len(mc) != 1) or (not run_type and mc):
                raise SystemExit('Folder incomplete or ambiguous: %s (event logs %d, metrics files %d)' % (folder, len(ev), len(mc)))
            out.append(dict(format=fmt, run_type='instrumented' if run_type else 'reference', sf=int(m.group(1)), mopt=int(m.group(2)) * 1000, rep=int(m.group(3)),
                            run_key=_run_key(ev[0], folder), run_folder=os.path.relpath(folder, METRICS), eventlog=os.path.basename(ev[0]),
                            eventlog_bytes=os.path.getsize(ev[0]), metrics_file=os.path.basename(mc[0]) if mc else ''))
    k = [r['run_key'] for r in out]
    if len(set(k)) != len(k): raise SystemExit('run identifiers not unique')
    return sorted(out, key=lambda r: (r['format'], r['run_type'], r['sf'], r['mopt'], r['rep']))
def path_of(r, what):
    """Absolute path to 'eventlog' or 'metrics_file' of a run."""
    return os.path.join(METRICS, r['run_folder'], r[what])
if __name__ == '__main__':
    L = runs(); os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, 'runs.csv'), 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=list(L[0])); w.writeheader(); w.writerows(L)
    import collections
    c = collections.Counter((r['format'], r['run_type']) for r in L)
    for (fmt, m), n in sorted(c.items()): print('%-8s %s instrumentation: %d runs' % (fmt, m, n))
    z = collections.Counter((r['format'], r['run_type'], r['sf'], r['mopt']) for r in L)
    print('cells', len(z), '| cells with exactly 3 runs', sum(1 for v in z.values() if v == 3), '| runs in total', len(L))
